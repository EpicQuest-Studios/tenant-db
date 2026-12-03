import { statSync } from "node:fs";
import type { DatabaseMetadata, ObjectId, SqlConnection, SqlDataSource } from "@epicquest-studios/schema-reconciler-core";
import { DesiredState, Duration, SchemaReconciler } from "@epicquest-studios/schema-reconciler-core";
import { SqliteDialect } from "@epicquest-studios/schema-reconciler-sqlite";
import { TenantDbError } from "../core/errors.js";
import type { ExecuteResult, SqlBindParameters } from "../core/tenant-api.js";
import { mapSqliteDriverError } from "./error-mapping.js";
import type { NodeSqliteAdapter, NodeSqliteBackupFunction, RawSqliteDatabase, RawSqliteStatement } from "./adapter.js";
import {
  SQLITE_DEFAULTS,
  type SqliteCheckpointWorkerResult,
  type SqliteCloseWorkerResult,
  type SqliteMetadataExpectation,
  type SqliteOpenDatabaseRequest,
  type SqliteOpenDatabaseResult,
  type SqliteReconcileRequest,
  type SqliteReconcileWorkerResult,
  type SqliteBackupWorkerResult,
  type SqliteVacuumIntoWorkerResult,
  type SqliteStreamNextResult,
  type TenantDbSchemaStateRow,
} from "./types.js";

export const MetadataSchemaSQL = `CREATE TABLE IF NOT EXISTS _tenant_db_identity (
  singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
  namespace_id TEXT NOT NULL DEFAULT 'default',
  shard_id INTEGER NOT NULL,
  database_id TEXT NOT NULL,
  tenant_key TEXT,
  isolation TEXT NOT NULL CHECK (isolation IN ('sqlite-query','sqlite-database')),
  physical_shard_index INTEGER,
  lifecycle_generation INTEGER NOT NULL,
  metadata_version INTEGER NOT NULL CHECK (metadata_version = 1),
  created_at_unix_ms INTEGER NOT NULL,
  CHECK (
    (isolation = 'sqlite-database' AND tenant_key IS NOT NULL AND physical_shard_index IS NULL) OR
    (isolation = 'sqlite-query' AND tenant_key IS NULL AND physical_shard_index IS NOT NULL)
  )
);

CREATE TABLE IF NOT EXISTS _tenant_db_schema_state (
  singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
  schema_unit_id TEXT NOT NULL,
  target_schema_version INTEGER NOT NULL,
  applied_schema_version INTEGER,
  minimum_tolerated_schema_version INTEGER NOT NULL,
  schema_fingerprint TEXT,
  state TEXT NOT NULL CHECK (state IN (
    'pending','claimed','reconciling','verifying','current',
    'failed-retryable','failed-final','blocked'
  )),
  updated_at_unix_ms INTEGER NOT NULL
);`;

export class StatementCacheBudget {
  private used = 0;
  constructor(readonly capacity: number) {}
  tryReserve(): boolean {
    if (this.used >= this.capacity) return false;
    this.used += 1;
    return true;
  }
  release(): void {
    this.used = Math.max(0, this.used - 1);
  }
  get entries(): number {
    return this.used;
  }
}

function asParams(params: SqlBindParameters | undefined): never[] {
  if (params === undefined) return [];
  if (Array.isArray(params)) return [...params] as never[];
  return [params] as never[];
}

function rowObject(value: unknown): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new Error("SQLite row was not an object");
  }
  return Object.fromEntries(Object.entries(value as Record<string, unknown>));
}

function bigintValue(value: unknown, label: string): bigint {
  if (typeof value === "bigint") return value;
  if (typeof value === "number" && Number.isSafeInteger(value)) return BigInt(value);
  if (typeof value === "string" && /^(?:0|-?[1-9]\d*)$/.test(value)) return BigInt(value);
  throw new Error(`${label} was not an integer`);
}

function optionalBigint(value: unknown, label: string): bigint | undefined {
  if (value === null || value === undefined) return undefined;
  return bigintValue(value, label);
}

function optionalString(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function quoteSavepoint(name: string): string {
  if (!/^tdb_sp_[1-9]\d*$/.test(name)) throw new Error("invalid generated savepoint name");
  return `"${name}"`;
}

/** Non-closingSqlConnection over the owner handle; close only rolls back/detaches scratch state. */
class NonClosingSqliteConnection implements SqlConnection {
  private autoCommit = true;
  private inTransaction = false;
  private readonly pendingDetach: string[] = [];
  constructor(private readonly database: RawSqliteDatabase) {}

  async metadata(): Promise<DatabaseMetadata & { sqliteVersion: string }> {
    const row = this.database.prepare("SELECT sqlite_version() AS v").get() as { v: string };
    return { databaseProductName: "SQLite", databaseMajorVersion: Number(row.v.split(".")[0]), sqliteVersion: row.v };
  }

  async execute(sql: string): Promise<void> {
    this.database.exec(sql);
    if (/^\s*BEGIN\b/i.test(sql) || /^\s*SAVEPOINT\b/i.test(sql)) this.inTransaction = true;
    else if (/^\s*(?:COMMIT|END)\s*;?\s*$/i.test(sql) || /^\s*ROLLBACK\s*;?\s*$/i.test(sql)) this.inTransaction = false;
  }

  async query<R = Record<string, unknown>>(sql: string, params: readonly unknown[] = []): Promise<R[]> {
    const stmt = this.database.prepare(sql);
    return stmt.all(...params as never[]) as R[];
  }

  getAutoCommit(): boolean {
    return this.autoCommit;
  }

  async setAutoCommit(on: boolean): Promise<void> {
    if (this.autoCommit === on) return;
    if (on && this.inTransaction) {
      try { this.database.exec("COMMIT"); } catch { /* outer savepoint may have ended it */ }
      this.inTransaction = false;
      await this.flushDetach();
    }
    this.autoCommit = on;
  }

  async commit(): Promise<void> {
    if (this.inTransaction) {
      try { this.database.exec("COMMIT"); } catch (error) {
        if (!/no transaction is active/i.test(error instanceof Error ? error.message : String(error))) throw error;
      }
      this.inTransaction = false;
    }
    await this.flushDetach();
  }

  async rollback(): Promise<void> {
    if (this.inTransaction) {
      try { this.database.exec("ROLLBACK"); } catch (error) {
        if (!/no transaction is active/i.test(error instanceof Error ? error.message : String(error))) throw error;
      }
      this.inTransaction = false;
    }
    await this.flushDetach();
  }

  deferDetach(schema: string): void {
    if (!this.pendingDetach.includes(schema)) this.pendingDetach.push(schema);
  }

  private async flushDetach(): Promise<void> {
    while (this.pendingDetach.length > 0 && this.database.isOpen) {
      const schema = this.pendingDetach.shift()!;
      this.database.exec(`DETACH DATABASE "${schema.replaceAll('"', '""')}"`);
    }
  }

  /** Releasing the executor must never close the shared owner handle. */
  async close(): Promise<void> {
    await this.rollback();
  }
}

class NonClosingSqliteDataSource implements SqlDataSource {
  constructor(private readonly connection: NonClosingSqliteConnection) {}
  async connect(): Promise<SqlConnection> {
    return this.connection;
  }
}

interface CursorState {
  readonly iterator: IterableIterator<unknown>;
  readonly statement: RawSqliteStatement;
}

export class SqliteConnectionState {
  readonly sqliteVersion: string;
  private readonly cache = new Map<string, RawSqliteStatement>();
  private readonly cursors = new Map<string, CursorState>();
  private statementsFinalized = 0;
  private inTransaction = false;
  private queryOnly = false;
  private closed = false;

  private constructor(
    readonly databaseId: SqliteOpenDatabaseRequest["databaseId"],
    readonly generation: bigint,
    readonly path: string,
    private readonly database: RawSqliteDatabase,
    private readonly statementCachePerDatabase: number,
    private readonly cacheBudget: StatementCacheBudget,
    sqliteVersion: string,
    private readonly backupFunction: NodeSqliteBackupFunction | undefined,
  ) {
    this.sqliteVersion = sqliteVersion;
  }

  static open(adapter: NodeSqliteAdapter, request: SqliteOpenDatabaseRequest, cacheBudget?: StatementCacheBudget): SqliteConnectionState {
    const op = "sqlite.openDatabase";
    let database: RawSqliteDatabase | undefined;
    try {
      database = adapter.open(request.path);
      database.exec(`PRAGMA page_size = ${SQLITE_DEFAULTS.pageSize}`);
      database.exec("PRAGMA encoding = 'UTF-8'");
      database.exec("PRAGMA journal_mode = WAL");
      database.exec("PRAGMA synchronous = FULL");
      database.exec("PRAGMA foreign_keys = ON");
      database.exec(`PRAGMA busy_timeout = ${Math.max(0, Math.floor(request.busyTimeoutMs))}`);
      database.exec(`PRAGMA journal_size_limit = ${SQLITE_DEFAULTS.journalSizeLimitBytes}`);
      database.exec(`PRAGMA cache_size = ${SQLITE_DEFAULTS.cacheSize}`);
      database.exec(`PRAGMA mmap_size = ${SQLITE_DEFAULTS.mmapSize}`);
      database.exec(`PRAGMA wal_autocheckpoint = ${SQLITE_DEFAULTS.walAutocheckpoint}`);
      database.function("_tenant_db_scheduling_checkpoint", () => 0);
      const state = new SqliteConnectionState(
        request.databaseId,
        request.generation,
        request.path,
        database,
        request.statementCachePerDatabase,
        cacheBudget ?? new StatementCacheBudget(SQLITE_DEFAULTS.processStatementCacheCap),
        scalarString(database, "SELECT sqlite_version() AS v", "v"),
        adapter.backup,
      );
      if (request.initializeMetadata !== undefined) state.initializeMetadata(request.initializeMetadata);
      if (request.validateMetadata !== undefined) state.validateMetadata(request.validateMetadata);
      state.validatePragmas();
      return state;
    } catch (error) {
      if (database?.isOpen === true) {
        try { database.close(); } catch { /* preserve open failure */ }
      }
      throw mapSqliteDriverError(error, op);
    }
  }

  openResult(): SqliteOpenDatabaseResult {
    return {
      databaseId: this.databaseId,
      generation: this.generation,
      sqliteVersion: this.sqliteVersion,
      applicationId: Number(this.scalar("PRAGMA application_id", "application_id")),
      userVersion: Number(this.scalar("PRAGMA user_version", "user_version")),
      journalMode: String(this.scalar("PRAGMA journal_mode", "journal_mode")).toLowerCase(),
    };
  }

  assertLive(generation: bigint): void {
    if (this.closed || !this.database.isOpen || generation !== this.generation) {
      throw new TenantDbError("DATABASE_CLOSED", {
        op: "sqlite.connection.assertLive",
        backend: "sqlite",
        retryable: false,
        message: "SQLite handle generation is closed or stale",
      });
    }
  }

  prepare(sql: string): RawSqliteStatement {
    const cached = this.cache.get(sql);
    if (cached !== undefined) {
      this.cache.delete(sql);
      this.cache.set(sql, cached);
      return cached;
    }
    const statement = this.database.prepare(sql);
    statement.setReadBigInts(true);
    if (this.cache.size < this.statementCachePerDatabase && this.cacheBudget.tryReserve()) {
      this.cache.set(sql, statement);
    } else {
      // Without a driver finalize API, dropping the last reference is the
      // ownership boundary. Entries that fit the cache remain owned by it.
      this.statementsFinalized += 1;
    }
    return statement;
  }

  execute(sql: string, params?: SqlBindParameters): ExecuteResult {
    try {
      const result = this.prepare(sql).run(...asParams(params));
      return {
        rowsAffected: BigInt(result.changes),
        ...(result.lastInsertRowid === undefined || Number(result.lastInsertRowid) === 0 ? {} : { lastInsertId: BigInt(result.lastInsertRowid) }),
      };
    } catch (error) {
      throw mapSqliteDriverError(error, "sqlite.execute");
    }
  }

  execScript(sql: string): void {
    try {
      this.database.exec(sql);
    } catch (error) {
      throw mapSqliteDriverError(error, "sqlite.execScript");
    }
  }

  query(sql: string, params?: SqlBindParameters): readonly Record<string, unknown>[] {
    try {
      return this.prepare(sql).all(...asParams(params)).map(rowObject);
    } catch (error) {
      throw mapSqliteDriverError(error, "sqlite.query");
    }
  }

  queryReadOnly(sql: string, params?: SqlBindParameters): readonly Record<string, unknown>[] {
    if (this.inTransaction) throw new TenantDbError("DATABASE_BUSY", { op: "sqlite.queryReadOnly", backend: "sqlite", retryable: true, message: "single-statement read-only query cannot enter an already-open transaction" });
    try {
      this.database.exec("PRAGMA query_only = ON");
      this.queryOnly = true;
      return this.query(sql, params);
    } finally {
      if (this.queryOnly) {
        try { this.database.exec("PRAGMA query_only = OFF"); } finally { this.queryOnly = false; }
      }
    }
  }

  streamOpen(cursorId: string, sql: string, params?: SqlBindParameters): void {
    if (this.cursors.has(cursorId)) throw new Error("duplicate SQLite cursor id");
    const statement = this.prepare(sql);
    this.cursors.set(cursorId, { statement, iterator: statement.iterate(...asParams(params)) });
  }

  streamNext(cursorId: string, batchSize: number): SqliteStreamNextResult {
    const cursor = this.cursors.get(cursorId);
    if (cursor === undefined) {
      throw new TenantDbError("DATABASE_CLOSED", { op: "sqlite.streamNext", backend: "sqlite", retryable: false, message: "SQLite row cursor is closed" });
    }
    const rows: Record<string, unknown>[] = [];
    let done = false;
    const limit = Math.max(1, Math.min(1024, Math.floor(batchSize)));
    try {
      while (rows.length < limit) {
        const next = cursor.iterator.next();
        if (next.done === true) {
          done = true;
          this.streamClose(cursorId);
          break;
        }
        rows.push(rowObject(next.value));
      }
      return { rows, done };
    } catch (error) {
      this.streamClose(cursorId);
      throw mapSqliteDriverError(error, "sqlite.streamNext");
    }
  }

  streamClose(cursorId: string): void {
    const cursor = this.cursors.get(cursorId);
    if (cursor === undefined) return;
    this.cursors.delete(cursorId);
    const maybeReturn = cursor.iterator.return;
    if (typeof maybeReturn === "function") {
      try { maybeReturn.call(cursor.iterator); } catch { /* cursor close is best effort */ }
    }
  }

  transactionControl(action: string, mode?: string, readOnly?: boolean, savepoint?: string): void {
    try {
      switch (action) {
        case "begin": {
          if (this.inTransaction) throw new Error("SQLite connection is already in a transaction");
          if (readOnly === true) {
            this.database.exec("PRAGMA query_only = ON");
            this.queryOnly = true;
          }
          const verb = mode === "exclusive" ? "BEGIN EXCLUSIVE" : mode === "deferred" ? "BEGIN DEFERRED" : "BEGIN IMMEDIATE";
          this.database.exec(verb);
          this.inTransaction = true;
          return;
        }
        case "commit":
          if (this.inTransaction) this.database.exec("COMMIT");
          this.finishTransaction();
          return;
        case "rollback":
          if (this.inTransaction) this.database.exec("ROLLBACK");
          this.finishTransaction();
          return;
        case "savepoint":
          this.database.exec(`SAVEPOINT ${quoteSavepoint(savepoint ?? "")}`);
          return;
        case "release-savepoint":
          this.database.exec(`RELEASE SAVEPOINT ${quoteSavepoint(savepoint ?? "")}`);
          return;
        case "rollback-to-savepoint":
          this.database.exec(`ROLLBACK TO SAVEPOINT ${quoteSavepoint(savepoint ?? "")}`);
          this.database.exec(`RELEASE SAVEPOINT ${quoteSavepoint(savepoint ?? "")}`);
          return;
        default:
          throw new Error(`unknown SQLite transaction control ${action}`);
      }
    } catch (error) {
      if (action === "begin" && this.queryOnly) {
        try { this.database.exec("PRAGMA query_only = OFF"); } catch { /* preserve original */ }
        this.queryOnly = false;
      }
      throw mapSqliteDriverError(error, "sqlite.transactionControl");
    }
  }

  async backupToPath(destinationPath: string, rate?: number): Promise<SqliteBackupWorkerResult> {
    const op = "sqlite.backup";
    if (this.inTransaction) {
      throw new TenantDbError("DATABASE_BUSY", { op, backend: "sqlite", retryable: true, message: "online backup cannot start inside an application transaction on the owner connection" });
    }
    if (this.backupFunction === undefined) {
      throw new TenantDbError("BACKUP_FAILED", { op, backend: "sqlite", retryable: false, message: "node:sqlite online Backup API is unavailable" });
    }
    if (destinationPath.length === 0 || destinationPath.includes("\0")) {
      throw new TenantDbError("BACKUP_FAILED", { op, backend: "sqlite", retryable: false, message: "backup destination path is invalid" });
    }
    let steps = 0;
    let lastTotal = 0;
    let restarted = false;
    try {
      const totalPages = await this.backupFunction(this.database, destinationPath, {
        ...(rate === undefined ? {} : { rate: Math.max(1, Math.floor(rate)) }),
        progress: ({ remainingPages, totalPages: total }) => {
          steps += 1;
          if (lastTotal !== 0 && total > lastTotal) restarted = true;
          lastTotal = total;
          if (remainingPages < 0 || total < 0) {
            throw new Error("SQLite backup progress was negative");
          }
        },
      });
      return { destinationPath, totalPages: BigInt(totalPages), steps, restarted };
    } catch (error) {
      throw mapSqliteDriverError(error, op);
    }
  }

  vacuumInto(destinationPath: string): SqliteVacuumIntoWorkerResult {
    const op = "sqlite.vacuumInto";
    if (this.inTransaction) {
      throw new TenantDbError("DATABASE_BUSY", { op, backend: "sqlite", retryable: true, message: "VACUUM INTO cannot run inside an application transaction" });
    }
    if (destinationPath.length === 0 || destinationPath.includes("\0")) {
      throw new TenantDbError("BACKUP_FAILED", { op, backend: "sqlite", retryable: false, message: "VACUUM INTO destination path is invalid" });
    }
    const started = performance.now();
    try {
      const before = bigintValue(this.scalar("PRAGMA page_count", "page_count"), "page_count");
      const escaped = destinationPath.replaceAll("'", "''");
      this.database.exec(`VACUUM INTO '${escaped}'`);
      const stat = statSync(destinationPath);
      return {
        destinationPath,
        byteLength: BigInt(stat.size),
        pageCountBefore: before,
        pageCountAfter: BigInt(Math.max(0, Math.floor(stat.size / SQLITE_DEFAULTS.pageSize))),
        durationMs: performance.now() - started,
      };
    } catch (error) {
      throw mapSqliteDriverError(error, op);
    }
  }

  checkpoint(mode: "passive" | "full" | "restart" | "truncate"): SqliteCheckpointWorkerResult {
    const rows = this.query(`PRAGMA wal_checkpoint(${mode.toUpperCase()})`) as readonly Record<string, unknown>[];
    const first = rows[0] ?? {};
    return {
      busy: bigintValue(first.busy ?? 0, "busy") !== 0n,
      ...(first.log === undefined ? {} : { walFrames: bigintValue(first.log, "log") }),
      ...(first.checkpointed === undefined ? {} : { checkpointedFrames: bigintValue(first.checkpointed, "checkpointed") }),
      rawRows: rows.map((row) => Object.fromEntries(Object.entries(row).map(([key, value]) => [key, typeof value === "bigint" ? value.toString() : value])) as import("../core/canonical-json.js").JsonObject),
    };
  }

  async reconcile(request: SqliteReconcileRequest): Promise<SqliteReconcileWorkerResult> {
    const started = performance.now();
    try {
      const prior = this.readSchemaState();
      if (request.expectedFingerprint !== undefined
          && prior.appliedSchemaVersion === request.targetSchemaVersion
          && prior.schemaFingerprint === request.expectedFingerprint
          && prior.state === "current") {
        return {
          outcome: "skipped",
          desiredFingerprint: request.expectedFingerprint,
          actualFingerprintBefore: request.expectedFingerprint,
          appliedChangeCount: 0,
          differenceCount: 0,
          durationMs: performance.now() - started,
          schemaState: prior,
        };
      }
      const connection = new NonClosingSqliteConnection(this.database);
      const filter = (id: ObjectId): boolean => {
        const names = [id.name, ...(id.parent === undefined ? [] : [id.parent])];
        return !names.some((name) => request.ignoredObjectNames.includes(name) || request.ignoredObjectPrefixes.some((prefix) => name.startsWith(prefix)));
      };
      const reconciler = SchemaReconciler.builder()
        .dataSource(new NonClosingSqliteDataSource(connection))
        .namespace("main")
        .desiredState(DesiredState.ofScript(request.desiredSql))
        .dialect(new SqliteDialect())
        .lockTimeout(Duration.ofMillis(Math.max(1, Number(request.lockTimeoutMs))))
        .filter(filter)
        .build();
      if (request.verifyOnly) {
        const plan = await reconciler.plan();
        return {
          outcome: plan.changes.length === 0 ? "verified" : "up-to-date",
          desiredFingerprint: plan.desiredFingerprint,
          actualFingerprintBefore: plan.actualFingerprint,
          appliedChangeCount: 0,
          differenceCount: plan.differences.length,
          durationMs: performance.now() - started,
          schemaState: this.readSchemaState(),
        };
      }
      this.updateSchemaState({ state: "reconciling", targetSchemaVersion: request.targetSchemaVersion, minimumToleratedSchemaVersion: request.minimumToleratedSchemaVersion });
      const report = await reconciler.reconcile();
      const fingerprint = report.plan.desiredFingerprint;
      let state = this.readSchemaState();
      if (request.updateSchemaState) {
        state = this.updateSchemaState({
          state: "current",
          targetSchemaVersion: request.targetSchemaVersion,
          appliedSchemaVersion: request.targetSchemaVersion,
          minimumToleratedSchemaVersion: request.minimumToleratedSchemaVersion,
          schemaFingerprint: fingerprint,
        });
      }
      return {
        outcome: report.applied.length === 0 ? "up-to-date" : "reconciled",
        desiredFingerprint: fingerprint,
        actualFingerprintBefore: report.plan.actualFingerprint,
        actualFingerprintAfter: fingerprint,
        appliedChangeCount: report.applied.length,
        differenceCount: report.plan.differences.length,
        durationMs: performance.now() - started,
        schemaState: state,
      };
    } catch (error) {
      try {
        this.updateSchemaState({ state: "failed-retryable", targetSchemaVersion: request.targetSchemaVersion, minimumToleratedSchemaVersion: request.minimumToleratedSchemaVersion });
      } catch { /* preserve reconciliation failure */ }
      throw mapSqliteDriverError(error, "sqlite.reconcile");
    }
  }

  readSchemaState(): TenantDbSchemaStateRow {
    const row = this.query("SELECT * FROM _tenant_db_schema_state WHERE singleton = 1")[0];
    if (row === undefined) {
      throw new TenantDbError("DATABASE_CORRUPT", { op: "sqlite.readSchemaState", backend: "sqlite", retryable: false, message: "tenant-db schema-state singleton is missing" });
    }
    return {
      schemaUnitId: String(row.schema_unit_id),
      targetSchemaVersion: bigintValue(row.target_schema_version, "target_schema_version"),
      ...(optionalBigint(row.applied_schema_version, "applied_schema_version") === undefined ? {} : { appliedSchemaVersion: optionalBigint(row.applied_schema_version, "applied_schema_version")! }),
      minimumToleratedSchemaVersion: bigintValue(row.minimum_tolerated_schema_version, "minimum_tolerated_schema_version"),
      ...(optionalString(row.schema_fingerprint) === undefined ? {} : { schemaFingerprint: optionalString(row.schema_fingerprint)! }),
      state: String(row.state) as TenantDbSchemaStateRow["state"],
      updatedAtUnixMs: bigintValue(row.updated_at_unix_ms, "updated_at_unix_ms"),
    };
  }

  updateSchemaState(update: {
    state: TenantDbSchemaStateRow["state"];
    targetSchemaVersion: bigint;
    minimumToleratedSchemaVersion: bigint;
    appliedSchemaVersion?: bigint;
    schemaFingerprint?: string;
  }): TenantDbSchemaStateRow {
    this.execute(
      `UPDATE _tenant_db_schema_state
       SET target_schema_version = ?, applied_schema_version = ?, minimum_tolerated_schema_version = ?,
           schema_fingerprint = ?, state = ?, updated_at_unix_ms = ?
       WHERE singleton = 1`,
      [
        update.targetSchemaVersion,
        update.appliedSchemaVersion === undefined ? null : update.appliedSchemaVersion,
        update.minimumToleratedSchemaVersion,
        update.schemaFingerprint === undefined ? null : update.schemaFingerprint,
        update.state,
        BigInt(Date.now()),
      ],
    );
    return this.readSchemaState();
  }

  close(): SqliteCloseWorkerResult {
    let closeAttempted = false;
    let closeVerified = false;
    let error: unknown;
    for (const cursorId of [...this.cursors.keys()]) this.streamClose(cursorId);
    for (const sql of [...this.cache.keys()]) {
      this.cache.delete(sql);
      this.cacheBudget.release();
      this.statementsFinalized += 1;
    }
    try {
      if (this.inTransaction) {
        try { this.database.exec("ROLLBACK"); } catch { /* close reports driver result below */ }
        this.finishTransaction();
      }
      closeAttempted = true;
      if (this.database.isOpen) this.database.close();
      closeVerified = !this.database.isOpen;
      this.closed = closeVerified;
    } catch (closeError) {
      error = closeError;
    }
    const objectsOutstanding = this.cursors.size + this.cache.size + (this.database.isOpen ? 1 : 0);
    if (error !== undefined) throw mapSqliteDriverError(error, "sqlite.close");
    return {
      statementsFinalized: this.statementsFinalized,
      connectionsClosed: closeVerified ? 1 : 0,
      objectsOutstanding,
      closeAttempted,
      closeVerified,
    };
  }

  resourceCounts(): { statements: number; cursors: number } {
    return { statements: this.cache.size, cursors: this.cursors.size };
  }

  private finishTransaction(): void {
    this.inTransaction = false;
    if (this.queryOnly) {
      try { this.database.exec("PRAGMA query_only = OFF"); } finally { this.queryOnly = false; }
    }
  }

  private scalar(sql: string, column: string): unknown {
    const row = this.query(sql)[0];
    return row?.[column];
  }

  private validatePragmas(): void {
    const journalMode = String(this.scalar("PRAGMA journal_mode", "journal_mode")).toLowerCase();
    const synchronous = Number(this.scalar("PRAGMA synchronous", "synchronous"));
    const foreignKeys = Number(this.scalar("PRAGMA foreign_keys", "foreign_keys"));
    const applicationId = Number(this.scalar("PRAGMA application_id", "application_id"));
    const userVersion = Number(this.scalar("PRAGMA user_version", "user_version"));
    if (journalMode !== "wal" || synchronous !== 2 || foreignKeys !== 1) {
      throw new TenantDbError("DATABASE_CORRUPT", { op: "sqlite.validatePragmas", backend: "sqlite", retryable: false, message: "required SQLite pragmas did not take effect" });
    }
    if (applicationId !== SQLITE_DEFAULTS.applicationId || userVersion !== SQLITE_DEFAULTS.metadataVersion) {
      throw new TenantDbError("DATABASE_CORRUPT", { op: "sqlite.validatePragmas", backend: "sqlite", retryable: false, message: "SQLite file is foreign or has an unsupported tenant-db metadata version" });
    }
  }

  private initializeMetadata(init: NonNullable<SqliteOpenDatabaseRequest["initializeMetadata"]>): void {
    this.execScript(MetadataSchemaSQL);
    const existing = this.query("SELECT * FROM _tenant_db_identity WHERE singleton = 1")[0];
    if (existing === undefined) {
      this.execute(
        `INSERT INTO _tenant_db_identity
         (singleton, namespace_id, shard_id, database_id, tenant_key, isolation, physical_shard_index, lifecycle_generation, metadata_version, created_at_unix_ms)
         VALUES (1, ?, ?, ?, ?, ?, ?, ?, 1, ?)`,
        [
          init.namespaceId,
          init.expectation.shardId,
          init.expectation.databaseId,
          init.expectation.tenantKey ?? null,
          init.expectation.isolation,
          init.expectation.physicalShardIndex ?? null,
          init.expectation.lifecycleGeneration ?? 1n,
          init.createdAtUnixMs,
        ],
      );
    }
    const schemaExisting = this.query("SELECT * FROM _tenant_db_schema_state WHERE singleton = 1")[0];
    if (schemaExisting === undefined) {
      this.execute(
        `INSERT INTO _tenant_db_schema_state
         (singleton, schema_unit_id, target_schema_version, applied_schema_version, minimum_tolerated_schema_version, schema_fingerprint, state, updated_at_unix_ms)
         VALUES (1, ?, ?, NULL, ?, NULL, 'pending', ?)`,
        [init.schemaUnitId, init.targetSchemaVersion, init.minimumToleratedSchemaVersion, init.createdAtUnixMs],
      );
    }
    this.execScript(`PRAGMA application_id = ${SQLITE_DEFAULTS.applicationId}; PRAGMA user_version = ${SQLITE_DEFAULTS.metadataVersion};`);
    this.validateMetadata(init.expectation);
  }

  private validateMetadata(expectation: SqliteMetadataExpectation): void {
    let row: Record<string, unknown> | undefined;
    try {
      row = this.query("SELECT * FROM _tenant_db_identity WHERE singleton = 1")[0];
    } catch {
      row = undefined;
    }
    const valid = row !== undefined
      && String(row.database_id) === expectation.databaseId
      && bigintValue(row.shard_id, "shard_id") === BigInt(expectation.shardId)
      && String(row.isolation) === expectation.isolation
      && (expectation.tenantKey === undefined || optionalString(row.tenant_key) === expectation.tenantKey)
      && (expectation.lifecycleGeneration === undefined || bigintValue(row.lifecycle_generation, "lifecycle_generation") === expectation.lifecycleGeneration)
      && bigintValue(row.metadata_version, "metadata_version") === BigInt(SQLITE_DEFAULTS.metadataVersion);
    if (!valid) {
      throw new TenantDbError("DATABASE_CORRUPT", {
        op: "sqlite.validateMetadata",
        backend: "sqlite",
        retryable: false,
        message: "tenant-db SQLite metadata identity validation failed",
      });
    }
  }
}

function scalarString(database: RawSqliteDatabase, sql: string, column: string): string {
  const stmt = database.prepare(sql);
  const row = stmt.get() as Record<string, unknown> | undefined;
  return String(row?.[column] ?? "");
}
