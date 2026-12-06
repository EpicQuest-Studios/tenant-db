import type { CallOptions, Page, PageRequest } from "../core/call-options.js";
import { assertOperationCanStart, normalizePageRequest } from "../core/call-options.js";
import type { JsonObject } from "../core/canonical-json.js";
import type { EmbeddedRegistryIdempotencyEntry, EmbeddedRegistryTable } from "../core/embedded-registry.js";
import { TenantDbError } from "../core/errors.js";
import type { StoreTransition } from "../core/ports.js";
import { epochMillisecondsToTimestamp, type UtcTimestamp } from "../core/timestamps.js";
import type { Sql, TransactionSql } from "postgres";

export type PostgresRegistryQueryable = Sql | TransactionSql;

type VersionedRecord = { readonly recordVersion: bigint; readonly updatedAt?: UtcTimestamp; readonly state?: string };

type CodecLike<T> = {
  serialize(record: T): JsonObject;
  deserialize(document: unknown): T;
};

export function postgresRegistryNow(): UtcTimestamp {
  return epochMillisecondsToTimestamp(Date.now());
}

export function postgresRegistryConflict(op: string, message: string, recordVersion?: bigint): TenantDbError {
  return new TenantDbError("REGISTRY_CONFLICT", {
    op,
    backend: "registry",
    retryable: false,
    message,
    ...(recordVersion === undefined ? {} : { recordVersion }),
  });
}

export function postgresRegistryNotFound(op: string, code: "OWNER_NOT_FOUND" | "TENANT_NOT_FOUND" | "ARTIFACT_NOT_FOUND" = "OWNER_NOT_FOUND"): TenantDbError {
  return new TenantDbError(code, {
    op,
    backend: "registry",
    retryable: false,
    message: "registry record was not found",
  });
}

export function clonePostgresRegistryRecord<T>(codec: CodecLike<T>, record: T): T {
  return codec.deserialize(codec.serialize(record));
}

const BIGINT_PATCH_FIELDS = new Set([
  "ownerEpoch",
  "placementGeneration",
  "writeFenceSequence",
  "generation",
  "assignmentGeneration",
  "bytesCopied",
  "lifecycleGeneration",
  "targetSchemaVersion",
  "appliedSchemaVersion",
  "minimumToleratedSchemaVersion",
]);

function materializePatchValue(current: unknown, value: unknown, key?: string): unknown {
  if (typeof current === "bigint" || (key !== undefined && BIGINT_PATCH_FIELDS.has(key) && typeof value === "string")) {
    if (typeof value !== "string" || !/^(?:0|-?[1-9]\d*)$/.test(value)) {
      throw new TypeError("bigint transition patch values must use canonical decimal strings");
    }
    return BigInt(value);
  }
  if (typeof current === "number") {
    if (typeof value !== "number" || !Number.isFinite(value)) {
      throw new TypeError("number transition patch values must be finite numbers");
    }
    return value;
  }
  return value;
}

export function applyPostgresRegistryTransition<T extends VersionedRecord>(
  codec: CodecLike<T>,
  record: T,
  transition: StoreTransition,
  op: string,
): T {
  if (transition.expectedState !== undefined && record.state !== transition.expectedState) {
    throw postgresRegistryConflict(op, "record state did not match the conditional transition", record.recordVersion);
  }
  const mutable: Record<string, unknown> = { ...(record as Record<string, unknown>) };
  if (transition.targetState !== undefined) {
    if (!("state" in mutable)) {
      throw postgresRegistryConflict(op, "record does not have a state field", record.recordVersion);
    }
    mutable.state = transition.targetState;
  }
  if (transition.patch !== undefined) {
    for (const [key, value] of Object.entries(transition.patch)) {
      if (key === "recordVersion" || key === "updatedAt" || key === "createdAt") {
        throw postgresRegistryConflict(op, "transition patch cannot write store-controlled fields", record.recordVersion);
      }
      if (value === null && key in mutable) {
        delete mutable[key];
      } else {
        mutable[key] = materializePatchValue(mutable[key], value, key);
      }
    }
  }
  if (transition.evidence !== undefined) {
    if ("evidence" in mutable) {
      mutable.evidence = transition.evidence;
    } else if ("checkpoint" in mutable) {
      mutable.checkpoint = transition.evidence;
    }
  }
  mutable.recordVersion = record.recordVersion + 1n;
  if ("updatedAt" in mutable) {
    mutable.updatedAt = postgresRegistryNow();
  }
  return clonePostgresRegistryRecord(codec, mutable as T);
}

function cursorForOffset(offset: number): string {
  return Buffer.from(JSON.stringify({ v: 1, offset }), "utf8").toString("base64url");
}

function offsetForCursor(cursor: string | undefined, op: string): number {
  if (cursor === undefined) return 0;
  try {
    const decoded = JSON.parse(Buffer.from(cursor, "base64url").toString("utf8")) as { v?: unknown; offset?: unknown };
    if (decoded.v === 1 && Number.isSafeInteger(decoded.offset) && (decoded.offset as number) >= 0) {
      return decoded.offset as number;
    }
  } catch {
    // invalid cursor is reported below
  }
  throw postgresRegistryConflict(op, "registry list cursor is invalid");
}

function stableString(value: unknown): string {
  if (typeof value === "bigint") return value.toString(10).padStart(24, "0");
  if (typeof value === "number") return String(value).padStart(12, "0");
  return String(value ?? "");
}

export function filterAndPagePostgresRegistryRows<T extends object>(
  rows: readonly T[],
  filter: JsonObject,
  pageRequest: PageRequest,
  sortKeys: readonly string[],
  op: string,
): Page<T> {
  const normalized = normalizePageRequest(pageRequest);
  const filtered = rows.filter((row) => Object.entries(filter).every(([key, expected]) => {
    const actual = (row as Record<string, unknown>)[key];
    if (typeof actual === "bigint" && typeof expected === "string") return actual.toString() === expected;
    return actual === expected;
  }));
  filtered.sort((left, right) => {
    for (const key of sortKeys) {
      const cmp = stableString((left as Record<string, unknown>)[key]).localeCompare(stableString((right as Record<string, unknown>)[key]));
      if (cmp !== 0) return cmp;
    }
    return 0;
  });
  const start = offsetForCursor(normalized.cursor, op);
  const items = filtered.slice(start, start + normalized.limit);
  const end = start + items.length;
  return { items, ...(end < filtered.length ? { nextCursor: cursorForOffset(end) } : {}) };
}

export function assertPostgresRegistryOperation(options: CallOptions | undefined, op: string): void {
  assertOperationCanStart(options, op);
}

function assertSchemaName(schema: string): string {
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(schema) || schema.length > 63) {
    throw new TypeError("PostgreSQL registry schema must be a valid non-empty PostgreSQL identifier of at most 63 characters");
  }
  return schema;
}

function quoteIdentifier(identifier: string): string {
  return `"${identifier.replaceAll('"', '""')}"`;
}

function documentJson(value: unknown): unknown {
  return typeof value === "string" ? JSON.parse(value) : value;
}

interface CanonicalRow {
  readonly record_table: string;
  readonly record_key: string;
  readonly document: unknown;
  readonly record_version: unknown;
}

interface IdempotencyRow {
  readonly scope: string;
  readonly idempotency_key: string;
  readonly record_table: string;
  readonly record_key: string;
  readonly created_at_unix_ms: unknown;
}

function rowVersion(row: CanonicalRow): bigint {
  return BigInt(String(row.record_version));
}

async function unsafeRows<T extends object>(sql: PostgresRegistryQueryable, text: string, params: readonly unknown[] = []): Promise<readonly T[]> {
  return await sql.unsafe(text, params as never[]) as unknown as readonly T[];
}

async function unsafeCount(sql: PostgresRegistryQueryable, text: string, params: readonly unknown[] = []): Promise<bigint> {
  const rows = await sql.unsafe(text, params as never[]) as unknown as { readonly length: number; readonly count?: number };
  return BigInt(rows.count ?? rows.length ?? 0);
}

/**
 * Canonical versioned PostgreSQL control-plane storage primitive. Records are
 * immutable canonical JSON documents at the boundary, while row locks plus SQL
 * CAS make every mutation and multi-row commit atomic in one database transaction.
 */
export class PostgresCanonicalRegistryStore {
  readonly schema: string;
  private readonly schemaSql: string;

  constructor(readonly sql: Sql, schema = "tenantdb_registry") {
    this.schema = assertSchemaName(schema);
    this.schemaSql = quoteIdentifier(this.schema);
  }

  async migrate(): Promise<void> {
    const schema = this.schemaSql;
    await this.sql.begin(async (tx) => {
      await tx.unsafe(`SELECT pg_advisory_xact_lock(hashtext($1))`, [this.schema]);
      const statements = [
        `CREATE SCHEMA IF NOT EXISTS ${schema}`,
        `CREATE TABLE IF NOT EXISTS ${schema}.registry_meta (
           singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
           schema_version integer NOT NULL,
           created_at timestamptz NOT NULL DEFAULT now(),
           updated_at timestamptz NOT NULL DEFAULT now()
         )`,
        `INSERT INTO ${schema}.registry_meta(singleton,schema_version) VALUES(true,1)
         ON CONFLICT (singleton) DO NOTHING`,
        `CREATE TABLE IF NOT EXISTS ${schema}.canonical_records (
           record_table text NOT NULL,
           record_key text NOT NULL,
           document jsonb NOT NULL,
           record_version bigint NOT NULL CHECK (record_version > 0),
           created_at timestamptz NOT NULL DEFAULT now(),
           updated_at timestamptz NOT NULL DEFAULT now(),
           PRIMARY KEY(record_table,record_key)
         )`,
        `CREATE TABLE IF NOT EXISTS ${schema}.idempotency_keys (
           scope text NOT NULL,
           idempotency_key text NOT NULL,
           record_table text NOT NULL,
           record_key text NOT NULL,
           created_at_unix_ms bigint NOT NULL,
           created_at timestamptz NOT NULL DEFAULT now(),
           PRIMARY KEY(scope,idempotency_key)
         )`,
        // Early alpha registries accidentally stored canonical JSON as a jsonb
        // string rather than a jsonb object. Normalize those rows before building
        // expression indexes; fresh registries are unaffected.
        `UPDATE ${schema}.canonical_records
         SET document=(document #>> '{}')::jsonb
         WHERE jsonb_typeof(document) = 'string'`,
        // Replace the original non-unique partial index. PostgreSQL treats a
        // missing unique index and an existing non-unique index with the same
        // name as satisfied IF NOT EXISTS, so the migration must explicitly
        // drop the old shape before recreating it as the uniqueness invariant.
        `DROP INDEX IF EXISTS ${schema}.canonical_records_tenant_incarnation_idx`,
        `CREATE UNIQUE INDEX IF NOT EXISTS canonical_records_tenant_incarnation_idx
         ON ${schema}.canonical_records ((document->>'tenantId'))
         WHERE record_table = 'tenant_records' AND document->>'tenantId' IS NOT NULL AND COALESCE(document->>'state', '') NOT IN ('purged','erased')`,
      ];
      for (const statement of statements) {
        await tx.unsafe(statement);
      }
      const version = await tx.unsafe(`SELECT schema_version FROM ${schema}.registry_meta WHERE singleton=true`) as unknown as { schema_version?: unknown }[];
      if (Number(version[0]?.schema_version) !== 1) {
        throw postgresRegistryConflict("PostgresCanonicalRegistryStore.migrate", "unsupported PostgreSQL control-plane registry schema version");
      }
    });
  }

  async transaction<T>(
    callback: (tx: PostgresCanonicalRegistryTransaction) => Promise<T> | T,
    options: { readonly serializable?: boolean; readonly serializationRetries?: number } = {},
  ): Promise<T> {
    const retries = options.serializable === true ? options.serializationRetries ?? 3 : 0;
    for (let attempt = 0; ; attempt += 1) {
      try {
        const run = async (tx: TransactionSql) => await callback(new PostgresCanonicalRegistryTransaction(tx, this.schemaSql));
        return options.serializable === true
          ? await this.sql.begin("isolation level serializable", run)
          : await this.sql.begin(run);
      } catch (error) {
        const code = typeof error === "object" && error !== null && "code" in error ? (error as { code?: unknown }).code : undefined;
        if (code !== "40001" || attempt >= retries) throw error;
      }
    }
  }
}

export class PostgresCanonicalRegistryTransaction {
  constructor(private readonly tx: TransactionSql, private readonly schemaSql: string) {}

  private table(): string {
    return `${this.schemaSql}.canonical_records`;
  }

  private idempotencyTable(): string {
    return `${this.schemaSql}.idempotency_keys`;
  }

  /** Transaction-scoped advisory lock for invariants whose rows may not exist yet. */
  async advisoryXactLock(namespace: string, key: string): Promise<void> {
    await unsafeRows(this.tx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, [`${namespace}:${key}`]);
  }

  async readRecord<T>(table: EmbeddedRegistryTable, key: string, codec: CodecLike<T>, lock = false): Promise<T | undefined> {
    const rows = await unsafeRows<CanonicalRow>(
      this.tx,
      `SELECT * FROM ${this.table()} WHERE record_table=$1 AND record_key=$2${lock ? " FOR UPDATE" : ""}`,
      [table, key],
    );
    const row = rows[0];
    return row === undefined ? undefined : codec.deserialize(documentJson(row.document));
  }

  async readRecordRow<T>(table: EmbeddedRegistryTable, key: string, codec: CodecLike<T>, lock = false): Promise<{ readonly record: T; readonly rowRecordVersion: bigint } | undefined> {
    const rows = await unsafeRows<CanonicalRow>(
      this.tx,
      `SELECT * FROM ${this.table()} WHERE record_table=$1 AND record_key=$2${lock ? " FOR UPDATE" : ""}`,
      [table, key],
    );
    const row = rows[0];
    return row === undefined ? undefined : { record: codec.deserialize(documentJson(row.document)), rowRecordVersion: rowVersion(row) };
  }

  async listRecords<T>(table: EmbeddedRegistryTable, codec: CodecLike<T>, lock = false): Promise<readonly T[]> {
    const rows = await unsafeRows<CanonicalRow>(
      this.tx,
      `SELECT * FROM ${this.table()} WHERE record_table=$1 ORDER BY record_key ASC${lock ? " FOR UPDATE" : ""}`,
      [table],
    );
    return rows.map((row) => codec.deserialize(documentJson(row.document)));
  }

  async insertRecord<T>(table: EmbeddedRegistryTable, key: string, codec: CodecLike<T>, record: T & VersionedRecord, op: string): Promise<void> {
    const document = codec.serialize(record);
    try {
      await unsafeCount(
        this.tx,
        `INSERT INTO ${this.table()}(record_table,record_key,document,record_version) VALUES($1,$2,$3::jsonb,$4)`,
        [table, key, document, record.recordVersion.toString()],
      );
    } catch (error) {
      if (typeof error === "object" && error !== null && "code" in error && (error as { code?: unknown }).code === "23505") {
        throw postgresRegistryConflict(op, "canonical registry record or active tenant incarnation already exists", record.recordVersion);
      }
      throw error;
    }
  }

  async updateRecordCas<T>(table: EmbeddedRegistryTable, key: string, expectedRecordVersion: bigint, codec: CodecLike<T>, record: T & VersionedRecord, op: string): Promise<void> {
    if (record.recordVersion !== expectedRecordVersion + 1n) {
      throw postgresRegistryConflict(op, "updated canonical record must increment exactly one record version", record.recordVersion);
    }
    const count = await unsafeCount(
      this.tx,
      `UPDATE ${this.table()} SET document=$3::jsonb,record_version=$4,updated_at=now()
       WHERE record_table=$1 AND record_key=$2 AND record_version=$5`,
      [table, key, codec.serialize(record), record.recordVersion.toString(), expectedRecordVersion.toString()],
    );
    if (count !== 1n) {
      throw postgresRegistryConflict(op, "canonical registry row CAS failed", expectedRecordVersion);
    }
  }

  async upsertRecord<T>(table: EmbeddedRegistryTable, key: string, codec: CodecLike<T>, record: T & VersionedRecord, op: string): Promise<void> {
    const existing = await this.readRecordRow(table, key, codec, true);
    if (existing === undefined) {
      await this.insertRecord(table, key, codec, record, op);
      return;
    }
    if (record.recordVersion <= existing.rowRecordVersion) {
      throw postgresRegistryConflict(op, "upserted canonical record does not advance the durable row version", existing.rowRecordVersion);
    }
    await this.updateRecordCas(table, key, existing.rowRecordVersion, codec, record, op);
  }

  async readIdempotency(scope: string, idempotencyKey: string): Promise<EmbeddedRegistryIdempotencyEntry | undefined> {
    const rows = await unsafeRows<IdempotencyRow>(
      this.tx,
      `SELECT * FROM ${this.idempotencyTable()} WHERE scope=$1 AND idempotency_key=$2`,
      [scope, idempotencyKey],
    );
    const row = rows[0];
    if (row === undefined) return undefined;
    return {
      scope: row.scope,
      idempotencyKey: row.idempotency_key,
      recordTable: row.record_table as EmbeddedRegistryTable,
      recordKey: row.record_key,
      createdAtUnixMs: Number(row.created_at_unix_ms),
    };
  }

  async insertIdempotency(entry: EmbeddedRegistryIdempotencyEntry, op: string): Promise<void> {
    try {
      await unsafeCount(
        this.tx,
        `INSERT INTO ${this.idempotencyTable()}(scope,idempotency_key,record_table,record_key,created_at_unix_ms) VALUES($1,$2,$3,$4,$5)`,
        [entry.scope, entry.idempotencyKey, entry.recordTable, entry.recordKey, entry.createdAtUnixMs],
      );
    } catch (error) {
      if (typeof error === "object" && error !== null && "code" in error && (error as { code?: unknown }).code === "23505") {
        throw postgresRegistryConflict(op, "registry idempotency key already exists");
      }
      throw error;
    }
  }

  async findTenantKeyById(table: EmbeddedRegistryTable, tenantId: string): Promise<string | undefined> {
    const rows = await unsafeRows<{ record_key: string }>(
      this.tx,
      `SELECT record_key FROM ${this.table()}
       WHERE record_table=$1 AND document->>'tenantId'=$2 AND COALESCE(document->>'state', '') NOT IN ('purged','erased')
       ORDER BY record_key ASC LIMIT 1`,
      [table, tenantId],
    );
    return rows[0]?.record_key;
  }
}
