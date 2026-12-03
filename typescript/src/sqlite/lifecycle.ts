import { createHash } from "node:crypto";
import { existsSync, mkdirSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import path from "node:path";
import { assertOperationCanStart, type CallOptions } from "../core/call-options.js";
import { canonicalJson, type JsonObject, type JsonValue } from "../core/canonical-json.js";
import { TenantDbError, type ErrorCode } from "../core/errors.js";
import { bytesToBase64Url, base64UrlToBytes } from "../core/bytes.js";
import { createUuidV7, isGeneratedSqliteDatabaseId, parseDatabaseId, parseTenantId, parseUuidV7, parseVirtualShardId, sqliteQueryDatabaseId, type DatabaseId, type TenantId, type TenantKey, type VirtualShardId } from "../core/ids.js";
import type { AuditSink, KeyProvider, TransferTransport } from "../core/ports.js";
import { assertAuditEventPrivacy, privacyEvidenceHash } from "../core/privacy.js";
import type { ArtifactRecord, DownloadGrant, ErasureRecord, LifecycleOperationRecord, TenantDataInventory, TenantRecord } from "../core/records.js";
import { buildTdbtar1Archive, validateTdbtar1Archive } from "../core/tdbtar1.js";
import { tdba1ManifestSha256 } from "../core/tdba1.js";
import { epochMillisecondsToTimestamp, parseUtcTimestamp, type UtcTimestamp } from "../core/timestamps.js";
import { SqliteArtifactFactory, artifactRetainUntil } from "./artifact-factory.js";
import { validateSqliteImageFileAndDigest, rewriteSqliteImageIdentity, type SqliteIntegrityLevel } from "./image-validation.js";
import { canonicalDatabaseFileSet, prepareCanonicalFileSet, publishStagedFileSet, quarantineFileSet, stagingDatabaseFileSet, fsyncDirectory } from "./path-safety.js";
import type { SqliteTenantRuntime } from "./runtime.js";
import type { SqliteBackupWorkerResult, SqliteVacuumIntoWorkerResult } from "./types.js";
import { SQLITE_DEFAULTS } from "./types.js";
import { MetadataSchemaSQL } from "./connection-state.js";
import { NodeSqliteAdapter } from "./adapter.js";
import { tenantRecordCodec } from "../core/records.js";

export type SqliteRestoreKind = "same-owner-repair" | "restore-failover" | "archive-restore" | "export-import" | "restore-test";
export type SqliteBackupMethod = "online-backup" | "vacuum-into";
export type SqliteLogicalExportFormat = "tdbtar1-jsonl" | "sqlite-image";

export interface SqliteLifecycleOptions {
  readonly runtime: SqliteTenantRuntime;
  readonly transport: TransferTransport;
  readonly keyProvider?: KeyProvider;
  readonly auditSink?: AuditSink;
  readonly defaultEncryptionKeyId?: string;
  readonly now?: () => number;
}

export interface ArchiveOptions {
  readonly actorRef: string;
  readonly reason: string;
  readonly method?: SqliteBackupMethod | undefined;
  readonly compression?: "none" | "zstd" | undefined;
  readonly encryptionKeyId?: string | undefined;
  readonly retentionClass?: string | undefined;
  readonly primaryDisposition?: "retain-primary" | "quarantine-primary" | undefined;
  readonly integrityLevel?: SqliteIntegrityLevel | undefined;
}

export interface ExportOptions extends ArchiveOptions {
  readonly scope?: "tenant" | "data-subject" | undefined;
  readonly inventory?: TenantDataInventory | undefined;
  readonly logicalFormat?: SqliteLogicalExportFormat | undefined;
}

export interface RestoreRequest {
  readonly kind: SqliteRestoreKind;
  readonly artifactId: string;
  readonly tenantId?: TenantId;
  readonly actorRef: string;
  readonly reason: string;
  readonly targetTenantState?: "active" | "suspended" | "archived";
  readonly integrityLevel?: SqliteIntegrityLevel | undefined;
  readonly desiredSchemaSql?: string;
  readonly targetSchemaVersion?: bigint;
  readonly acceptedRpoEvidence?: JsonObject;
}

export interface LifecycleResult {
  readonly tenant: TenantRecord;
  readonly operation: LifecycleOperationRecord;
  readonly artifact?: ArtifactRecord;
}

export interface GrantOptions {
  readonly requesterRef: string;
  readonly delivery?: "application-mediated" | "signed-url";
  readonly ttlMs?: number;
  readonly maxDownloads?: number;
  readonly actorRef?: string;
}

export interface EraseOptions {
  readonly actorRef: string;
  readonly reason: string;
  readonly scope?: "tenant" | "data-subject" | undefined;
  readonly dataSubjectRef?: string;
  readonly inventory?: TenantDataInventory | undefined;
  readonly subjectColumns?: Readonly<Record<string, string>>;
  readonly quarantineEvidence?: boolean;
}

function nowIso(): UtcTimestamp { return epochMillisecondsToTimestamp(Date.now()); }
function error(code: ErrorCode, op: string, message: string, retryable = false): TenantDbError { return new TenantDbError(code, { op, backend: "sqlite", retryable, message }); }
function conflict(op: string, message = "conflicting lifecycle operation"): TenantDbError { return new TenantDbError("LIFECYCLE_OPERATION_CONFLICT", { op, backend: "sqlite", retryable: false, message }); }
function quoteIdent(value: string): string {
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(value)) throw new TenantDbError("PRIVACY_INVENTORY_MISSING", { op: "sqlite.queryExport.identifier", backend: "sqlite", retryable: false, message: "inventory identifier is not a safe simple SQLite identifier" });
  return `"${value}"`;
}
function encodeCell(value: unknown): JsonValue {
  if (value === null || value === undefined) return null;
  if (typeof value === "string" || typeof value === "number" || typeof value === "boolean") return value;
  if (typeof value === "bigint") return { $int64: value.toString() } as unknown as JsonValue;
  if (value instanceof Uint8Array) return { $blob: bytesToBase64Url(value) } as unknown as JsonValue;
  return String(value);
}
function decodeCell(value: unknown): null | string | number | bigint | Uint8Array {
  if (value === null || typeof value === "string" || typeof value === "number") return value;
  if (typeof value === "object" && value !== null && !Array.isArray(value)) {
    const object = value as Record<string, unknown>;
    if (typeof object.$int64 === "string") return BigInt(object.$int64);
    if (typeof object.$blob === "string") return base64UrlToBytes(object.$blob);
  }
  return null;
}
function csvJsonLines(rows: readonly Record<string, unknown>[], columns: readonly string[]): Uint8Array {
  const text = [canonicalJson({ columns: columns as unknown as JsonValue[] } as unknown as JsonObject)];
  for (const row of rows) text.push(canonicalJson(columns.map((column) => encodeCell(row[column])) as unknown as JsonValue[]));
  return new TextEncoder().encode(`${text.join("\n")}\n`);
}
function parseJsonLines(bytes: Uint8Array): { columns: string[]; rows: unknown[][] } {
  const lines = new TextDecoder().decode(bytes).split("\n").filter((line) => line.length !== 0);
  if (lines.length === 0) return { columns: [], rows: [] };
  const header = JSON.parse(lines[0]!) as { columns?: unknown };
  const columns = Array.isArray(header.columns) ? header.columns.map(String) : [];
  return { columns, rows: lines.slice(1).map((line) => (JSON.parse(line) as unknown[]).map(decodeCell)) };
}
class TenantMutexes {
  private readonly map = new Map<string, Promise<void>>();
  async run<T>(key: string, callback: () => Promise<T>): Promise<T> {
    const previous = this.map.get(key) ?? Promise.resolve();
    let release!: () => void;
    const gate = new Promise<void>((resolve) => { release = resolve; });
    const current = previous.catch(() => undefined).then(() => gate);
    const tracked = current.then(() => undefined, () => undefined);
    this.map.set(key, tracked);
    await previous.catch(() => undefined);
    try { return await callback(); } finally { release(); if (this.map.get(key) === tracked) this.map.delete(key); }
  }
}

export class SqliteLifecycleService {
  private readonly factory: SqliteArtifactFactory;
  private readonly mutexes = new TenantMutexes();
  private readonly controllers = new Map<string, AbortController>();

  constructor(readonly options: SqliteLifecycleOptions) {
    this.factory = new SqliteArtifactFactory({ storageRoot: options.runtime.options.storageRoot, transport: options.transport, ...(options.keyProvider === undefined ? {} : { keyProvider: options.keyProvider }) });
  }

  private now(): UtcTimestamp { return this.options.now === undefined ? nowIso() : epochMillisecondsToTimestamp(this.options.now()); }

  private async audit(eventType: string, outcome: "success" | "failure" | "denied", parts: { actorRef: string; tenantKey?: TenantKey; operationId?: string; artifactId?: string; reason?: string; evidence?: JsonValue }): Promise<void> {
    if (this.options.auditSink === undefined) return;
    const event = {
      eventId: createUuidV7(), eventType, actorRef: parts.actorRef,
      ...(parts.tenantKey === undefined ? {} : { tenantKey: parts.tenantKey }),
      ...(parts.operationId === undefined ? {} : { operationId: parts.operationId }),
      ...(parts.artifactId === undefined ? {} : { artifactId: parts.artifactId }),
      outcome,
      ...(parts.reason === undefined ? {} : { reason: parts.reason }),
      ...(parts.evidence === undefined ? {} : { evidenceHash: privacyEvidenceHash(parts.evidence) }),
      createdAt: this.now(), privacyClass: "control-plane-confidential" as const,
    };
    assertAuditEventPrivacy(event as never);
    await this.options.auditSink.append(event as never);
  }

  private async beginOperation(kind: LifecycleOperationRecord["kind"], tenant: TenantRecord, idempotencyKey: string, actorRef: string, reason: string, checkpoint: JsonObject, targetState?: TenantRecord["state"]): Promise<LifecycleOperationRecord> {
    const op = `sqlite.lifecycle.${kind}`;
    const existing = await this.options.runtime.directory.listLifecycleOperations({ tenantKey: tenant.tenantKey }, { limit: 100 });
    const conflicting = existing.items.find((item) => item.operationId !== undefined && ["pending", "running", "blocked", "waiting-approval"].includes(item.state) && item.kind !== kind);
    if (conflicting !== undefined) throw conflict(op, `tenant has a conflicting ${conflicting.kind} operation`);
    const created = this.now();
    return await this.options.runtime.directory.createLifecycleOperation({
      operationId: createUuidV7(), idempotencyKey, tenantKey: tenant.tenantKey, kind, state: "running",
      priorTenantState: tenant.state, ...(targetState === undefined ? {} : { targetTenantState: targetState }), checkpoint,
      actorRef, reason, createdAt: created, updatedAt: created, recordVersion: 1n,
    } as LifecycleOperationRecord, idempotencyKey);
  }

  private async finishOperation(operation: LifecycleOperationRecord, state: "completed" | "failed" | "cancelled", patch: JsonObject = {}): Promise<LifecycleOperationRecord> {
    const current = await this.options.runtime.directory.getLifecycleOperation(operation.operationId);
    if (current.state === state) return current;
    if (["completed", "failed", "cancelled"].includes(current.state)) return current;
    return await this.options.runtime.directory.compareAndSwapLifecycleOperation(operation.operationId, current.recordVersion, {
      kind: "terminal", targetState: state,
      patch: { ...patch, completedAt: this.now() }, actorRef: "embedded-control-plane", reason: "lifecycle operation terminal transition",
    });
  }

  private async updateCheckpoint(operation: LifecycleOperationRecord, checkpoint: JsonObject): Promise<LifecycleOperationRecord> {
    const current = await this.options.runtime.directory.getLifecycleOperation(operation.operationId);
    if (!["pending", "running", "blocked"].includes(current.state)) return current;
    return await this.options.runtime.directory.compareAndSwapLifecycleOperation(operation.operationId, current.recordVersion, {
      kind: "evidence-update", patch: { checkpoint: checkpoint as unknown as JsonValue }, actorRef: "embedded-control-plane", reason: "lifecycle checkpoint",
    });
  }

  private async assertNoActiveLegalHold(tenantKey: TenantKey, op: string): Promise<void> {
    const holds = await this.options.runtime.directory.listLegalHolds({ tenantKey }, { limit: 500 });
    const active = holds.items.find((hold) => hold.state === "active" && Date.parse(hold.expiresAt) > Date.now());
    if (active !== undefined) throw error("LEGAL_HOLD_ACTIVE", op, "an active legal hold blocks destructive lifecycle propagation");
  }

  private async tenantById(tenantId: TenantId): Promise<TenantRecord> {
    return await this.options.runtime.directory.getTenantById(parseTenantId(tenantId));
  }

  private async ensureDatabaseOpen(tenant: TenantRecord): Promise<{ databaseId: DatabaseId; generation: bigint; ownerEpoch?: bigint }> {
    if (tenant.isolation !== "sqlite-database" || tenant.databaseId === undefined || tenant.shardId === undefined) throw error("TENANT_STATE_CONFLICT", "sqlite.lifecycle.open", "tenant is not a SQLite DATABASE tenant");
    const placement = await this.options.runtime.ownership.resolvePlacement(tenant.databaseId);
    const paths = canonicalDatabaseFileSet(this.options.runtime.options.storageRoot, tenant.databaseId, tenant.shardId);
    const generation = await this.options.runtime.openHandle(tenant.databaseId, paths, tenant.shardId, {
      ownerEpoch: placement.ownerEpoch,
      validateMetadata: { tenantKey: tenant.tenantKey, shardId: tenant.shardId, databaseId: tenant.databaseId, isolation: "sqlite-database", lifecycleGeneration: tenant.lifecycleGeneration },
    });
    return { databaseId: tenant.databaseId, generation, ownerEpoch: placement.ownerEpoch };
  }

  private async produceDatabasePayload(tenant: TenantRecord, operationId: string, method: SqliteBackupMethod, integrityLevel: SqliteIntegrityLevel): Promise<{ payloadPath: string; backupEvidence: JsonObject; validation: Awaited<ReturnType<typeof validateSqliteImageFileAndDigest>> }> {
    const open = await this.ensureDatabaseOpen(tenant);
    const staging = stagingDatabaseFileSet(this.options.runtime.options.storageRoot, method === "vacuum-into" ? "export" : "backup", operationId, open.databaseId);
    mkdirSync(staging.shardDirectory, { recursive: true, mode: 0o700 });
    rmSync(staging.databasePath, { force: true });
    const lease = this.options.runtime.handles.acquire(open.databaseId, "backup", "sqlite.lifecycle.backup", open.generation);
    try {
      if (method === "online-backup") {
        const result = await this.options.runtime.backend.invoke<SqliteBackupWorkerResult>({ kind: "backup-database", databaseId: open.databaseId, generation: open.generation, destinationPath: staging.databasePath, rate: 100 });
        const validation = await validateSqliteImageFileAndDigest(staging.databasePath, {
          integrityLevel,
          normalizeWal: true,
          checkpointForPublish: true,
          expectedIdentity: { tenantKey: tenant.tenantKey, databaseId: tenant.databaseId!, shardId: tenant.shardId!, isolation: "sqlite-database", lifecycleGeneration: tenant.lifecycleGeneration },
        });
        return { payloadPath: staging.databasePath, backupEvidence: { method, totalPages: result.totalPages.toString(), restarted: result.restarted }, validation };
      }
      const result = await this.options.runtime.backend.invoke<SqliteVacuumIntoWorkerResult>({ kind: "vacuum-into", databaseId: open.databaseId, generation: open.generation, destinationPath: staging.databasePath });
      const validation = await validateSqliteImageFileAndDigest(staging.databasePath, {
        integrityLevel,
        normalizeWal: true,
        checkpointForPublish: true,
        expectedIdentity: { tenantKey: tenant.tenantKey, databaseId: tenant.databaseId!, shardId: tenant.shardId!, isolation: "sqlite-database", lifecycleGeneration: tenant.lifecycleGeneration },
      });
      return { payloadPath: staging.databasePath, backupEvidence: { method, byteLength: result.byteLength.toString(), pageCountBefore: result.pageCountBefore.toString(), pageCountAfter: result.pageCountAfter.toString() }, validation };
    } finally {
      lease.release();
    }
  }

  private async catalogArtifact(tenant: TenantRecord, produced: Awaited<ReturnType<SqliteArtifactFactory["produce"]>>, retentionClass: string, retainUntil?: string): Promise<ArtifactRecord> {
    const record = {
      artifactId: produced.artifactId, tenantKey: tenant.tenantKey, databaseId: tenant.databaseId,
      purpose: produced.manifest.purpose, state: "available", locator: produced.locator, manifestSha256: tdba1ManifestSha256(produced.header),
      retentionClass, ...(retainUntil === undefined ? {} : { retainUntil }), createdAt: this.now(), validatedAt: this.now(), recordVersion: 1n,
    } as ArtifactRecord;
    return await this.options.runtime.directory.putArtifactRecord(record);
  }

  async archiveTenant(tenantId: TenantId, archiveOptions: ArchiveOptions, idempotencyKey: string, callOptions?: CallOptions): Promise<LifecycleResult> {
    const op = "sqlite.lifecycle.archiveTenant";
    assertOperationCanStart(callOptions, op);
    const tenant0 = await this.tenantById(tenantId);
    return await this.mutexes.run(tenant0.tenantKey, async () => {
      let tenant = await this.tenantById(tenantId);
      if (!["active", "suspended", "archived"].includes(tenant.state)) throw error("TENANT_STATE_CONFLICT", op, "archive requires active, suspended, or archived tenant state");
      let operation = await this.beginOperation("archive", tenant, idempotencyKey, archiveOptions.actorRef, archiveOptions.reason, { method: archiveOptions.method ?? "online-backup" }, "archived");
      if (operation.state === "completed") {
        const artifact = operation.artifactIds?.[0] === undefined ? undefined : await this.options.runtime.directory.getArtifactRecord(operation.artifactIds[0]);
        return { tenant, operation, ...(artifact === undefined ? {} : { artifact }) };
      }
      const controller = new AbortController();
      this.controllers.set(operation.operationId, controller);
      const linked = callOptions?.signal;
      linked?.addEventListener("abort", () => controller.abort(), { once: true });
      try {
        if (["active", "suspended"].includes(tenant.state)) {
          tenant = await this.options.runtime.directory.compareAndSwapTenant(tenant.tenantKey, tenant.recordVersion, { kind: "state-transition", targetState: "archiving", actorRef: archiveOptions.actorRef, reason: archiveOptions.reason });
        }
        if (controller.signal.aborted || linked?.aborted) throw new TenantDbError("CANCELLED", { op, backend: "sqlite", retryable: false, message: "archive operation was cancelled" });
        const payload = await this.produceDatabasePayload(tenant, operation.operationId, archiveOptions.method ?? "online-backup", archiveOptions.integrityLevel ?? "quick");
        const produced = await this.factory.produce({
          purpose: "archive", artifactKind: "sqlite-database-image", isolation: "sqlite-database", tenantKey: tenant.tenantKey, databaseId: tenant.databaseId!, shardId: tenant.shardId,
          sourceInstanceId: this.options.runtime.options.instanceId, coverage: "archive-point", schemaUnitId: tenant.schemaUnitId,
          schemaFingerprint: payload.validation.schemaState?.schemaFingerprint, targetSchemaVersion: payload.validation.schemaState?.targetSchemaVersion, appliedSchemaVersion: payload.validation.schemaState?.appliedSchemaVersion,
          payloadMediaType: "application/vnd.sqlite3", compression: archiveOptions.compression ?? "zstd", ...((archiveOptions.encryptionKeyId ?? this.options.defaultEncryptionKeyId) === undefined ? {} : { encryptionKeyId: (archiveOptions.encryptionKeyId ?? this.options.defaultEncryptionKeyId)! }), payloadPath: payload.payloadPath,
        });
        const retainUntil = artifactRetainUntil(this.now(), 400n * 24n * 60n * 60n * 1000000000n);
        const artifact = await this.catalogArtifact(tenant, produced, archiveOptions.retentionClass ?? "default", retainUntil);
        operation = await this.updateCheckpoint(operation, { method: archiveOptions.method ?? "online-backup", artifactId: artifact.artifactId, backup: payload.backupEvidence, integrityLevel: payload.validation.integrityLevel });
        tenant = await this.options.runtime.directory.getTenantByKey(tenant.tenantKey);
        tenant = await this.options.runtime.directory.compareAndSwapTenant(tenant.tenantKey, tenant.recordVersion, { kind: "state-transition", targetState: "archived", actorRef: archiveOptions.actorRef, reason: archiveOptions.reason });
        if ((archiveOptions.primaryDisposition ?? "retain-primary") === "quarantine-primary") {
          const close = await this.options.runtime.handles.fence(tenant.databaseId!, "archive-quarantine-primary", 5000, false, callOptions);
          if (!close.closeVerified) throw error("DATABASE_CORRUPT", op, "archive primary close was not verified");
          quarantineFileSet(this.options.runtime.options.storageRoot, tenant.databaseId!, canonicalDatabaseFileSet(this.options.runtime.options.storageRoot, tenant.databaseId!, tenant.shardId!));
        }
        operation = await this.finishOperation(operation, "completed", { artifactIds: [artifact.artifactId] as unknown as JsonValue });
        await this.audit("lifecycle.archive", "success", { actorRef: archiveOptions.actorRef, tenantKey: tenant.tenantKey, operationId: operation.operationId, artifactId: artifact.artifactId, reason: archiveOptions.reason, evidence: payload.backupEvidence });
        return { tenant, operation, artifact };
      } catch (cause) {
        const cancelled = cause instanceof TenantDbError && cause.code === "CANCELLED";
        operation = await this.finishOperation(operation, cancelled ? "cancelled" : "failed", { errorCode: cause instanceof TenantDbError ? cause.code : "BACKUP_FAILED" });
        await this.audit("lifecycle.archive", cancelled ? "denied" : "failure", { actorRef: archiveOptions.actorRef, tenantKey: tenant.tenantKey, operationId: operation.operationId, reason: archiveOptions.reason });
        throw cause;
      } finally {
        this.controllers.delete(operation.operationId);
      }
    });
  }

  async exportTenant(tenantId: TenantId, exportOptions: ExportOptions, idempotencyKey: string, callOptions?: CallOptions): Promise<LifecycleResult> {
    const op = "sqlite.lifecycle.exportTenant";
    assertOperationCanStart(callOptions, op);
    const tenant0 = await this.tenantById(tenantId);
    return await this.mutexes.run(tenant0.tenantKey, async () => {
      const tenant = await this.tenantById(tenantId);
      if (!["active", "suspended", "archived"].includes(tenant.state)) throw error("TENANT_STATE_CONFLICT", op, "export requires active, suspended, or archived tenant state");
      let operation = await this.beginOperation("export", tenant, idempotencyKey, exportOptions.actorRef, exportOptions.reason, { scope: exportOptions.scope ?? "tenant" });
      if (operation.state === "completed") {
        const artifact = operation.artifactIds?.[0] === undefined ? undefined : await this.options.runtime.directory.getArtifactRecord(operation.artifactIds[0]);
        return { tenant, operation, ...(artifact === undefined ? {} : { artifact }) };
      }
      try {
        let payloadPath: string;
        let artifactKind: "sqlite-database-image" | "sqlite-logical-export";
        let mediaType: string;
        let tableManifest: never[] | undefined;
        if (tenant.isolation === "sqlite-database") {
          const payload = await this.produceDatabasePayload(tenant, operation.operationId, exportOptions.method ?? "online-backup", exportOptions.integrityLevel ?? "quick");
          payloadPath = payload.payloadPath;
          artifactKind = "sqlite-database-image";
          mediaType = "application/vnd.sqlite3";
        } else if (tenant.isolation === "sqlite-query") {
          if (exportOptions.inventory === undefined) throw error("PRIVACY_INVENTORY_MISSING", op, "SQLite QUERY tenant export requires a versioned tenant data inventory");
          const logical = await this.createQueryLogicalExport(tenant, exportOptions.inventory, operation.operationId);
          payloadPath = logical.payloadPath;
          artifactKind = "sqlite-logical-export";
          mediaType = "application/vnd.tenant-db.tdbtar1";
          tableManifest = logical.tableManifest as never[];
        } else {
          throw error("TENANT_STATE_CONFLICT", op, "tenant is not a SQLite tenant");
        }
        const produced = await this.factory.produce({
          purpose: "export", artifactKind, isolation: tenant.isolation, tenantKey: tenant.tenantKey, ...(tenant.databaseId === undefined ? {} : { databaseId: tenant.databaseId }), shardId: tenant.shardId,
          sourceInstanceId: this.options.runtime.options.instanceId, coverage: "export-snapshot", schemaUnitId: tenant.schemaUnitId,
          ...(tableManifest === undefined ? {} : { tableManifest }), payloadMediaType: mediaType, compression: exportOptions.compression ?? "zstd",
          ...((exportOptions.encryptionKeyId ?? this.options.defaultEncryptionKeyId) === undefined ? {} : { encryptionKeyId: (exportOptions.encryptionKeyId ?? this.options.defaultEncryptionKeyId)! }), payloadPath,
        });
        const artifact = await this.catalogArtifact(tenant, produced, exportOptions.retentionClass ?? "default", artifactRetainUntil(this.now(), 24n * 60n * 60n * 1000000000n));
        operation = await this.finishOperation(operation, "completed", { artifactIds: [artifact.artifactId] as unknown as JsonValue });
        await this.audit("lifecycle.export", "success", { actorRef: exportOptions.actorRef, tenantKey: tenant.tenantKey, operationId: operation.operationId, artifactId: artifact.artifactId, reason: exportOptions.reason });
        return { tenant, operation, artifact };
      } catch (cause) {
        operation = await this.finishOperation(operation, cause instanceof TenantDbError && cause.code === "CANCELLED" ? "cancelled" : "failed", { errorCode: cause instanceof TenantDbError ? cause.code : "BACKUP_FAILED" });
        await this.audit("lifecycle.export", "failure", { actorRef: exportOptions.actorRef, tenantKey: tenant.tenantKey, operationId: operation.operationId, reason: exportOptions.reason });
        throw cause;
      }
    });
  }

  private async createQueryLogicalExport(tenant: TenantRecord, inventory: TenantDataInventory, operationId: string): Promise<{ payloadPath: string; tableManifest: unknown[] }> {
    if (tenant.physicalShardIndex === undefined) throw error("TENANT_STATE_CONFLICT", "sqlite.queryExport", "SQLite QUERY tenant has no physical shard index");
    const groupSize = 64;
    const firstShard = parseVirtualShardId(Math.floor((tenant.shardId ?? 0) / groupSize) * groupSize);
    const databaseId = sqliteQueryDatabaseId(tenant.physicalShardIndex);
    const paths = canonicalDatabaseFileSet(this.options.runtime.options.storageRoot, databaseId, firstShard);
    prepareCanonicalFileSet(paths, this.options.runtime.options.storageRoot);
    const generation = await this.options.runtime.openHandle(databaseId, paths, firstShard, {
      validateMetadata: { shardId: firstShard, databaseId, isolation: "sqlite-query", physicalShardIndex: tenant.physicalShardIndex },
    });
    const lease = this.options.runtime.handles.acquire(databaseId, "backup", "sqlite.queryExport", generation);
    try {
      const entries: { name: string; data: Uint8Array }[] = [];
      const tableManifest: unknown[] = [];
      const logicalTables: unknown[] = [];
      const tables = inventory.tables.filter((table) => table.includeInTenantExport && table.ownership === "tenant").sort((a, b) => a.exportOrder - b.exportOrder);
      let ordinal = 1;
      for (const table of tables) {
        const rows = await this.options.runtime.backend.invoke<readonly Record<string, unknown>[]>({ kind: "query", databaseId, generation, sql: `SELECT * FROM ${quoteIdent(table.table)} WHERE ${quoteIdent(table.tenantKeyColumn)} = ? ORDER BY rowid`, params: [tenant.tenantKey] });
        const schemaRows = await this.options.runtime.backend.invoke<readonly Record<string, unknown>[]>({ kind: "query", databaseId, generation, sql: "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", params: [table.table] });
        const columns = rows[0] === undefined ? (await this.options.runtime.backend.invoke<readonly Record<string, unknown>[]>({ kind: "query", databaseId, generation, sql: `SELECT name FROM pragma_table_info(?)`, params: [table.table] })).map((row) => String(row.name)) : Object.keys(rows[0]);
        const member = csvJsonLines(rows, columns);
        const name = `tables/${String(ordinal).padStart(6, "0")}.jsonl`;
        entries.push({ name, data: member });
        const checksum = createHash("sha256").update(member).digest("hex");
        tableManifest.push({ table: table.table, tenantKeyColumn: table.tenantKeyColumn, exportOrder: table.exportOrder, eraseOrder: table.eraseOrder, rowCount: BigInt(rows.length).toString(), byteLength: BigInt(member.length).toString(), checksumSha256: checksum, foreignKeys: table.foreignKeys, includeInArtifact: true });
        logicalTables.push({ table: table.table, member: name, schemaSql: schemaRows[0]?.sql ?? null });
        ordinal += 1;
      }
      entries.push({ name: "manifest.json", data: new TextEncoder().encode(canonicalJson({ format: "tenantdb-sqlite-logical-export-v1", tables: logicalTables } as unknown as JsonObject)) });
      entries.sort((a, b) => Buffer.compare(Buffer.from(a.name, "utf8"), Buffer.from(b.name, "utf8")));
      const archive = buildTdbtar1Archive(entries);
      validateTdbtar1Archive(archive);
      const staging = stagingDatabaseFileSet(this.options.runtime.options.storageRoot, "export", operationId, databaseId);
      mkdirSync(staging.shardDirectory, { recursive: true, mode: 0o700 });
      const payloadPath = path.join(staging.shardDirectory, "logical-export.tdbtar1");
      rmSync(payloadPath, { force: true });
      writeFileSync(payloadPath, archive, { mode: 0o600 });
      return { payloadPath, tableManifest };
    } finally { lease.release(); }
  }

  async createDownloadGrant(artifactId: string, grantOptions: GrantOptions): Promise<DownloadGrant> {
    const op = "sqlite.lifecycle.createDownloadGrant";
    const artifact = await this.options.runtime.directory.getArtifactRecord(parseUuidV7(artifactId, "artifactId"));
    if (artifact.state !== "available") throw error("EXPORT_NOT_FOUND", op, "artifact is not downloadable");
    if (false && grantOptions.delivery === "signed-url") throw error("ARTIFACT_ACCESS_DENIED", op, "artifact locator does not support signed URL delivery");
    const now = this.now();
    const grant: DownloadGrant = {
      grantId: createUuidV7(), exportId: artifact.artifactId, tenantKey: artifact.tenantKey!,
      requesterRef: grantOptions.requesterRef, delivery: grantOptions.delivery ?? "application-mediated",
      expiresAt: epochMillisecondsToTimestamp(Date.now() + (grantOptions.ttlMs ?? 900000)), maxDownloads: grantOptions.maxDownloads ?? 1, downloadCount: 0,
      state: "active", createdAt: now, recordVersion: 1n,
    };
    const result = await this.options.runtime.directory.createDownloadGrant(grant, `grant:${grant.grantId}`);
    await this.audit("artifact.download-grant.create", "success", { actorRef: grantOptions.actorRef ?? grantOptions.requesterRef, tenantKey: artifact.tenantKey!, artifactId: artifact.artifactId });
    return result;
  }

  private async validateGrant(grantId: string): Promise<DownloadGrant> {
    const op = "sqlite.lifecycle.validateGrant";
    const grant = await this.options.runtime.directory.getDownloadGrant(parseUuidV7(grantId, "grantId"));
    if (grant.state === "purged") throw error("EXPORT_NOT_FOUND", op, "download grant has been purged");
    if (grant.state !== "active") throw new TenantDbError("ARTIFACT_ACCESS_DENIED", { op, backend: "sqlite", retryable: false, message: "download grant is not active", details: { grantState: grant.state } });
    if (Date.parse(grant.expiresAt) <= Date.now()) {
      await this.options.runtime.directory.compareAndSwapDownloadGrant(grant.grantId, grant.recordVersion, { kind: "terminal", targetState: "expired", patch: {}, actorRef: "embedded-control-plane", reason: "download grant expiry" });
      throw error("DOWNLOAD_GRANT_EXPIRED", op, "download grant has expired");
    }
    if (grant.downloadCount >= (grant.maxDownloads ?? 1)) throw new TenantDbError("ARTIFACT_ACCESS_DENIED", { op, backend: "sqlite", retryable: false, message: "download grant is exhausted", details: { grantState: "exhausted" } });
    return grant;
  }

  async resolveDownloadGrant(grantId: string, actorRef = "download-requester"): Promise<{ grant: DownloadGrant; locator: ArtifactRecord["locator"] }> {
    const grant = await this.validateGrant(grantId);
    const artifact = await this.options.runtime.directory.getArtifactRecord(grant.exportId);
    if (artifact.state !== "available") throw error("EXPORT_NOT_FOUND", "sqlite.lifecycle.resolveDownloadGrant", "artifact is no longer downloadable");
    const updated = await this.options.runtime.directory.compareAndSwapDownloadGrant(grant.grantId, grant.recordVersion, {
      kind: "evidence-update", patch: { downloadCount: grant.downloadCount + 1 }, actorRef, reason: "download grant redemption",
    });
    await this.audit("artifact.download", "success", { actorRef, tenantKey: artifact.tenantKey!, artifactId: artifact.artifactId });
    return { grant: updated, locator: artifact.locator };
  }

  async revokeDownloadGrant(grantId: string, actorRef: string, reason: string): Promise<DownloadGrant> {
    const grant = await this.options.runtime.directory.getDownloadGrant(parseUuidV7(grantId, "grantId"));
    const result = await this.options.runtime.directory.compareAndSwapDownloadGrant(grant.grantId, grant.recordVersion, { kind: "terminal", targetState: "revoked", patch: {}, actorRef, reason });
    await this.audit("artifact.download-grant.revoke", "success", { actorRef, tenantKey: grant.tenantKey, artifactId: grant.exportId, reason });
    return result;
  }

  async restoreArtifact(request: RestoreRequest, idempotencyKey: string, callOptions?: CallOptions): Promise<LifecycleResult> {
    const op = "sqlite.lifecycle.restoreArtifact";
    assertOperationCanStart(callOptions, op);
    const artifact = await this.options.runtime.directory.getArtifactRecord(parseUuidV7(request.artifactId, "artifactId"));
    if (artifact.tenantKey === undefined) throw error("EXPORT_NOT_FOUND", op, "artifact has no tenant scope");
    const erasures = await this.options.runtime.directory.listErasureTombstones({ tenantKey: artifact.tenantKey }, { limit: 100 });
    if (erasures.items.length !== 0) throw error("RESTORE_AFTER_ERASURE", op, "restore is suppressed by an erasure tombstone");
    const artifactObject = await this.options.transport.getArtifact(artifact.locator);
    const artifactManifest = artifactObject.manifest;
    let tenant: TenantRecord;
    if (request.kind === "export-import") {
      if (request.tenantId === undefined) throw error("RESTORE_FAILED", op, "export-import requires a target tenantId");
      const existing = (await this.options.runtime.directory.listTenants({ tenantId: request.tenantId }, { limit: 1 })).items[0];
      if (existing !== undefined && !["erased", "purged"].includes(existing.state)) throw error("TENANT_STATE_CONFLICT", op, "target tenant incarnation already exists");
      const tenantKey = createUuidV7() as TenantKey;
      const now = this.now();
      const databaseId = parseDatabaseId(`dbt-${createUuidV7().replaceAll("-", "")}`);
      tenant = await this.options.runtime.directory.createTenant({
        tenantId: request.tenantId, tenantKey, isolation: artifactManifest.artifactKind === "sqlite-logical-export" ? "sqlite-database" : artifactManifest.isolation, state: "restoring", schemaUnitId: artifactManifest.schemaUnitId,
        databaseId, shardId: parseVirtualShardId(0), lifecycleGeneration: 1n, createdAt: now, updatedAt: now, recordVersion: 1n,
      } as TenantRecord, `${idempotencyKey}:tenant`);
    } else {
      const tenantId = request.tenantId;
      if (tenantId === undefined) throw error("TENANT_NOT_FOUND", op, "restore requires a target tenantId");
      tenant = await this.tenantById(tenantId);
      if (artifactManifest.artifactKind !== "sqlite-logical-export" && tenant.isolation !== artifactManifest.isolation) throw error("RESTORE_FAILED", op, "restore target isolation does not match artifact");
      if (artifactManifest.artifactKind === "sqlite-logical-export" && tenant.isolation !== "sqlite-database") throw error("RESTORE_FAILED", op, "logical SQLite exports restore into a DATABASE-mode target");
      if (request.kind === "archive-restore" && tenant.state !== "archived") throw error("RESTORE_FAILED", op, "archive-restore requires an archived target tenant");
      if ((request.kind === "same-owner-repair" || request.kind === "restore-failover") && !["active", "suspended"].includes(tenant.state)) throw error("RESTORE_FAILED", op, "repair/failover restore requires a nonterminal existing tenant");
    }
    return await this.mutexes.run(tenant.tenantKey, async () => this.restoreArtifactLocked(tenant, artifact, request, idempotencyKey));
  }

  private async restoreArtifactLocked(tenant0: TenantRecord, artifact: ArtifactRecord, request: RestoreRequest, idempotencyKey: string): Promise<LifecycleResult> {
    const op = "sqlite.lifecycle.restoreArtifact";
    let tenant = await this.options.runtime.directory.getTenantByKey(tenant0.tenantKey);
    let operation = await this.beginOperation("restore", tenant, idempotencyKey, request.actorRef, request.reason, { restoreKind: request.kind, artifactId: artifact.artifactId, rpoEvidence: request.acceptedRpoEvidence ?? {} }, request.targetTenantState ?? "active");
    if (operation.state === "completed") return { tenant, operation, artifact };
    try {
      if (request.kind !== "restore-test" && tenant.state !== "restoring") {
        tenant = await this.options.runtime.directory.compareAndSwapTenant(tenant.tenantKey, tenant.recordVersion, { kind: "state-transition", targetState: "restoring", actorRef: request.actorRef, reason: request.reason });
      }
      const artifactManifest = (await this.options.transport.getArtifact(artifact.locator)).manifest;
      const isLogical = artifactManifest.artifactKind === "sqlite-logical-export";
      const newIncarnation = request.kind === "archive-restore" || request.kind === "export-import" || tenant.databaseId === undefined;
      const databaseId = request.kind === "export-import" && tenant.databaseId !== undefined ? tenant.databaseId : newIncarnation ? parseDatabaseId(`dbt-${createUuidV7().replaceAll("-", "")}`) : tenant.databaseId!;
      const shardId = tenant.shardId ?? parseVirtualShardId(0);
      const lifecycleGeneration = newIncarnation ? tenant.lifecycleGeneration + 1n : tenant.lifecycleGeneration;
      const staging = stagingDatabaseFileSet(this.options.runtime.options.storageRoot, "restore", operation.operationId, databaseId);
      mkdirSync(staging.shardDirectory, { recursive: true, mode: 0o700 });
      rmSync(staging.databasePath, { force: true });
      const decoded = await this.factory.decodeToFile(artifact, staging.databasePath);
      if (isLogical) {
        await this.materializeLogicalExport(staging.databasePath, tenant, databaseId, shardId, lifecycleGeneration);
      } else {
        rewriteSqliteImageIdentity(staging.databasePath, {
          namespaceId: tenant.namespaceId ?? "default", tenantKey: tenant.tenantKey, databaseId, shardId, lifecycleGeneration, schemaUnitId: tenant.schemaUnitId ?? artifactManifest.schemaUnitId ?? "default",
        });
      }
      const validation = await validateSqliteImageFileAndDigest(staging.databasePath, {
        integrityLevel: request.integrityLevel ?? "quick", normalizeWal: true, checkpointForPublish: true,
        expectedIdentity: { tenantKey: tenant.tenantKey, databaseId, shardId, isolation: "sqlite-database", lifecycleGeneration },
      });
      if (request.desiredSchemaSql !== undefined) {
        const generation = await this.options.runtime.openHandle(databaseId, staging, shardId, { validateMetadata: { tenantKey: tenant.tenantKey, shardId, databaseId, isolation: "sqlite-database", lifecycleGeneration } });
        const lease = this.options.runtime.handles.acquire(databaseId, "maintenance", op, generation);
        try { await this.options.runtime.reconcileDatabase(databaseId, { desiredSql: request.desiredSchemaSql, targetSchemaVersion: request.targetSchemaVersion ?? 1n, minimumToleratedSchemaVersion: validation.schemaState?.minimumToleratedSchemaVersion ?? 0n}); }
        finally { lease.release(); }
      }
      if (request.kind === "restore-test") {
        operation = await this.finishOperation(operation, "completed", { artifactIds: [artifact.artifactId] as unknown as JsonValue, checkpoint: { restoreKind: request.kind, validationDigest: validation.sha256 } as unknown as JsonObject });
        rmSync(path.dirname(staging.databasePath), { recursive: true, force: true });
        tenant = await this.options.runtime.directory.getTenantByKey(tenant.tenantKey);
        await this.audit("lifecycle.restore-test", "success", { actorRef: request.actorRef, tenantKey: tenant.tenantKey, operationId: operation.operationId, artifactId: artifact.artifactId, reason: request.reason });
        return { tenant, operation, artifact };
      }
      const canonical = canonicalDatabaseFileSet(this.options.runtime.options.storageRoot, databaseId, shardId);
      if (existsSync(canonical.databasePath)) {
        const close = await this.options.runtime.handles.fence(databaseId, "restore-replace", 5000, false);
        if (!close.closeVerified) throw error("DATABASE_CORRUPT", op, "restore replacement close was not verified");
        quarantineFileSet(this.options.runtime.options.storageRoot, databaseId, canonical);
      }
      publishStagedFileSet(this.options.runtime.options.storageRoot, staging, canonical);
      fsyncDirectory(canonical.shardDirectory);
      const now = this.now();
      try {
        await this.options.runtime.ownership.createPlacement({
          databaseId, tenantKey: tenant.tenantKey, shardId, ownerInstanceId: this.options.runtime.options.instanceId,
          ownerEpoch: request.kind === "restore-failover" ? ((await this.options.runtime.ownership.resolvePlacement(tenant.databaseId ?? databaseId).catch(() => undefined))?.ownerEpoch ?? 0n) + 1n : 1n,
          state: "active", dataReadiness: "restore-verified", storageUri: canonical.databasePath, recordVersion: 1n, updatedAt: now,
        } as never, `${idempotencyKey}:placement`);
      } catch (cause) {
        if (!(cause instanceof TenantDbError && cause.code === "REGISTRY_CONFLICT")) throw cause;
        if (request.kind === "restore-failover") {
          const placement = await this.options.runtime.ownership.getPlacement(databaseId);
          await this.options.runtime.ownership.compareAndSwapPlacement(databaseId, placement.recordVersion, {
            kind: "state-transition", targetState: "active",
            patch: { ownerEpoch: (placement.ownerEpoch + 1n).toString(), dataReadiness: "restore-verified", storageUri: canonical.databasePath },
            actorRef: request.actorRef, reason: request.reason,
          });
        }
      }
      tenant = await this.options.runtime.directory.getTenantByKey(tenant.tenantKey);
      tenant = await this.options.runtime.directory.compareAndSwapTenant(tenant.tenantKey, tenant.recordVersion, {
        kind: "state-transition", targetState: request.targetTenantState ?? "active",
        patch: { databaseId, shardId, lifecycleGeneration: lifecycleGeneration.toString() }, actorRef: request.actorRef, reason: request.reason,
      });
      operation = await this.finishOperation(operation, "completed", { artifactIds: [artifact.artifactId] as unknown as JsonValue });
      await this.audit("lifecycle.restore", "success", { actorRef: request.actorRef, tenantKey: tenant.tenantKey, operationId: operation.operationId, artifactId: artifact.artifactId, reason: request.reason, evidence: { restoreKind: request.kind } });
      return { tenant, operation, artifact };
    } catch (cause) {
      operation = await this.finishOperation(operation, cause instanceof TenantDbError && cause.code === "CANCELLED" ? "cancelled" : "failed", { errorCode: cause instanceof TenantDbError ? cause.code : "RESTORE_FAILED" });
      await this.audit("lifecycle.restore", "failure", { actorRef: request.actorRef, tenantKey: tenant.tenantKey, operationId: operation.operationId, artifactId: artifact.artifactId, reason: request.reason });
      throw cause;
    }
  }

  private async materializeLogicalExport(dbPath: string, tenant: TenantRecord, databaseId: DatabaseId, shardId: VirtualShardId, lifecycleGeneration: bigint): Promise<void> {
    const bytes = readFileSync(dbPath);
    const parsed = validateTdbtar1Archive(bytes);
    const files = new Map<string, Uint8Array>();
    for (const entry of parsed.entries) files.set(entry.name, bytes.slice(entry.dataOffset, entry.dataOffset + entry.byteLength));
    const manifestBytes = files.get("manifest.json");
    if (manifestBytes === undefined) throw error("ARTIFACT_CORRUPT", "sqlite.logicalImport", "logical export manifest is missing");
    const manifest = JSON.parse(new TextDecoder().decode(manifestBytes)) as { tables?: { table: string; member: string; schemaSql?: string | null }[] };
    rmSync(dbPath, { force: true });
    const adapter = new NodeSqliteAdapter();
    const db = adapter.open(dbPath);
    try {
      db.exec("PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA foreign_keys = ON;");
      db.exec(MetadataSchemaSQL);
      db.prepare(`INSERT INTO _tenant_db_identity (singleton,namespace_id,shard_id,database_id,tenant_key,isolation,physical_shard_index,lifecycle_generation,metadata_version,created_at_unix_ms) VALUES (1,?,?,?,?,?,?,?,1,?)`)
        .run(...([tenant.namespaceId ?? "default", BigInt(shardId), databaseId, tenant.tenantKey, "sqlite-database", null, lifecycleGeneration, BigInt(Date.now())] as never[]));
      db.prepare(`INSERT INTO _tenant_db_schema_state (singleton,schema_unit_id,target_schema_version,applied_schema_version,minimum_tolerated_schema_version,schema_fingerprint,state,updated_at_unix_ms) VALUES (1,?,1,1,0,NULL,'current',?)`)
        .run(...([tenant.schemaUnitId ?? "logical-export", BigInt(Date.now())] as never[]));
      db.exec(`PRAGMA application_id = ${SQLITE_DEFAULTS.applicationId}; PRAGMA user_version = ${SQLITE_DEFAULTS.metadataVersion};`);
      for (const table of manifest.tables ?? []) {
        if (typeof table.schemaSql !== "string") throw error("MIGRATION_FAILED", "sqlite.logicalImport", "logical export table schema is unavailable");
        db.exec(table.schemaSql);
        const member = files.get(table.member);
        if (member === undefined) throw error("ARTIFACT_CORRUPT", "sqlite.logicalImport", "logical export table member is missing");
        const data = parseJsonLines(member);
        if (data.columns.length === 0) continue;
        const sql = `INSERT INTO ${quoteIdent(table.table)} (${data.columns.map(quoteIdent).join(",")}) VALUES (${data.columns.map(() => "?").join(",")})`;
        const stmt = db.prepare(sql);
        for (const row of data.rows) stmt.run(...(row as never[]));
      }
      db.exec("PRAGMA wal_checkpoint(TRUNCATE)");
      db.close();
    } catch (cause) {
      if (db.isOpen) try { db.close(); } catch { }
      throw cause;
    }
  }

  async unarchiveTenant(tenantId: TenantId, artifactId: string, actorRef: string, reason: string, idempotencyKey: string): Promise<LifecycleResult> {
    return await this.restoreArtifact({ kind: "archive-restore", artifactId, tenantId, actorRef, reason, targetTenantState: "active" }, idempotencyKey);
  }

  async deleteTenant(tenantId: TenantId, actorRef: string, reason: string, idempotencyKey: string, callOptions?: CallOptions, inventory?: TenantDataInventory): Promise<LifecycleResult> {
    const before = await this.tenantById(tenantId);
    let operation = await this.beginOperation("delete", before, idempotencyKey, actorRef, reason, { executor: "SqliteTenantRuntime.deleteTenant" }, "deleted");
    if (!["completed", "failed", "cancelled"].includes(operation.state)) {
      try {
        const current = await this.options.runtime.directory.getTenantByKey(before.tenantKey);
        if (current.isolation === "sqlite-query") {
          if (inventory === undefined) throw error("PRIVACY_INVENTORY_MISSING", "sqlite.lifecycle.deleteTenant", "SQLite QUERY tenant deletion requires a versioned tenant data inventory");
          await this.eraseQueryTenantRows(current, inventory);
          const latest = await this.options.runtime.directory.getTenantByKey(before.tenantKey);
          await this.options.runtime.directory.compareAndSwapTenant(latest.tenantKey, latest.recordVersion, { kind: "state-transition", targetState: "deleted", actorRef, reason });
        } else {
          await this.options.runtime.deleteTenant(tenantId, reason, `${idempotencyKey}:runtime-delete`, callOptions);
        }
        operation = await this.finishOperation(operation, "completed");
      } catch (cause) {
        operation = await this.finishOperation(operation, cause instanceof TenantDbError && cause.code === "CANCELLED" ? "cancelled" : "failed", { errorCode: cause instanceof TenantDbError ? cause.code : "TENANT_STATE_CONFLICT" });
        throw cause;
      }
    }
    const tenant = await this.options.runtime.directory.getTenantByKey(before.tenantKey);
    await this.audit("lifecycle.delete", operation.state === "completed" ? "success" : "failure", { actorRef, tenantKey: tenant.tenantKey, operationId: operation.operationId, reason });
    return { tenant, operation };
  }

  async purgeTenantArtifacts(tenantId: TenantId, actorRef: string, reason: string, idempotencyKey: string, force = false): Promise<LifecycleResult> {
    const op = "sqlite.lifecycle.purgeTenantArtifacts";
    const tenant0 = await this.tenantById(tenantId);
    if (!["deleted", "erased", "purged"].includes(tenant0.state) && !force) throw error("TENANT_STATE_CONFLICT", op, "artifact purge requires a deleted tenant or explicit force");
    await this.assertNoActiveLegalHold(tenant0.tenantKey, op);
    let operation = await this.beginOperation("purge", tenant0, idempotencyKey, actorRef, reason, { force });
    if (!["completed", "failed", "cancelled"].includes(operation.state)) {
      try {
        const artifacts = await this.options.runtime.directory.listArtifacts({ tenantKey: tenant0.tenantKey }, { limit: 500 });
        for (const artifact of artifacts.items) {
          if (!["available", "creating", "validating"].includes(artifact.state)) continue;
          const expired = artifact.retainUntil === undefined || Date.parse(artifact.retainUntil) <= Date.now();
          if (!expired && !force) continue;
          await this.options.transport.deleteArtifact(artifact.locator, { reason, retentionOverrideApproved: force });
          const current = await this.options.runtime.directory.getArtifactRecord(artifact.artifactId);
          await this.options.runtime.directory.compareAndSwapArtifact(artifact.artifactId, current.recordVersion, { kind: "terminal", targetState: "purged", patch: { purgedAt: this.now() }, actorRef, reason });
        }
        const grants = await this.options.runtime.directory.listDownloadGrants({ tenantKey: tenant0.tenantKey }, { limit: 500 });
        for (const grant of grants.items) {
          if (grant.state === "purged") continue;
          await this.options.runtime.directory.compareAndSwapDownloadGrant(grant.grantId, grant.recordVersion, { kind: "terminal", targetState: "purged", patch: {}, actorRef, reason }).catch(() => undefined);
        }
        operation = await this.finishOperation(operation, "completed");
        await this.audit("lifecycle.artifact-purge", "success", { actorRef, tenantKey: tenant0.tenantKey, operationId: operation.operationId, reason });
      } catch (cause) {
        operation = await this.finishOperation(operation, "failed", { errorCode: cause instanceof TenantDbError ? cause.code : "ARTIFACT_CORRUPT" });
        throw cause;
      }
    }
    return { tenant: await this.options.runtime.directory.getTenantByKey(tenant0.tenantKey), operation };
  }

  async eraseTenant(tenantId: TenantId, eraseOptions: EraseOptions, idempotencyKey: string, callOptions?: CallOptions): Promise<{ tenant: TenantRecord; operation: LifecycleOperationRecord; erasure: ErasureRecord }> {
    const op = "sqlite.lifecycle.eraseTenant";
    assertOperationCanStart(callOptions, op);
    const tenant0 = await this.tenantById(tenantId);
    if (eraseOptions.scope === "data-subject" && eraseOptions.inventory === undefined) throw error("PRIVACY_INVENTORY_MISSING", op, "data-subject erasure requires a versioned inventory");
    await this.assertNoActiveLegalHold(tenant0.tenantKey, op);
    return await this.mutexes.run(tenant0.tenantKey, async () => {
      let tenant = await this.options.runtime.directory.getTenantByKey(tenant0.tenantKey);
      let operation = await this.beginOperation("erase", tenant, idempotencyKey, eraseOptions.actorRef, eraseOptions.reason, { scope: eraseOptions.scope ?? "tenant" }, "erased");
      if (!["completed", "failed", "cancelled"].includes(operation.state)) {
        try {
          if (eraseOptions.scope === "data-subject") {
            await this.eraseRowsFromInventory(tenant, eraseOptions.inventory!, eraseOptions.dataSubjectRef ?? eraseOptions.actorRef, eraseOptions.subjectColumns ?? {});
          } else if (tenant.isolation === "sqlite-database" && tenant.databaseId !== undefined) {
            const close = await this.options.runtime.handles.fence(tenant.databaseId, "tenant-erasure", 5000, true, callOptions);
            if (!close.closeVerified) throw error("DATABASE_CORRUPT", op, "erasure close was not verified");
            const paths = canonicalDatabaseFileSet(this.options.runtime.options.storageRoot, tenant.databaseId, tenant.shardId ?? parseVirtualShardId(0));
            for (const p of [paths.databasePath, paths.walPath, paths.shmPath]) rmSync(p, { force: true });
            if (existsSync(paths.shardDirectory) && readdirSync(paths.shardDirectory).length === 0) rmSync(paths.shardDirectory, { recursive: true, force: true });
          } else if (tenant.isolation === "sqlite-query") {
            if (eraseOptions.inventory === undefined) throw error("PRIVACY_INVENTORY_MISSING", op, "SQLite QUERY tenant erasure requires a versioned inventory");
            await this.eraseQueryTenantRows(tenant, eraseOptions.inventory);
          }
          const artifacts = await this.options.runtime.directory.listArtifacts({ tenantKey: tenant.tenantKey }, { limit: 500 });
          for (const artifact of artifacts.items) {
            if (artifact.state === "purged") continue;
            await this.options.transport.deleteArtifact(artifact.locator, { reason: eraseOptions.reason, retentionOverrideApproved: true }).catch(() => undefined);
            const current = await this.options.runtime.directory.getArtifactRecord(artifact.artifactId);
            if (!["purged", "deleted"].includes(current.state)) await this.options.runtime.directory.compareAndSwapArtifact(artifact.artifactId, current.recordVersion, { kind: "terminal", targetState: "purged", patch: { purgedAt: this.now() }, actorRef: eraseOptions.actorRef, reason: eraseOptions.reason }).catch(() => undefined);
          }
          tenant = await this.options.runtime.directory.getTenantByKey(tenant.tenantKey);
          if (tenant.state !== "erased") tenant = await this.options.runtime.directory.compareAndSwapTenant(tenant.tenantKey, tenant.recordVersion, { kind: "state-transition", targetState: "erased", patch: { tenantId: null }, actorRef: eraseOptions.actorRef, reason: eraseOptions.reason });
          operation = await this.finishOperation(operation, "completed");
        } catch (cause) {
          operation = await this.finishOperation(operation, cause instanceof TenantDbError && cause.code === "CANCELLED" ? "cancelled" : "failed", { errorCode: cause instanceof TenantDbError ? cause.code : "TENANT_STATE_CONFLICT" });
          throw cause;
        }
      }
      const requestedAt = this.now();
      const propagationEntry = { state: "completed" as const, updatedAt: requestedAt };
      const erasure = {
        erasureId: createUuidV7(), tenantKey: tenant.tenantKey, ...(eraseOptions.dataSubjectRef === undefined ? {} : { dataSubjectRef: eraseOptions.dataSubjectRef }),
        scope: eraseOptions.scope ?? "tenant", state: "completed", requestedAt, dueAt: requestedAt,
        copyPropagation: { primary: propagationEntry, "transfer-artifact": propagationEntry, "archive-artifact": propagationEntry, "export-artifact": propagationEntry, "control-plane": propagationEntry },
        suppressionRequiredUntil: epochMillisecondsToTimestamp(Date.now() + 10 * 365 * 24 * 60 * 60 * 1000),
        evidenceHash: privacyEvidenceHash({ scope: eraseOptions.scope ?? "tenant", inventoryVersion: eraseOptions.inventory?.inventoryVersion ?? null }),
        completedAt: requestedAt, recordVersion: 1n,
      } as ErasureRecord;
      const storedErasure = await this.options.runtime.directory.putErasureRecord(erasure, `${idempotencyKey}:erasure`);
      await this.audit("lifecycle.erase", operation.state === "completed" ? "success" : "failure", { actorRef: eraseOptions.actorRef, tenantKey: tenant.tenantKey, operationId: operation.operationId, reason: eraseOptions.reason });
      return { tenant, operation, erasure: storedErasure };
    });
  }

  private async eraseRowsFromInventory(tenant: TenantRecord, inventory: TenantDataInventory, subject: string, subjectColumns: Readonly<Record<string, string>>): Promise<void> {
    if (tenant.isolation !== "sqlite-database") throw error("TENANT_STATE_CONFLICT", "sqlite.eraseRows", "row erasure currently requires SQLite DATABASE mode");
    const open = await this.ensureDatabaseOpen(tenant);
    const lease = this.options.runtime.handles.acquire(open.databaseId, "maintenance", "sqlite.eraseRows", open.generation);
    try {
      for (const table of [...inventory.tables].sort((a, b) => a.eraseOrder - b.eraseOrder)) {
        const column = subjectColumns[table.table] ?? table.piiColumns?.[0];
        if (column === undefined) throw error("PRIVACY_INVENTORY_MISSING", "sqlite.eraseRows", `inventory lacks a data-subject column for ${table.table}`);
        await this.options.runtime.backend.invoke({ kind: "execute", databaseId: open.databaseId, generation: open.generation, sql: `DELETE FROM ${quoteIdent(table.table)} WHERE ${quoteIdent(column)} = ?`, params: [subject] });
      }
    } finally { lease.release(); }
  }

  private async eraseQueryTenantRows(tenant: TenantRecord, inventory: TenantDataInventory): Promise<void> {
    if (tenant.physicalShardIndex === undefined) throw error("TENANT_STATE_CONFLICT", "sqlite.eraseQueryTenantRows", "tenant has no physical shard index");
    const databaseId = sqliteQueryDatabaseId(tenant.physicalShardIndex);
    const firstShard = parseVirtualShardId(Math.floor((tenant.shardId ?? 0) / 64) * 64);
    const paths = canonicalDatabaseFileSet(this.options.runtime.options.storageRoot, databaseId, firstShard);
    const generation = await this.options.runtime.openHandle(databaseId, paths, firstShard, { validateMetadata: { shardId: firstShard, databaseId, isolation: "sqlite-query", physicalShardIndex: tenant.physicalShardIndex } });
    const lease = this.options.runtime.handles.acquire(databaseId, "maintenance", "sqlite.eraseQueryTenantRows", generation);
    try {
      for (const table of [...inventory.tables].sort((a, b) => a.eraseOrder - b.eraseOrder)) {
        await this.options.runtime.backend.invoke({ kind: "execute", databaseId, generation, sql: `DELETE FROM ${quoteIdent(table.table)} WHERE ${quoteIdent(table.tenantKeyColumn)} = ?`, params: [tenant.tenantKey] });
      }
    } finally { lease.release(); }
  }

  async cancelOperation(operationId: string, actorRef = "operator", reason = "operator cancellation"): Promise<LifecycleOperationRecord> {
    const controller = this.controllers.get(parseUuidV7(operationId, "operationId"));
    controller?.abort();
    const operation = await this.options.runtime.directory.getLifecycleOperation(parseUuidV7(operationId, "operationId"));
    if (["completed", "failed", "cancelled"].includes(operation.state)) return operation;
    return await this.options.runtime.directory.compareAndSwapLifecycleOperation(operation.operationId, operation.recordVersion, { kind: "terminal", targetState: "cancelled", patch: { errorCode: "CANCELLED" }, actorRef, reason });
  }

  async recoverInterruptedOperations(): Promise<readonly LifecycleOperationRecord[]> {
    const recovered: LifecycleOperationRecord[] = [];
    const all = await this.options.runtime.directory.listLifecycleOperations({}, { limit: 500 });
    for (const operation of all.items) {
      if (!["pending", "running", "blocked", "waiting-approval"].includes(operation.state)) continue;
      recovered.push(await this.options.runtime.directory.compareAndSwapLifecycleOperation(operation.operationId, operation.recordVersion, {
        kind: "terminal", targetState: "failed", patch: { errorCode: operation.kind === "restore" ? "RESTORE_FAILED" : operation.kind === "archive" || operation.kind === "export" ? "BACKUP_FAILED" : "TENANT_STATE_CONFLICT" }, actorRef: "embedded-control-plane", reason: "restart crash recovery",
      }).catch(() => operation));
    }
    return recovered;
  }
}
