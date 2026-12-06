import { createHash, randomBytes } from "node:crypto";
import { closeSync, existsSync, fsyncSync, mkdirSync, openSync, readdirSync, readFileSync, renameSync, rmSync, statSync, writeSync } from "node:fs";
import path from "node:path";
import { assertOperationCanStart, type CallOptions, type PageRequest } from "../core/call-options.js";
import { canonicalJson, type JsonObject, type JsonValue } from "../core/canonical-json.js";
import { TenantDbError, type ErrorCode } from "../core/errors.js";
import { bytesToHex, hexToBytes } from "../core/bytes.js";
import { computeVirtualShard, createUuidV7, parseDatabaseId, parseSchemaUnitId, parseTenantId, parseUuidV7, parseVirtualShardId, sqliteQueryDatabaseId, type DatabaseId, type TenantId, type TenantKey, type VirtualShardId } from "../core/ids.js";
import type { AuditSink, KeyProvider, TransferTransport } from "../core/ports.js";
import { assertAuditEventPrivacy, privacyEvidenceHash } from "../core/privacy.js";
import type { ArtifactRecord, CopyPropagation, CopyPropagationEntry, DownloadGrant, ErasureRecord, LifecycleOperationRecord, TenantArtifactManifest, TenantDataInventory, TenantRecord } from "../core/records.js";
import { buildTdbtar1Stream, validateTdbtar1Archive } from "../core/tdbtar1.js";
import { tdba1ManifestSha256 } from "../core/tdba1.js";
import { epochMillisecondsToTimestamp, type UtcTimestamp } from "../core/timestamps.js";
import { SqliteArtifactFactory, artifactRetainUntil } from "./artifact-factory.js";
import { validateSqliteImageFileAndDigest, rewriteSqliteImageIdentity, type SqliteIntegrityLevel } from "./image-validation.js";
import { canonicalDatabaseFileSet, fsyncDirectory, fsyncFileAndContainingDirectory, publishStagedFileSet, quarantineFileSet, stagingDatabaseFileSet } from "./path-safety.js";
import type { SqliteTenantRuntime } from "./runtime.js";
import type { SqliteBackupWorkerResult, SqliteStreamNextResult, SqliteVacuumIntoWorkerResult } from "./types.js";
import { SQLITE_DEFAULTS } from "./types.js";
import { MetadataSchemaSQL } from "./connection-state.js";
import { NodeSqliteAdapter } from "./adapter.js";
import { readFileByteStream, writeByteStreamToFile } from "./artifact-files.js";
import { isSqliteCrashFault } from "./crash-fault.js";

export type SqliteRestoreKind = "same-owner-repair" | "restore-failover" | "archive-restore" | "export-import" | "restore-test";
export type SqliteBackupMethod = "online-backup" | "vacuum-into";
export type SqliteLogicalExportFormat = "tdbtar1-csv" | "sqlite-image";
export interface SqliteLifecycleOptions { readonly runtime: SqliteTenantRuntime; readonly transport: TransferTransport; readonly keyProvider?: KeyProvider; readonly auditSink?: AuditSink; readonly defaultEncryptionKeyId?: string; readonly now?: () => number }
export interface ArchiveOptions { readonly actorRef: string; readonly reason: string; readonly method?: SqliteBackupMethod; readonly compression?: "none" | "zstd"; readonly encryptionKeyId?: string; readonly retentionClass?: string; readonly primaryDisposition?: "retain-primary" | "quarantine-primary"; readonly integrityLevel?: SqliteIntegrityLevel }
export interface ExportOptions extends ArchiveOptions { readonly scope?: "tenant" | "data-subject"; readonly dataSubjectRef?: string; readonly inventory?: TenantDataInventory; readonly subjectColumns?: Readonly<Record<string, string>>; readonly logicalFormat?: SqliteLogicalExportFormat }
export interface RestoreRequest { readonly kind: SqliteRestoreKind; readonly artifactId: string; readonly tenantId?: TenantId; readonly actorRef: string; readonly reason: string; readonly targetTenantState?: "active" | "suspended" | "archived"; readonly integrityLevel?: SqliteIntegrityLevel; readonly desiredSchemaSql?: string; readonly targetSchemaVersion?: bigint; readonly acceptedRpoEvidence?: JsonObject }
export interface LifecycleResult { readonly tenant: TenantRecord; readonly operation: LifecycleOperationRecord; readonly artifact?: ArtifactRecord }
export interface GrantOptions { readonly requesterRef: string; readonly delivery?: "application-mediated" | "signed-url"; readonly ttlMs?: number; readonly maxDownloads?: number; readonly actorRef?: string }
export interface EraseOptions { readonly actorRef: string; readonly reason: string; readonly scope?: "tenant" | "data-subject"; readonly dataSubjectRef?: string; readonly inventory?: TenantDataInventory; readonly subjectColumns?: Readonly<Record<string, string>>; readonly quarantineEvidence?: boolean }

function nowIso(): UtcTimestamp { return epochMillisecondsToTimestamp(Date.now()) }
function error(code: ErrorCode, op: string, message: string, retryable = false): TenantDbError { return new TenantDbError(code, { op, backend: "sqlite", retryable, message }) }
function conflict(op: string, message = "conflicting lifecycle operation"): TenantDbError { return new TenantDbError("LIFECYCLE_OPERATION_CONFLICT", { op, backend: "sqlite", retryable: false, message }) }
function quoteIdent(value: string): string {
  if (typeof value !== "string" || value.length === 0 || value.includes("\0")) throw new TenantDbError("PRIVACY_INVENTORY_MISSING", { op: "sqlite.identifier", backend: "sqlite", retryable: false, message: "inventory identifier is empty or contains NUL" });
  return `"${value.replaceAll('"', '""')}"`;
}
function sqlString(value: string): string { return `'${value.replaceAll("'", "''")}'` }
function int64String(value: number | bigint): string { return BigInt(value).toString() }
function subjectColumn(inventory: TenantDataInventory, table: string, overrides: Readonly<Record<string, string>>): string {
  const inventoryTable = inventory.tables.find((item) => item.table === table);
  const column = overrides[table] ?? inventoryTable?.piiColumns?.[0];
  if (column === undefined || column.length === 0) throw error("PRIVACY_INVENTORY_MISSING", "sqlite.dataSubject", `inventory lacks a data-subject column for ${table}`);
  return column;
}
function csvText(value: string): string { return `"${value.replaceAll('"', '""')}"` }
function csvReal(value: number): string {
  if (!Number.isFinite(value)) throw error("ARTIFACT_FORMAT_UNSUPPORTED", "sqlite.logicalCsv", "SQL REAL values must be finite");
  if (Object.is(value, -0)) return "-0.0";
  const lexical = value.toString();
  return /[.eE]/.test(lexical) ? lexical : `${lexical}.0`;
}
function csvCell(value: unknown, sqliteType?: unknown): string {
  const storageClass = typeof sqliteType === "string" ? sqliteType.toLowerCase() : undefined;
  if (value === null || value === undefined || storageClass === "null") return "NULL";
  if (storageClass === "integer") {
    if (typeof value === "bigint") return value.toString();
    if (typeof value === "number" && Number.isInteger(value) && Number.isSafeInteger(value)) return String(value);
    if (typeof value === "boolean") return value ? "1" : "0";
  }
  if (storageClass === "real" && (typeof value === "number" || typeof value === "bigint")) return csvReal(Number(value));
  if (storageClass === "text" && typeof value === "string") return csvText(value);
  if (storageClass === "blob" && value instanceof Uint8Array) return `X'${bytesToHex(value)}'`;
  if (typeof value === "string") return csvText(value);
  if (typeof value === "bigint") return value.toString();
  if (typeof value === "number") return csvReal(value);
  if (typeof value === "boolean") return value ? "1" : "0";
  if (value instanceof Uint8Array) return `X'${bytesToHex(value)}'`;
  throw error("ARTIFACT_FORMAT_UNSUPPORTED", "sqlite.logicalCsv", "unsupported SQLite storage class in logical export");
}
interface CsvField { readonly text: string; readonly quoted: boolean }
function parseCsv(bytes: Uint8Array): CsvField[][] {
  const input = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
  const rows: CsvField[][] = []; let row: CsvField[] = []; let index = 0;
  const bad = () => error("ARTIFACT_CORRUPT", "sqlite.logicalCsv", "logical CSV is malformed or noncanonical");
  while (index < input.length) {
    let field = ""; let quoted = false;
    if (input[index] === '"') {
      quoted = true; index += 1;
      for (;;) {
        if (index >= input.length) throw bad();
        if (input[index] === '"') {
          if (input[index + 1] === '"') { field += '"'; index += 2; continue }
          index += 1; break;
        }
        field += input[index]; index += 1;
      }
    } else {
      while (index < input.length && input[index] !== "," && input[index] !== "\r" && input[index] !== "\n") {
        const ch = input[index]!;
        if (ch === '"') throw bad();
        field += ch; index += 1;
      }
    }
    row.push({ text: field, quoted });
    if (input[index] === ",") { index += 1; continue }
    if (input[index] === "\r") { if (input[index + 1] !== "\n") throw bad(); index += 2; rows.push(row); row = []; continue }
    if (input[index] === "\n") { index += 1; rows.push(row); row = []; continue }
    if (index !== input.length) throw bad();
  }
  if (row.length !== 0) throw bad();
  if (rows.length === 0) throw bad();
  const width = rows[0]!.length;
  if (!rows.every((item) => item.length === width)) throw bad();
  return rows;
}
function csvValue(field: CsvField): null | string | number | bigint | Uint8Array {
  if (field.quoted) return field.text;
  if (field.text === "NULL") return null;
  const blob = /^X'([0-9a-f]*)'$/.exec(field.text);
  if (blob !== null) {
    if ((blob[1]!.length % 2) !== 0) throw error("ARTIFACT_CORRUPT", "sqlite.logicalCsv", "blob hexadecimal length is odd");
    return hexToBytes(blob[1]!);
  }
  if (/^-?(?:0|[1-9]\d*)$/.test(field.text)) {
    const value = BigInt(field.text);
    if (value < -(1n << 63n) || value > (1n << 63n) - 1n) throw error("ARTIFACT_CORRUPT", "sqlite.logicalCsv", "integer is outside int64");
    return value;
  }
  if (/^-?(?:\d+\.\d+|\d+(?:\.\d+)?[eE][+-]?\d+)$/.test(field.text)) {
    const value = Number(field.text);
    if (!Number.isFinite(value)) throw error("ARTIFACT_CORRUPT", "sqlite.logicalCsv", "REAL literal is not finite");
    return value;
  }
  throw error("ARTIFACT_CORRUPT", "sqlite.logicalCsv", `unquoted CSV field is not NULL, a number, or a blob literal: ${JSON.stringify(field.text)}`);
}
function encodeCsv(columns: readonly string[], emitRow: (line: string) => void): (row: Record<string, unknown>) => void {
  emitRow(`${columns.map(csvText).join(",")}\r\n`);
  return (row) => emitRow(`${columns.map((_column, index) => csvCell(row[`__tdb_value_${index}`], row[`__tdb_type_${index}`])).join(",")}\r\n`);
}
class TenantMutexes {
  private readonly map = new Map<string, Promise<void>>();
  async run<T>(key: string, callback: () => Promise<T>): Promise<T> {
    const previous = this.map.get(key) ?? Promise.resolve();
    let release!: () => void;
    const gate = new Promise<void>((resolve) => { release = resolve });
    const tracked = previous.catch(() => undefined).then(() => gate).then(() => undefined, () => undefined);
    this.map.set(key, tracked);
    await previous.catch(() => undefined);
    try { return await callback() } finally { release(); if (this.map.get(key) === tracked) this.map.delete(key) }
  }
}
function purposeAllowed(purpose: string, kind: SqliteRestoreKind): boolean {
  if (kind === "archive-restore") return purpose === "archive";
  if (kind === "export-import") return purpose === "export";
  if (kind === "same-owner-repair" || kind === "restore-failover") return ["backup", "archive", "movement-final"].includes(purpose);
  return kind === "restore-test" && purpose !== "movement-prefetch";
}
function entry(state: CopyPropagationEntry["state"], updatedAt: UtcTimestamp, evidenceRef?: string, retentionExceptionExpiresAt?: UtcTimestamp): CopyPropagationEntry {
  return { state, ...(evidenceRef === undefined ? {} : { evidenceRef }), ...(retentionExceptionExpiresAt === undefined ? {} : { retentionExceptionExpiresAt }), updatedAt };
}
function initialPropagation(at: UtcTimestamp): CopyPropagation {
  const result: Record<string, CopyPropagationEntry> = {};
  for (const name of ["primary", "quarantine", "transfer-artifact", "backup-artifact", "archive-artifact", "export-artifact", "download-cache", "replica", "object-version", "control-plane", "control-plane-backup", "log-trace", "delivered-copy"]) result[name] = entry("pending", at);
  return result as CopyPropagation;
}

export class SqliteLifecycleService {
  private readonly factory: SqliteArtifactFactory;
  private readonly mutexes = new TenantMutexes();
  private readonly controllers = new Map<string, AbortController>();
  constructor(readonly options: SqliteLifecycleOptions) {
    this.factory = new SqliteArtifactFactory({ storageRoot: options.runtime.options.storageRoot, transport: options.transport, ...(options.keyProvider === undefined ? {} : { keyProvider: options.keyProvider }) });
  }
  private now(): UtcTimestamp { return this.options.now === undefined ? nowIso() : epochMillisecondsToTimestamp(this.options.now()) }
  private async audit(eventType: string, outcome: "success" | "failure" | "denied", parts: { actorRef: string; tenantKey?: TenantKey; operationId?: string; artifactId?: string; reason?: string; evidence?: JsonValue }): Promise<void> {
    if (this.options.auditSink === undefined) return;
    const event = { eventId: createUuidV7(), eventType, actorRef: parts.actorRef, ...(parts.tenantKey === undefined ? {} : { tenantKey: parts.tenantKey }), ...(parts.operationId === undefined ? {} : { operationId: parts.operationId }), ...(parts.artifactId === undefined ? {} : { artifactId: parts.artifactId }), outcome, ...(parts.reason === undefined ? {} : { reason: parts.reason }), ...(parts.evidence === undefined ? {} : { evidenceHash: privacyEvidenceHash(parts.evidence) }), createdAt: this.now(), privacyClass: "control-plane-confidential" as const };
    assertAuditEventPrivacy(event as never);
    await this.options.auditSink.append(event as never);
  }
  private async pageAll<T>(fetchPage: (request: PageRequest) => Promise<{ items: readonly T[]; nextCursor?: string }>): Promise<T[]> {
    const result: T[] = []; let cursor: string | undefined;
    do {
      const page = await fetchPage({ limit: 500, ...(cursor === undefined ? {} : { cursor }) });
      result.push(...page.items); cursor = page.nextCursor;
    } while (cursor !== undefined);
    return result;
  }
  private listArtifactsAll(filter: JsonObject): Promise<ArtifactRecord[]> { return this.pageAll((page) => this.options.runtime.directory.listArtifacts(filter, page)) }
  private listGrantsAll(filter: JsonObject): Promise<DownloadGrant[]> { return this.pageAll((page) => this.options.runtime.directory.listDownloadGrants(filter, page)) }
  private listErasuresAll(filter: JsonObject): Promise<ErasureRecord[]> { return this.pageAll((page) => this.options.runtime.directory.listErasureTombstones(filter, page)) }
  private async beginOperation(kind: LifecycleOperationRecord["kind"], tenant: TenantRecord, idempotencyKey: string, actorRef: string, reason: string, checkpoint: JsonObject, targetState?: TenantRecord["state"]): Promise<LifecycleOperationRecord> {
    const op = `sqlite.lifecycle.${kind}`;
    const existing = await this.pageAll((page) => this.options.runtime.directory.listLifecycleOperations({ tenantKey: tenant.tenantKey }, page));
    const conflicting = existing.find((item) => ["pending", "running", "blocked", "waiting-approval"].includes(item.state) && item.kind !== kind);
    if (conflicting !== undefined) throw conflict(op, `tenant has a conflicting ${conflicting.kind} operation`);
    const created = this.now();
    const operation = await this.options.runtime.directory.createLifecycleOperation({ operationId: createUuidV7(), idempotencyKey, tenantKey: tenant.tenantKey, kind, state: "running", priorTenantState: tenant.state, ...(targetState === undefined ? {} : { targetTenantState: targetState }), checkpoint, actorRef, reason, createdAt: created, updatedAt: created, recordVersion: 1n } as LifecycleOperationRecord, idempotencyKey);
    if (operation.state === "failed") {
      return await this.options.runtime.directory.compareAndSwapLifecycleOperation(operation.operationId, operation.recordVersion, { kind: "state-transition", targetState: "running", patch: { checkpoint: checkpoint as unknown as JsonValue, errorCode: null, completedAt: null } as JsonObject, actorRef: "embedded-control-plane", reason: "idempotent lifecycle operation retry" });
    }
    return operation;
  }
  private async finishOperation(operation: LifecycleOperationRecord, state: "completed" | "failed" | "cancelled", patch: JsonObject = {}): Promise<LifecycleOperationRecord> {
    const current = await this.options.runtime.directory.getLifecycleOperation(operation.operationId);
    if (["completed", "failed", "cancelled"].includes(current.state)) return current;
    return await this.options.runtime.directory.compareAndSwapLifecycleOperation(operation.operationId, current.recordVersion, { kind: "terminal", targetState: state, patch: { ...patch, completedAt: this.now() }, actorRef: "embedded-control-plane", reason: "lifecycle operation terminal transition" });
  }
  private async updateCheckpoint(operation: LifecycleOperationRecord, checkpoint: JsonObject): Promise<LifecycleOperationRecord> {
    const current = await this.options.runtime.directory.getLifecycleOperation(operation.operationId);
    if (!["pending", "running", "blocked"].includes(current.state)) return current;
    return await this.options.runtime.directory.compareAndSwapLifecycleOperation(operation.operationId, current.recordVersion, { kind: "evidence-update", patch: { checkpoint: checkpoint as unknown as JsonValue }, actorRef: "embedded-control-plane", reason: "lifecycle checkpoint" });
  }
  private async legalHoldActive(legalHoldId: string): Promise<{ active: boolean; expiresAt?: UtcTimestamp }> {
    try {
      const hold = await this.options.runtime.directory.getLegalHold(legalHoldId);
      return { active: hold.state === "active" && Date.parse(hold.expiresAt) > Date.now(), expiresAt: hold.expiresAt };
    } catch { return { active: true } }
  }
  private async assertNoActiveLegalHold(tenantKey: TenantKey, op: string): Promise<void> {
    const holds = await this.pageAll((page) => this.options.runtime.directory.listLegalHolds({ tenantKey }, page));
    if (holds.some((hold) => hold.state === "active" && Date.parse(hold.expiresAt) > Date.now())) throw error("LEGAL_HOLD_ACTIVE", op, "an active legal hold blocks destructive lifecycle propagation");
  }
  private async tenantById(tenantId: TenantId): Promise<TenantRecord> { return await this.options.runtime.directory.getTenantById(parseTenantId(tenantId)) }
  private async namespaceGroupSize(tenant: TenantRecord): Promise<number> {
    const namespace = await this.options.runtime.ownership.getPlacementNamespace(tenant.namespaceId ?? this.options.runtime.options.namespaceId ?? "default");
    return namespace.queryPhysicalShardGroupSize || 16;
  }
  private async queryGeometry(tenant: TenantRecord): Promise<{ databaseId: DatabaseId; firstShard: VirtualShardId }> {
    if (tenant.physicalShardIndex === undefined) throw error("TENANT_STATE_CONFLICT", "sqlite.queryGeometry", "SQLite QUERY tenant has no physical shard index");
    const groupSize = await this.namespaceGroupSize(tenant);
    return { databaseId: sqliteQueryDatabaseId(tenant.physicalShardIndex), firstShard: parseVirtualShardId(tenant.physicalShardIndex * groupSize) };
  }
  private async ensureDatabaseOpen(tenant: TenantRecord): Promise<{ databaseId: DatabaseId; generation: bigint }> {
    if (tenant.isolation !== "sqlite-database" || tenant.databaseId === undefined || tenant.shardId === undefined) throw error("TENANT_STATE_CONFLICT", "sqlite.lifecycle.open", "tenant is not a SQLite DATABASE tenant");
    const placement = await this.options.runtime.ownership.resolvePlacement(tenant.databaseId);
    const paths = canonicalDatabaseFileSet(this.options.runtime.options.storageRoot, tenant.databaseId, tenant.shardId);
    const generation = await this.options.runtime.openHandle(tenant.databaseId, paths, tenant.shardId, { ownerEpoch: placement.ownerEpoch, validateMetadata: { tenantKey: tenant.tenantKey, shardId: tenant.shardId, databaseId: tenant.databaseId, isolation: "sqlite-database", lifecycleGeneration: tenant.lifecycleGeneration } });
    return { databaseId: tenant.databaseId, generation };
  }
  private deleteRowsInImage(imagePath: string, inventory: TenantDataInventory, predicate: "subject" | "not-subject", subject: string, subjectColumns: Readonly<Record<string, string>>): void {
    const adapter = new NodeSqliteAdapter(); const db = adapter.open(imagePath);
    try {
      db.exec("PRAGMA foreign_keys=ON; PRAGMA busy_timeout=5000; BEGIN IMMEDIATE");
      for (const table of [...inventory.tables].sort((a, b) => a.eraseOrder - b.eraseOrder)) {
        const column = subjectColumn(inventory, table.table, subjectColumns);
        const comparison = predicate === "subject" ? "=" : "IS NULL OR " + quoteIdent(column) + " <>";
        db.prepare(`DELETE FROM ${quoteIdent(table.table)} WHERE ${predicate === "subject" ? `${quoteIdent(column)} ${comparison}` : `${quoteIdent(column)} ${comparison}`} ?`).run(...([subject] as never[]));
      }
      db.exec("COMMIT");
    } catch (cause) { try { db.exec("ROLLBACK") } catch { }; throw cause } finally { if (db.isOpen) db.close() }
  }
  private rebuildImageInPlace(imagePath: string): void {
    const rebuildPath = `${imagePath}.vacuum-rebuild`;
    rmSync(rebuildPath, { force: true });
    const adapter = new NodeSqliteAdapter(); const db = adapter.open(imagePath);
    try { db.exec(`VACUUM INTO ${sqlString(rebuildPath)}`); db.close() } catch (cause) { if (db.isOpen) try { db.close() } catch { }; rmSync(rebuildPath, { force: true }); throw cause }
    rmSync(imagePath, { force: true }); rmSync(`${imagePath}-wal`, { force: true }); rmSync(`${imagePath}-shm`, { force: true });
    renameSync(rebuildPath, imagePath); fsyncFileAndContainingDirectory(imagePath);
  }
  private async produceDatabasePayload(tenant: TenantRecord, operationId: string, method: SqliteBackupMethod, integrityLevel: SqliteIntegrityLevel, dataScope?: { inventory: TenantDataInventory; dataSubjectRef: string; subjectColumns: Readonly<Record<string, string>> }): Promise<{ payloadPath: string; backupEvidence: JsonObject; validation: Awaited<ReturnType<typeof validateSqliteImageFileAndDigest>> }> {
    const open = await this.ensureDatabaseOpen(tenant);
    const staging = stagingDatabaseFileSet(this.options.runtime.options.storageRoot, method === "vacuum-into" ? "export" : "backup", operationId, open.databaseId);
    mkdirSync(staging.shardDirectory, { recursive: true, mode: 0o700 }); rmSync(staging.databasePath, { force: true });
    const lease = this.options.runtime.handles.acquire(open.databaseId, "backup", "sqlite.lifecycle.backup", open.generation);
    let backupEvidence: JsonObject;
    try {
      if (method === "online-backup") {
        const result = await this.options.runtime.backend.invoke<SqliteBackupWorkerResult>({ kind: "backup-database", databaseId: open.databaseId, generation: open.generation, destinationPath: staging.databasePath, rate: 100 });
        backupEvidence = { method, totalPages: result.totalPages.toString(), restarted: result.restarted };
      } else {
        const result = await this.options.runtime.backend.invoke<SqliteVacuumIntoWorkerResult>({ kind: "vacuum-into", databaseId: open.databaseId, generation: open.generation, destinationPath: staging.databasePath });
        backupEvidence = { method, byteLength: result.byteLength.toString(), pageCountBefore: result.pageCountBefore.toString(), pageCountAfter: result.pageCountAfter.toString() };
      }
    } finally { lease.release() }
    if (dataScope !== undefined) {
      this.deleteRowsInImage(staging.databasePath, dataScope.inventory, "not-subject", dataScope.dataSubjectRef, dataScope.subjectColumns);
      this.rebuildImageInPlace(staging.databasePath);
      backupEvidence = { ...backupEvidence, dataSubjectScoped: true, vacuumRebuilt: true };
    }
    const validation = await validateSqliteImageFileAndDigest(staging.databasePath, { integrityLevel, normalizeWal: true, checkpointForPublish: true, expectedIdentity: { tenantKey: tenant.tenantKey, databaseId: tenant.databaseId!, shardId: tenant.shardId!, isolation: "sqlite-database", lifecycleGeneration: tenant.lifecycleGeneration } });
    return { payloadPath: staging.databasePath, backupEvidence, validation };
  }
  private async catalogArtifact(tenant: TenantRecord, produced: Awaited<ReturnType<SqliteArtifactFactory["produce"]>>, retentionClass: string, retainUntil?: string): Promise<ArtifactRecord> {
    return await this.options.runtime.directory.putArtifactRecord({ artifactId: produced.artifactId, tenantKey: tenant.tenantKey, databaseId: tenant.databaseId, purpose: produced.manifest.purpose, coverage: produced.manifest.coverage, state: "available", locator: produced.locator, manifestSha256: tdba1ManifestSha256(produced.header), storedByteLength: produced.manifest.storedByteLength, storedSha256: produced.manifest.storedSha256, retentionClass, ...(retainUntil === undefined ? {} : { retainUntil }), createdAt: this.now(), validatedAt: this.now(), recordVersion: 1n } as ArtifactRecord);
  }

  async archiveTenant(tenantId: TenantId, archiveOptions: ArchiveOptions, idempotencyKey: string, callOptions?: CallOptions): Promise<LifecycleResult> {
    const op = "sqlite.lifecycle.archiveTenant"; assertOperationCanStart(callOptions, op);
    const tenant0 = await this.tenantById(tenantId);
    return await this.mutexes.run(tenant0.tenantKey, async () => {
      let tenant = await this.tenantById(tenantId);
      if (!["active", "suspended", "archived"].includes(tenant.state)) throw error("TENANT_STATE_CONFLICT", op, "archive requires active, suspended, or archived tenant state");
      let operation = await this.beginOperation("archive", tenant, idempotencyKey, archiveOptions.actorRef, archiveOptions.reason, { method: archiveOptions.method ?? "online-backup" }, "archived");
      if (operation.state === "completed") { const artifact = operation.artifactIds?.[0] === undefined ? undefined : await this.options.runtime.directory.getArtifactRecord(operation.artifactIds[0]); return { tenant, operation, ...(artifact === undefined ? {} : { artifact }) } }
      const controller = new AbortController(); this.controllers.set(operation.operationId, controller);
      try {
        if (["active", "suspended"].includes(tenant.state)) tenant = await this.options.runtime.directory.compareAndSwapTenant(tenant.tenantKey, tenant.recordVersion, { kind: "state-transition", targetState: "archiving", actorRef: archiveOptions.actorRef, reason: archiveOptions.reason });
        if (controller.signal.aborted || callOptions?.signal?.aborted) throw new TenantDbError("CANCELLED", { op, backend: "sqlite", retryable: false, message: "archive operation was cancelled" });
        const payload = await this.produceDatabasePayload(tenant, operation.operationId, archiveOptions.method ?? "online-backup", archiveOptions.integrityLevel ?? "quick");
        const produced = await this.factory.produce({ purpose: "archive", artifactKind: "sqlite-database-image", isolation: "sqlite-database", tenantKey: tenant.tenantKey, databaseId: tenant.databaseId!, shardId: tenant.shardId, sourceInstanceId: this.options.runtime.options.instanceId, coverage: "archive-point", schemaUnitId: tenant.schemaUnitId, schemaFingerprint: payload.validation.schemaState?.schemaFingerprint, targetSchemaVersion: payload.validation.schemaState?.targetSchemaVersion, appliedSchemaVersion: payload.validation.schemaState?.appliedSchemaVersion, payloadMediaType: "application/vnd.sqlite3", compression: archiveOptions.compression ?? "zstd", ...((archiveOptions.encryptionKeyId ?? this.options.defaultEncryptionKeyId) === undefined ? {} : { encryptionKeyId: (archiveOptions.encryptionKeyId ?? this.options.defaultEncryptionKeyId)! }), payloadPath: payload.payloadPath });
        const artifact = await this.catalogArtifact(tenant, produced, archiveOptions.retentionClass ?? "default", artifactRetainUntil(this.now(), 400n * 24n * 60n * 60n * 1000000000n));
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
        if (isSqliteCrashFault(cause)) throw cause;
        const cancelled = cause instanceof TenantDbError && cause.code === "CANCELLED";
        operation = await this.finishOperation(operation, cancelled ? "cancelled" : "failed", { errorCode: cause instanceof TenantDbError ? cause.code : "BACKUP_FAILED" });
        await this.audit("lifecycle.archive", cancelled ? "denied" : "failure", { actorRef: archiveOptions.actorRef, tenantKey: tenant.tenantKey, operationId: operation.operationId, reason: archiveOptions.reason });
        throw cause;
      } finally { this.controllers.delete(operation.operationId) }
    });
  }

  async exportTenant(tenantId: TenantId, exportOptions: ExportOptions, idempotencyKey: string, callOptions?: CallOptions): Promise<LifecycleResult> {
    const op = "sqlite.lifecycle.exportTenant"; assertOperationCanStart(callOptions, op);
    const tenant0 = await this.tenantById(tenantId);
    return await this.mutexes.run(tenant0.tenantKey, async () => {
      const tenant = await this.tenantById(tenantId);
      if (!["active", "suspended", "archived"].includes(tenant.state)) throw error("TENANT_STATE_CONFLICT", op, "export requires active, suspended, or archived tenant state");
      const scope = exportOptions.scope ?? "tenant";
      if (scope === "data-subject") {
        if (exportOptions.dataSubjectRef === undefined || exportOptions.dataSubjectRef.length === 0 || exportOptions.inventory === undefined) throw error("PRIVACY_INVENTORY_MISSING", op, "data-subject export requires an explicit dataSubjectRef and inventory");
      }
      let operation = await this.beginOperation("export", tenant, idempotencyKey, exportOptions.actorRef, exportOptions.reason, { scope }, undefined);
      if (operation.state === "completed") { const artifact = operation.artifactIds?.[0] === undefined ? undefined : await this.options.runtime.directory.getArtifactRecord(operation.artifactIds[0]); return { tenant, operation, ...(artifact === undefined ? {} : { artifact }) } }
      try {
        let payloadPath: string; let artifactKind: "sqlite-database-image" | "sqlite-logical-export"; let mediaType: string; let tableManifest: never[] | undefined;
        if (tenant.isolation === "sqlite-database") {
          const scoped = scope === "data-subject" ? { inventory: exportOptions.inventory!, dataSubjectRef: exportOptions.dataSubjectRef!, subjectColumns: exportOptions.subjectColumns ?? {} } : undefined;
          const payload = await this.produceDatabasePayload(tenant, operation.operationId, exportOptions.method ?? "online-backup", exportOptions.integrityLevel ?? "quick", scoped);
          payloadPath = payload.payloadPath; artifactKind = "sqlite-database-image"; mediaType = "application/vnd.sqlite3";
        } else if (tenant.isolation === "sqlite-query") {
          if (exportOptions.inventory === undefined) throw error("PRIVACY_INVENTORY_MISSING", op, "SQLite QUERY tenant export requires a versioned tenant data inventory");
          const logical = await this.createQueryLogicalExport(tenant, exportOptions.inventory, operation.operationId, scope === "data-subject" ? { dataSubjectRef: exportOptions.dataSubjectRef!, subjectColumns: exportOptions.subjectColumns ?? {} } : undefined);
          payloadPath = logical.payloadPath; artifactKind = "sqlite-logical-export"; mediaType = "application/vnd.tenant-db.tdbtar1"; tableManifest = logical.tableManifest as never[];
        } else throw error("TENANT_STATE_CONFLICT", op, "tenant is not a SQLite tenant");
        const produced = await this.factory.produce({ purpose: "export", artifactKind, isolation: tenant.isolation, tenantKey: tenant.tenantKey, ...(tenant.databaseId === undefined ? {} : { databaseId: tenant.databaseId }), shardId: tenant.shardId, sourceInstanceId: this.options.runtime.options.instanceId, coverage: "export-snapshot", schemaUnitId: tenant.schemaUnitId, ...(tableManifest === undefined ? {} : { tableManifest }), payloadMediaType: mediaType, compression: exportOptions.compression ?? "zstd", ...((exportOptions.encryptionKeyId ?? this.options.defaultEncryptionKeyId) === undefined ? {} : { encryptionKeyId: (exportOptions.encryptionKeyId ?? this.options.defaultEncryptionKeyId)! }), payloadPath });
        const artifact = await this.catalogArtifact(tenant, produced, exportOptions.retentionClass ?? "default", artifactRetainUntil(this.now(), 24n * 60n * 60n * 1000000000n));
        operation = await this.updateCheckpoint(operation, { artifactId: artifact.artifactId, artifactKind });
        operation = await this.finishOperation(operation, "completed", { artifactIds: [artifact.artifactId] as unknown as JsonValue });
        await this.audit("lifecycle.export", "success", { actorRef: exportOptions.actorRef, tenantKey: tenant.tenantKey, operationId: operation.operationId, artifactId: artifact.artifactId, reason: exportOptions.reason });
        return { tenant, operation, artifact };
      } catch (cause) {
        if (isSqliteCrashFault(cause)) throw cause;
        operation = await this.finishOperation(operation, cause instanceof TenantDbError && cause.code === "CANCELLED" ? "cancelled" : "failed", { errorCode: cause instanceof TenantDbError ? cause.code : "BACKUP_FAILED" });
        await this.audit("lifecycle.export", "failure", { actorRef: exportOptions.actorRef, tenantKey: tenant.tenantKey, operationId: operation.operationId, reason: exportOptions.reason });
        throw cause;
      }
    });
  }

  private async createQueryLogicalExport(tenant: TenantRecord, inventory: TenantDataInventory, operationId: string, dataScope?: { dataSubjectRef: string; subjectColumns: Readonly<Record<string, string>> }): Promise<{ payloadPath: string; tableManifest: unknown[] }> {
    const geometry = await this.queryGeometry(tenant); const { databaseId, firstShard } = geometry;
    const paths = canonicalDatabaseFileSet(this.options.runtime.options.storageRoot, databaseId, firstShard);
    const generation = await this.options.runtime.openHandle(databaseId, paths, firstShard, { validateMetadata: { shardId: firstShard, databaseId, isolation: "sqlite-query", physicalShardIndex: tenant.physicalShardIndex } });
    const staging = stagingDatabaseFileSet(this.options.runtime.options.storageRoot, "export", operationId, databaseId);
    mkdirSync(staging.shardDirectory, { recursive: true, mode: 0o700 });
    const mutex = this.options.runtime.mutexFor(databaseId); const releaseMutex = await mutex.acquire();
    const lease = this.options.runtime.handles.acquire(databaseId, "backup", "sqlite.queryExport", generation);
    const memberPaths: string[] = [];
    try {
      await this.options.runtime.backend.invoke({ kind: "transaction-control", databaseId, generation, action: "begin", mode: "deferred", readOnly: true });
      let committed = false;
      const tableManifest: unknown[] = []; const manifestTables: unknown[] = [];
      try {
        const tables = inventory.tables.filter((table) => table.includeInTenantExport && table.ownership === "tenant").sort((a, b) => a.exportOrder - b.exportOrder);
        for (const [index, table] of tables.entries()) {
          const ordinal = index + 1, member = `tables/${String(ordinal).padStart(6, "0")}.csv`;
          const schemaRows = await this.options.runtime.backend.invoke<readonly Record<string, unknown>[]>({ kind: "query", databaseId, generation, sql: "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", params: [table.table] });
          const schemaSql = schemaRows[0]?.sql;
          if (typeof schemaSql !== "string" || schemaSql.length === 0) throw error("PRIVACY_INVENTORY_MISSING", "sqlite.queryExport", `inventory table ${table.table} does not exist`);
          const columnRows = await this.options.runtime.backend.invoke<readonly Record<string, unknown>[]>({ kind: "query", databaseId, generation, sql: "SELECT name FROM pragma_table_info(?) ORDER BY cid", params: [table.table] });
          const columns = columnRows.map((row) => String(row.name));
          if (columns.length === 0) throw error("PRIVACY_INVENTORY_MISSING", "sqlite.queryExport", `inventory table ${table.table} has no exportable columns`);
          const selectList = columns.map((column, index) => `${quoteIdent(column)} AS ${quoteIdent(`__tdb_value_${index}`)}, typeof(${quoteIdent(column)}) AS ${quoteIdent(`__tdb_type_${index}`)}`).join(",");
          let sql = `SELECT ${selectList} FROM ${quoteIdent(table.table)} WHERE ${quoteIdent(table.tenantKeyColumn)} = ?`;
          const params: unknown[] = [tenant.tenantKey];
          if (dataScope !== undefined) { sql += ` AND ${quoteIdent(subjectColumn(inventory, table.table, dataScope.subjectColumns))} = ?`; params.push(dataScope.dataSubjectRef) }
          sql += schemaSql.toUpperCase().includes("WITHOUT ROWID") ? ` ORDER BY ${columns.map(quoteIdent).join(",")}` : " ORDER BY rowid";
          const memberPath = path.join(staging.shardDirectory, `.member-${String(ordinal).padStart(6, "0")}.csv`);
          memberPaths.push(memberPath);
          const fd = openSync(memberPath, "wx", 0o600); const hash = createHash("sha256");
          const emit = (line: string): void => { const bytes = new TextEncoder().encode(line); hash.update(bytes); writeSync(fd, bytes) };
          let rowCount = 0n;
          try {
            const emitRow = encodeCsv(columns, emit);
            const cursorId = createUuidV7();
            await this.options.runtime.backend.invoke({ kind: "stream-open", databaseId, generation, cursorId, sql, params: params as never });
            for (;;) {
              const batch = await this.options.runtime.backend.invoke<SqliteStreamNextResult>({ kind: "stream-next", databaseId, generation, cursorId, batchSize: 512 });
              for (const row of batch.rows) { emitRow(row); rowCount += 1n }
              if (batch.done) break;
            }
            fsyncSync(fd);
          } finally { closeSync(fd) }
          const byteLength = BigInt(statSync(memberPath).size); const sha256 = hash.digest("hex");
          if (rowCount > BigInt(Number.MAX_SAFE_INTEGER)) throw error("ARTIFACT_FORMAT_UNSUPPORTED", "sqlite.queryExport", `logical table ${table.table} row count exceeds the portable JSON integer range`);
          tableManifest.push({ table: table.table, tenantKeyColumn: table.tenantKeyColumn, exportOrder: table.exportOrder, eraseOrder: table.eraseOrder, rowCount: rowCount.toString(), byteLength: byteLength.toString(), checksumSha256: sha256, foreignKeys: table.foreignKeys, includeInArtifact: true });
          manifestTables.push({ table: table.table, tenantKeyColumn: table.tenantKeyColumn, member, rowCount: Number(rowCount), sha256, schemaSql });
        }
        await this.options.runtime.backend.invoke({ kind: "transaction-control", databaseId, generation, action: "commit" }); committed = true;
      } finally { if (!committed) await this.options.runtime.backend.invoke({ kind: "transaction-control", databaseId, generation, action: "rollback" }).catch(() => undefined) }
      const manifestBytes = new TextEncoder().encode(canonicalJson({ format: "tdbtar1", inventoryVersion: inventory.inventoryVersion, tables: manifestTables } as unknown as JsonObject));
      const payloadPath = path.join(staging.shardDirectory, "logical-export.tdbtar1"); rmSync(payloadPath, { force: true });
      const members = [{ name: "manifest.json", byteLength: manifestBytes.length, stream: (async function* () { yield manifestBytes })() }, ...memberPaths.map((memberPath, index) => ({ name: `tables/${String(index + 1).padStart(6, "0")}.csv`, byteLength: statSync(memberPath).size, stream: readFileByteStream(memberPath) }))];
      await writeByteStreamToFile(buildTdbtar1Stream(members), payloadPath);
      validateTdbtar1Archive(readFileSync(payloadPath));
      for (const memberPath of memberPaths) rmSync(memberPath, { force: true });
      return { payloadPath, tableManifest };
    } finally {
      for (const memberPath of memberPaths) rmSync(memberPath, { force: true });
      lease.release(); releaseMutex();
    }
  }

  async createDownloadGrant(artifactId: string, grantOptions: GrantOptions): Promise<DownloadGrant> {
    const op = "sqlite.lifecycle.createDownloadGrant";
    const artifact = await this.options.runtime.directory.getArtifactRecord(parseUuidV7(artifactId, "artifactId"));
    if (artifact.state !== "available") throw error("EXPORT_NOT_FOUND", op, "artifact is not downloadable");
    if (grantOptions.delivery === "signed-url") throw error("ARTIFACT_ACCESS_DENIED", op, "artifact locator does not support signed URL delivery");
    const now = this.now();
    const grant: DownloadGrant = { grantId: createUuidV7(), exportId: artifact.artifactId, tenantKey: artifact.tenantKey!, requesterRef: grantOptions.requesterRef, delivery: grantOptions.delivery ?? "application-mediated", expiresAt: epochMillisecondsToTimestamp(Date.now() + (grantOptions.ttlMs ?? 900000)), maxDownloads: grantOptions.maxDownloads ?? 1, downloadCount: 0, state: "active", createdAt: now, recordVersion: 1n };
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
  async resolveDownloadGrant(grantId: string, actorRef = "download-requester"): Promise<{ grant: DownloadGrant; locator: ArtifactRecord["locator"]; manifest: TenantArtifactManifest; stream: AsyncIterable<Uint8Array> }> {
    const op = "sqlite.lifecycle.resolveDownloadGrant";
    const grant = await this.validateGrant(grantId);
    const artifact = await this.options.runtime.directory.getArtifactRecord(grant.exportId);
    if (artifact.state !== "available") throw error("EXPORT_NOT_FOUND", op, "artifact is no longer downloadable");
    const object = await this.options.transport.getArtifact(artifact.locator);
    const verification = await this.options.transport.verifyArtifact(artifact.locator, object.manifest);
    if (!verification.valid) throw error("ARTIFACT_CORRUPT", op, "artifact authentication failed before download");
    const service = this;
    const stream = (async function* (): AsyncIterable<Uint8Array> {
      for await (const chunk of object.stream) yield chunk;
      const current = await service.options.runtime.directory.getDownloadGrant(grant.grantId);
      if (current.downloadCount >= (current.maxDownloads ?? 1)) throw new TenantDbError("ARTIFACT_ACCESS_DENIED", { op, backend: "sqlite", retryable: false, message: "download grant is exhausted", details: { grantState: "exhausted" } });
      await service.options.runtime.directory.compareAndSwapDownloadGrant(grant.grantId, current.recordVersion, { kind: "evidence-update", patch: { downloadCount: current.downloadCount + 1, lastDownloadedAt: service.now() }, actorRef, reason: "successful download stream completion" });
      await service.audit("artifact.download", "success", { actorRef, tenantKey: artifact.tenantKey!, artifactId: artifact.artifactId });
    })();
    return { grant, locator: artifact.locator, manifest: object.manifest, stream };
  }
  async revokeDownloadGrant(grantId: string, actorRef: string, reason: string): Promise<DownloadGrant> {
    const grant = await this.options.runtime.directory.getDownloadGrant(parseUuidV7(grantId, "grantId"));
    const result = await this.options.runtime.directory.compareAndSwapDownloadGrant(grant.grantId, grant.recordVersion, { kind: "terminal", targetState: "revoked", patch: {}, actorRef, reason });
    await this.audit("artifact.download-grant.revoke", "success", { actorRef, tenantKey: grant.tenantKey, artifactId: grant.exportId, reason });
    return result;
  }

  private async assertRestoreNotSuppressed(artifact: ArtifactRecord, op: string): Promise<void> {
    if (artifact.tenantKey === undefined) return;
    const nowMs = Date.now();
    for (const tombstone of await this.listErasuresAll({ tenantKey: artifact.tenantKey })) {
      if (tombstone.state === "cancelled" || Date.parse(tombstone.suppressionRequiredUntil) <= nowMs) continue;
      if (tombstone.scope === "tenant" || Date.parse(artifact.createdAt) <= Date.parse(tombstone.requestedAt)) throw error("RESTORE_AFTER_ERASURE", op, "restore is suppressed by an erasure tombstone");
    }
  }
  private assertSchemaWindow(schema: { targetSchemaVersion: bigint; appliedSchemaVersion?: bigint; minimumToleratedSchemaVersion: bigint } | undefined, hasDesiredSchema: boolean): void {
    const op = "sqlite.lifecycle.restoreArtifact";
    if (schema === undefined) throw error("RESTORE_FAILED", op, "staged image has no schema compatibility metadata");
    if (schema.targetSchemaVersion < 0n || schema.minimumToleratedSchemaVersion < 0n || schema.minimumToleratedSchemaVersion > schema.targetSchemaVersion) throw error("RESTORE_FAILED", op, "staged image has an invalid schema compatibility window");
    if (!hasDesiredSchema && (schema.appliedSchemaVersion === undefined || schema.appliedSchemaVersion < schema.minimumToleratedSchemaVersion || schema.appliedSchemaVersion > schema.targetSchemaVersion)) throw error("RESTORE_FAILED", op, "staged image schema is outside its declared compatibility window");
  }
  private async reconcileStagedImage(stagingPaths: ReturnType<typeof stagingDatabaseFileSet>, shardId: VirtualShardId, identity: { tenantKey?: TenantKey; databaseId: DatabaseId; lifecycleGeneration: bigint; schemaUnitId: string }, request: RestoreRequest): Promise<void> {
    if (request.desiredSchemaSql === undefined) return;
    const maintenanceId = parseDatabaseId(`dbt-${randomBytes(16).toString("hex")}`);
    const generation = await this.options.runtime.openHandle(maintenanceId, stagingPaths, shardId, { validateMetadata: { ...(identity.tenantKey === undefined ? {} : { tenantKey: identity.tenantKey }), shardId, databaseId: identity.databaseId, isolation: "sqlite-database", lifecycleGeneration: identity.lifecycleGeneration } });
    const lease = this.options.runtime.handles.acquire(maintenanceId, "maintenance", "sqlite.lifecycle.restoreReconcile", generation);
    try {
      await this.options.runtime.backend.invoke({ kind: "reconcile", databaseId: maintenanceId, generation, desiredSql: request.desiredSchemaSql, targetSchemaVersion: request.targetSchemaVersion ?? 1n, minimumToleratedSchemaVersion: request.targetSchemaVersion ?? 1n, schemaUnitId: identity.schemaUnitId, ignoredObjectPrefixes: ["_tenant_db_"], ignoredObjectNames: [], lockTimeoutMs: 5000, verifyOnly: false, updateSchemaState: true });
    } finally {
      lease.release();
      const close = await this.options.runtime.handles.evict(maintenanceId, "restore-staging-maintenance-complete", 5000).catch(() => undefined);
      if (close !== undefined && !close.closeVerified) throw error("DATABASE_CORRUPT", "sqlite.lifecycle.restoreReconcile", "staging maintenance close was not verified");
    }
  }

  async restoreArtifact(request: RestoreRequest, idempotencyKey: string, callOptions?: CallOptions): Promise<LifecycleResult> {
    const op = "sqlite.lifecycle.restoreArtifact"; assertOperationCanStart(callOptions, op);
    const artifact = await this.options.runtime.directory.getArtifactRecord(parseUuidV7(request.artifactId, "artifactId"));
    await this.assertRestoreNotSuppressed(artifact, op);
    if (!["available", "published"].includes(artifact.state)) throw error("ARTIFACT_ACCESS_DENIED", op, "restore source artifact is not available");
    const artifactObject = await this.options.transport.getArtifact(artifact.locator); const manifest = artifactObject.manifest;
    if (!purposeAllowed(manifest.purpose, request.kind)) throw error("RESTORE_FAILED", op, "artifact purpose is not valid for requested restore kind");
    if (!["sqlite-database-image", "sqlite-logical-export"].includes(manifest.artifactKind)) throw error("ARTIFACT_FORMAT_UNSUPPORTED", op, "restore artifact kind is not SQLite-restorable");
    let tenant: TenantRecord;
    if (request.kind === "export-import") {
      if (manifest.purpose !== "export" || request.tenantId === undefined) throw error("RESTORE_FAILED", op, "export-import requires an export artifact and target tenantId");
      const existing = (await this.options.runtime.directory.listTenants({ tenantId: request.tenantId }, { limit: 1 })).items[0];
      if (existing !== undefined && existing.state === "restoring") tenant = existing;
      else {
        if (existing !== undefined && !["erased", "purged"].includes(existing.state)) throw error("TENANT_STATE_CONFLICT", op, "target tenant incarnation already exists");
        const namespace = await this.options.runtime.ownership.getPlacementNamespace(this.options.runtime.options.namespaceId ?? "default");
        const shardId = computeVirtualShard(request.tenantId, namespace.virtualShardCount);
        const databaseId = parseDatabaseId(`dbt-${randomBytes(16).toString("hex")}`); const now = this.now(); const tenantKey = createUuidV7() as TenantKey;
        tenant = await this.options.runtime.directory.createTenant({ tenantId: request.tenantId, tenantKey, isolation: "sqlite-database", state: "restoring", namespaceId: namespace.namespaceId, databaseId, shardId, schemaUnitId: parseSchemaUnitId(`sqlite-db/${databaseId}`), lifecycleGeneration: 1n, createdAt: now, updatedAt: now, recordVersion: 1n } as TenantRecord, `${idempotencyKey}:tenant`);
      }
    } else {
      if (request.tenantId === undefined) throw error("TENANT_NOT_FOUND", op, "restore requires a target tenantId");
      tenant = await this.tenantById(request.tenantId);
      if (manifest.artifactKind !== "sqlite-logical-export" && tenant.isolation !== manifest.isolation) throw error("RESTORE_FAILED", op, "restore target isolation does not match artifact");
      if (manifest.artifactKind === "sqlite-logical-export" && tenant.isolation !== "sqlite-database") throw error("RESTORE_FAILED", op, "logical SQLite exports restore into a DATABASE-mode target");
      if (request.kind === "archive-restore" && (tenant.state !== "archived" || manifest.tenantKey !== tenant.tenantKey)) throw error("RESTORE_FAILED", op, "archive-restore requires archive lineage matching the archived target tenant");
      if ((request.kind === "same-owner-repair" || request.kind === "restore-failover") && (!["active", "suspended", "restoring"].includes(tenant.state) || manifest.tenantKey !== tenant.tenantKey || manifest.databaseId !== tenant.databaseId)) throw error("RESTORE_FAILED", op, "identity-preserving restore evidence does not match the target incarnation");
    }
    return await this.mutexes.run(tenant.tenantKey, async () => this.restoreArtifactLocked(tenant, artifact, manifest, request, idempotencyKey));
  }

  private async restoreArtifactLocked(tenant0: TenantRecord, artifact: ArtifactRecord, manifest: TenantArtifactManifest, request: RestoreRequest, idempotencyKey: string): Promise<LifecycleResult> {
    const op = "sqlite.lifecycle.restoreArtifact";
    const archiveNewIncarnation = request.kind === "archive-restore";
    const restoreTest = request.kind === "restore-test";
    const targetDatabaseId = restoreTest || archiveNewIncarnation ? parseDatabaseId(`dbt-${randomBytes(16).toString("hex")}`) : tenant0.databaseId!;
    const targetTenantKey = restoreTest ? (createUuidV7() as TenantKey) : tenant0.tenantKey;
    const shardId = restoreTest ? parseVirtualShardId(randomBytes(2).readUInt16BE(0) % 1024) : tenant0.shardId!;
    const lifecycleGeneration = archiveNewIncarnation ? tenant0.lifecycleGeneration + 1n : tenant0.lifecycleGeneration;
    if (!restoreTest && !archiveNewIncarnation && tenant0.state !== "restoring" && !["active", "suspended"].includes(tenant0.state)) throw error("TENANT_STATE_CONFLICT", op, "restore target state is not restorable");
    if (archiveNewIncarnation && !["archived", "restoring"].includes(tenant0.state)) throw error("TENANT_STATE_CONFLICT", op, "archive-restore target is not archived");
    let operation = await this.beginOperation("restore", tenant0, idempotencyKey, request.actorRef, request.reason, { restoreKind: request.kind, artifactId: artifact.artifactId }, request.targetTenantState ?? "active");
    if (operation.state === "completed") {
      const tenant = await this.options.runtime.directory.getTenantByKey(tenant0.tenantKey);
      return { tenant, operation, artifact };
    }
    let tenant = tenant0;
    const staging = stagingDatabaseFileSet(this.options.runtime.options.storageRoot, "restore", operation.operationId, targetDatabaseId);
    const logicalBundlePath = `${staging.databasePath}.logical.tdbtar1`;
    try {
      if (!restoreTest && tenant.state !== "restoring") tenant = await this.options.runtime.directory.compareAndSwapTenant(tenant.tenantKey, tenant.recordVersion, { kind: "state-transition", targetState: "restoring", actorRef: request.actorRef, reason: request.reason });
      mkdirSync(staging.shardDirectory, { recursive: true, mode: 0o700 });
      rmSync(staging.databasePath, { force: true }); rmSync(logicalBundlePath, { force: true });
      const identity = { tenantKey: targetTenantKey, databaseId: targetDatabaseId, shardId, lifecycleGeneration, schemaUnitId: parseSchemaUnitId(`sqlite-db/${targetDatabaseId}`) };
      if (request.kind === "same-owner-repair" || request.kind === "restore-failover") {
        const placement = await this.options.runtime.ownership.resolvePlacement(targetDatabaseId);
        if (request.kind === "same-owner-repair" && placement.ownerInstanceId !== this.options.runtime.options.instanceId) throw error("OWNER_MOVED", op, "same-owner repair requires current local ownership");
        const ownerEpoch = request.kind === "restore-failover" ? placement.ownerEpoch + 1n : placement.ownerEpoch;
        await this.options.runtime.ownership.compareAndSwapPlacement(targetDatabaseId, placement.recordVersion, { kind: "state-transition", targetState: "restoring", patch: { ownerEpoch: ownerEpoch.toString(), dataReadiness: "unknown" }, actorRef: request.actorRef, reason: request.reason });
        const fenced = await this.options.runtime.handles.fence(targetDatabaseId, "restore-fence-production", 5000, true);
        if (!fenced.closeVerified) throw error("DATABASE_CORRUPT", op, "production close could not be verified before restore staging");
        operation = await this.updateCheckpoint(operation, { restoreKind: request.kind, artifactId: artifact.artifactId, ownershipCommitted: true, ownerEpoch: ownerEpoch.toString(), databaseId: targetDatabaseId, shardId, lifecycleGeneration: lifecycleGeneration.toString() });
      }
      if (manifest.artifactKind === "sqlite-logical-export") {
        await this.factory.decodeToFile(artifact, logicalBundlePath);
        this.materializeLogicalExport(logicalBundlePath, staging.databasePath, identity, manifest);
      } else {
        await this.factory.decodeToFile(artifact, staging.databasePath);
        rewriteSqliteImageIdentity(staging.databasePath, { namespaceId: tenant.namespaceId ?? "default", tenantKey: targetTenantKey, databaseId: targetDatabaseId, shardId, lifecycleGeneration, schemaUnitId: identity.schemaUnitId });
      }
      let validation = await validateSqliteImageFileAndDigest(staging.databasePath, { integrityLevel: request.integrityLevel ?? "full", normalizeWal: true, checkpointForPublish: true, expectedIdentity: { tenantKey: targetTenantKey, databaseId: targetDatabaseId, shardId, isolation: "sqlite-database", lifecycleGeneration } });
      this.assertSchemaWindow(validation.schemaState, request.desiredSchemaSql !== undefined);
      await this.reconcileStagedImage(staging, shardId, { tenantKey: targetTenantKey, databaseId: targetDatabaseId, lifecycleGeneration, schemaUnitId: identity.schemaUnitId }, request);
      if (request.desiredSchemaSql !== undefined) {
        validation = await validateSqliteImageFileAndDigest(staging.databasePath, { integrityLevel: request.integrityLevel ?? "full", normalizeWal: true, checkpointForPublish: true, expectedIdentity: { tenantKey: targetTenantKey, databaseId: targetDatabaseId, shardId, isolation: "sqlite-database", lifecycleGeneration } });
        this.assertSchemaWindow(validation.schemaState, false);
      }
      await this.assertRestoreNotSuppressed(artifact, op);
      operation = await this.updateCheckpoint(operation, { restoreKind: request.kind, artifactId: artifact.artifactId, stagingValidated: true, databaseId: targetDatabaseId, shardId, lifecycleGeneration: lifecycleGeneration.toString(), validationDigest: validation.sha256 });
      if (restoreTest) {
        rmSync(staging.databasePath, { force: true }); rmSync(logicalBundlePath, { force: true }); rmSync(staging.shardDirectory, { recursive: true, force: true });
        operation = await this.finishOperation(operation, "completed", { checkpoint: { ...(operation.checkpoint ?? {}), isolatedRestoreTest: true, validationDigest: validation.sha256 } });
        const unchanged = await this.options.runtime.directory.getTenantByKey(tenant0.tenantKey);
        await this.audit("lifecycle.restore-test", "success", { actorRef: request.actorRef, tenantKey: tenant0.tenantKey, operationId: operation.operationId, artifactId: artifact.artifactId, reason: request.reason });
        return { tenant: unchanged, operation, artifact };
      }
      const canonical = canonicalDatabaseFileSet(this.options.runtime.options.storageRoot, targetDatabaseId, shardId);
      if ((request.kind === "same-owner-repair" || request.kind === "restore-failover") && existsSync(canonical.databasePath)) {
        quarantineFileSet(this.options.runtime.options.storageRoot, targetDatabaseId, canonical);
      }
      publishStagedFileSet(this.options.runtime.options.storageRoot, staging, canonical);
      rmSync(logicalBundlePath, { force: true });
      operation = await this.updateCheckpoint(operation, { restoreKind: request.kind, artifactId: artifact.artifactId, publicationCommitted: true, databaseId: targetDatabaseId, shardId, lifecycleGeneration: lifecycleGeneration.toString(), validationDigest: validation.sha256 });
      if (request.kind === "same-owner-repair" || request.kind === "restore-failover") {
        const placement = await this.options.runtime.ownership.resolvePlacement(targetDatabaseId);
        await this.options.runtime.ownership.compareAndSwapPlacement(targetDatabaseId, placement.recordVersion, { kind: "state-transition", targetState: "active", patch: { dataReadiness: "restore-verified", storageUri: `file://${canonical.databasePath}` }, actorRef: request.actorRef, reason: request.reason });
      } else {
        try {
          await this.options.runtime.ownership.createPlacement({ databaseId: targetDatabaseId, tenantKey: targetTenantKey, shardId, ownerInstanceId: this.options.runtime.options.instanceId, ownerEpoch: 1n, state: "active", dataReadiness: "restore-verified", storageUri: `file://${canonical.databasePath}`, schemaFingerprint: validation.schemaState?.schemaFingerprint, updatedAt: this.now(), recordVersion: 1n } as never, `${idempotencyKey}:placement`);
        } catch (cause) {
          const existing = await this.options.runtime.ownership.getPlacement(targetDatabaseId).catch(() => undefined);
          if (existing === undefined || existing.tenantKey !== targetTenantKey || existing.ownerInstanceId !== this.options.runtime.options.instanceId) throw cause;
        }
      }
      await this.assertRestoreNotSuppressed(artifact, op);
      tenant = await this.options.runtime.directory.getTenantByKey(tenant0.tenantKey);
      tenant = await this.options.runtime.directory.compareAndSwapTenant(tenant.tenantKey, tenant.recordVersion, { kind: "state-transition", targetState: request.targetTenantState ?? "active", patch: { databaseId: targetDatabaseId, shardId, lifecycleGeneration: lifecycleGeneration.toString() }, actorRef: request.actorRef, reason: request.reason });
      operation = await this.finishOperation(operation, "completed", { artifactIds: [artifact.artifactId] as unknown as JsonValue });
      await this.audit("lifecycle.restore", "success", { actorRef: request.actorRef, tenantKey: tenant.tenantKey, operationId: operation.operationId, artifactId: artifact.artifactId, reason: request.reason, evidence: { restoreKind: request.kind } });
      return { tenant, operation, artifact };
    } catch (cause) {
      if (isSqliteCrashFault(cause)) throw cause;
      rmSync(staging.databasePath, { force: true }); rmSync(`${staging.databasePath}-wal`, { force: true }); rmSync(`${staging.databasePath}-shm`, { force: true }); rmSync(logicalBundlePath, { force: true });
      operation = await this.finishOperation(operation, cause instanceof TenantDbError && cause.code === "CANCELLED" ? "cancelled" : "failed", { errorCode: cause instanceof TenantDbError ? cause.code : "RESTORE_FAILED" });
      await this.audit("lifecycle.restore", "failure", { actorRef: request.actorRef, tenantKey: tenant0.tenantKey, operationId: operation.operationId, artifactId: artifact.artifactId, reason: request.reason });
      throw cause;
    }
  }

  private materializeLogicalExport(bundlePath: string, outputPath: string, identity: { tenantKey: TenantKey; databaseId: DatabaseId; shardId: VirtualShardId; lifecycleGeneration: bigint; schemaUnitId: string }, manifest: TenantArtifactManifest): void {
    const op = "sqlite.logicalImport";
    const archive = readFileSync(bundlePath);
    const parsed = validateTdbtar1Archive(archive);
    if (parsed.entries.length < 1 || parsed.entries[0]!.name !== "manifest.json") throw error("ARTIFACT_FORMAT_UNSUPPORTED", op, "logical export must begin with manifest.json");
    const entryBytes = (entry: { dataOffset: number; byteLength: number }): Uint8Array => archive.subarray(entry.dataOffset, entry.dataOffset + entry.byteLength);
    let logicalManifest: { format?: unknown; tables?: unknown };
    try { logicalManifest = JSON.parse(new TextDecoder().decode(entryBytes(parsed.entries[0]!))) as typeof logicalManifest } catch { throw error("ARTIFACT_CORRUPT", op, "logical export manifest is not valid JSON") }
    if (logicalManifest.format !== "tdbtar1" || !Array.isArray(logicalManifest.tables)) throw error("ARTIFACT_FORMAT_UNSUPPORTED", op, "logical export manifest format is unsupported");
    const tables = logicalManifest.tables as readonly { table?: unknown; member?: unknown; rowCount?: unknown; sha256?: unknown; schemaSql?: unknown }[];
    if (parsed.entries.length !== tables.length + 1) throw error("ARTIFACT_CORRUPT", op, "logical export member count does not match manifest");
    rmSync(outputPath, { force: true }); rmSync(`${outputPath}-wal`, { force: true }); rmSync(`${outputPath}-shm`, { force: true });
    const adapter = new NodeSqliteAdapter(); const db = adapter.open(outputPath);
    try {
      db.exec(`PRAGMA journal_mode=WAL; PRAGMA application_id = ${SQLITE_DEFAULTS.applicationId}; PRAGMA user_version = ${SQLITE_DEFAULTS.metadataVersion};`); db.exec(MetadataSchemaSQL);
      const schemaTarget = manifest.appliedSchemaVersion ?? manifest.targetSchemaVersion ?? 1n;
      db.prepare("INSERT INTO _tenant_db_identity (singleton,namespace_id,shard_id,database_id,tenant_key,isolation,physical_shard_index,lifecycle_generation,metadata_version,created_at_unix_ms) VALUES (1,?,?,?,?,'sqlite-database',NULL,?,1,?)").run(...(["default", BigInt(identity.shardId), identity.databaseId, identity.tenantKey, identity.lifecycleGeneration, BigInt(Date.now())] as never[]));
      db.prepare("INSERT INTO _tenant_db_schema_state (singleton,schema_unit_id,target_schema_version,applied_schema_version,minimum_tolerated_schema_version,schema_fingerprint,state,updated_at_unix_ms) VALUES (1,?,?,?,?,?,'current',?)").run(...([identity.schemaUnitId, schemaTarget, schemaTarget, schemaTarget, manifest.schemaFingerprint ?? null, BigInt(Date.now())] as never[]));
      db.exec("BEGIN IMMEDIATE");
      for (const [index, table] of tables.entries()) {
        const expectedName = `tables/${String(index + 1).padStart(6, "0")}.csv`;
        const entry = parsed.entries[index + 1]!;
        if (entry.name !== expectedName || table.member !== expectedName || typeof table.table !== "string" || typeof table.schemaSql !== "string" || typeof table.sha256 !== "string" || typeof table.rowCount !== "number" || !Number.isSafeInteger(table.rowCount) || table.rowCount < 0) throw error("ARTIFACT_CORRUPT", op, "logical export table entries are not canonical");
        const csvBytes = entryBytes(entry);
        if (createHash("sha256").update(csvBytes).digest("hex") !== table.sha256) throw error("ARTIFACT_CORRUPT", op, `logical table ${table.table} checksum mismatch`);
        db.exec(table.schemaSql);
        const rows = parseCsv(csvBytes); const header = rows[0]!;
        if (!header.every((field) => field.quoted)) throw error("ARTIFACT_CORRUPT", op, "logical CSV header is not canonically quoted");
        const columns = header.map((field) => field.text); let inserted = 0n;
        const insert = db.prepare(`INSERT INTO ${quoteIdent(table.table)} (${columns.map(quoteIdent).join(",")}) VALUES (${columns.map(() => "?").join(",")})`);
        for (const row of rows.slice(1)) {
          insert.run(...(row.map(csvValue) as never[])); inserted += 1n;
        }
        if (inserted !== BigInt(table.rowCount)) throw error("ARTIFACT_CORRUPT", op, `logical table ${table.table} row count mismatch`);
      }
      db.exec("COMMIT"); db.exec("PRAGMA wal_checkpoint(TRUNCATE)"); db.close();
    } catch (cause) {
      if (db.isOpen) { try { db.exec("ROLLBACK") } catch { }; try { db.close() } catch { } }
      rmSync(outputPath, { force: true }); throw cause;
    }
  }

  async unarchiveTenant(tenantId: TenantId, artifactId: string, actorRef: string, reason: string, idempotencyKey: string): Promise<LifecycleResult> {
    return await this.restoreArtifact({ kind: "archive-restore", artifactId, tenantId, actorRef, reason, targetTenantState: "active" }, idempotencyKey);
  }

  async deleteTenant(tenantId: TenantId, actorRef: string, reason: string, idempotencyKey: string, callOptions?: CallOptions, inventory?: TenantDataInventory): Promise<LifecycleResult> {
    const before = await this.tenantById(tenantId);
    let operation = await this.beginOperation("delete", before, idempotencyKey, actorRef, reason, { executor: "SqliteLifecycleService.deleteTenant", ...(inventory === undefined ? {} : { inventoryVersion: inventory.inventoryVersion }) }, "deleted");
    if (!["completed", "failed", "cancelled"].includes(operation.state)) {
      try {
        const current = await this.options.runtime.directory.getTenantByKey(before.tenantKey);
        if (current.isolation === "sqlite-query") {
          if (!["deleting"].includes(current.state)) await this.options.runtime.directory.compareAndSwapTenant(current.tenantKey, current.recordVersion, { kind: "state-transition", targetState: "deleting", actorRef, reason });
          if (inventory === undefined) throw error("PRIVACY_INVENTORY_MISSING", "sqlite.lifecycle.deleteTenant", "SQLite QUERY tenant deletion requires a versioned tenant data inventory");
          await this.eraseQueryTenantRows(current, inventory);
          const latest = await this.options.runtime.directory.getTenantByKey(before.tenantKey);
          await this.options.runtime.directory.compareAndSwapTenant(latest.tenantKey, latest.recordVersion, { kind: "state-transition", targetState: "deleted", actorRef, reason });
        } else {
          await this.options.runtime.deleteTenant(tenantId, reason, `${idempotencyKey}:runtime-delete`, callOptions);
        }
        operation = await this.finishOperation(operation, "completed");
      } catch (cause) {
        if (isSqliteCrashFault(cause)) throw cause;
        operation = await this.finishOperation(operation, cause instanceof TenantDbError && cause.code === "CANCELLED" ? "cancelled" : "failed", { errorCode: cause instanceof TenantDbError ? cause.code : "TENANT_STATE_CONFLICT" });
        throw cause;
      }
    }
    const tenant = await this.options.runtime.directory.getTenantByKey(before.tenantKey);
    await this.audit("lifecycle.delete", operation.state === "completed" ? "success" : "failure", { actorRef, tenantKey: tenant.tenantKey, operationId: operation.operationId, reason });
    return { tenant, operation };
  }

  private async artifactHold(artifact: ArtifactRecord): Promise<{ legalHoldId?: string; expiresAt?: UtcTimestamp }> {
    if (artifact.legalHoldId === undefined) return {};
    const hold = await this.legalHoldActive(artifact.legalHoldId);
    return hold.active ? { legalHoldId: artifact.legalHoldId, ...(hold.expiresAt === undefined ? {} : { expiresAt: hold.expiresAt }) } : {};
  }
  private async deleteCatalogedArtifact(artifact: ArtifactRecord, actorRef: string, reason: string, force: boolean): Promise<{ legalHoldId?: string; expiresAt?: UtcTimestamp; deleted: boolean }> {
    const hold = await this.artifactHold(artifact);
    try {
      await this.options.transport.deleteArtifact(artifact.locator, { reason, retentionOverrideApproved: force, retentionClass: artifact.retentionClass, ...(hold.legalHoldId === undefined ? {} : { legalHoldId: hold.legalHoldId }), includeVersions: true, evidence: { actorRef } });
    } catch (cause) {
      if (cause instanceof TenantDbError && cause.code === "LEGAL_HOLD_ACTIVE") return { ...hold, deleted: false };
      throw cause;
    }
    const current = await this.options.runtime.directory.getArtifactRecord(artifact.artifactId);
    if (!["purged", "deleted"].includes(current.state)) await this.options.runtime.directory.compareAndSwapArtifact(artifact.artifactId, current.recordVersion, { kind: "terminal", targetState: "purged", patch: { purgedAt: this.now() }, actorRef, reason });
    return { deleted: true };
  }
  async purgeTenantArtifacts(tenantId: TenantId, actorRef: string, reason: string, idempotencyKey: string, force = false): Promise<LifecycleResult> {
    const op = "sqlite.lifecycle.purgeTenantArtifacts";
    const tenant0 = await this.tenantById(tenantId);
    if (!["deleted", "erased", "purged"].includes(tenant0.state) && !force) throw error("TENANT_STATE_CONFLICT", op, "artifact purge requires a deleted tenant or explicit force");
    await this.assertNoActiveLegalHold(tenant0.tenantKey, op);
    let operation = await this.beginOperation("purge", tenant0, idempotencyKey, actorRef, reason, { force });
    if (!["completed", "failed", "cancelled"].includes(operation.state)) {
      try {
        for (const artifact of await this.listArtifactsAll({ tenantKey: tenant0.tenantKey })) {
          if (!["available", "creating", "validating", "published"].includes(artifact.state)) continue;
          const expired = artifact.retainUntil === undefined || Date.parse(artifact.retainUntil) <= Date.now();
          if (!expired && !force) throw error("RETENTION_NOT_EXPIRED", op, "artifact retention has not expired");
          const deletion = await this.deleteCatalogedArtifact(artifact, actorRef, reason, force);
          if (!deletion.deleted) throw error("LEGAL_HOLD_ACTIVE", op, "artifact deletion is blocked by an active legal hold");
        }
        for (const grant of await this.listGrantsAll({ tenantKey: tenant0.tenantKey })) {
          if (grant.state === "purged") continue;
          const current = await this.options.runtime.directory.getDownloadGrant(grant.grantId);
          await this.options.runtime.directory.compareAndSwapDownloadGrant(grant.grantId, current.recordVersion, { kind: "terminal", targetState: "purged", patch: {}, actorRef, reason });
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
    const op = "sqlite.lifecycle.eraseTenant"; assertOperationCanStart(callOptions, op);
    const tenant0 = await this.tenantById(tenantId);
    const scope = eraseOptions.scope ?? "tenant";
    if (scope === "data-subject" && (eraseOptions.dataSubjectRef === undefined || eraseOptions.dataSubjectRef.length === 0 || eraseOptions.inventory === undefined)) throw error("PRIVACY_INVENTORY_MISSING", op, "data-subject erasure requires an explicit dataSubjectRef and inventory");
    if (tenant0.isolation === "sqlite-query" && eraseOptions.inventory === undefined) throw error("PRIVACY_INVENTORY_MISSING", op, "SQLite QUERY erasure requires a versioned inventory");
    await this.assertNoActiveLegalHold(tenant0.tenantKey, op);
    return await this.mutexes.run(tenant0.tenantKey, async () => {
      let tenant = await this.options.runtime.directory.getTenantByKey(tenant0.tenantKey);
      let operation = await this.beginOperation("erase", tenant, idempotencyKey, eraseOptions.actorRef, eraseOptions.reason, { scope, ...(eraseOptions.inventory?.inventoryVersion === undefined ? {} : { inventoryVersion: eraseOptions.inventory.inventoryVersion }) }, "erased");
      const requestedAt = this.now();
      const tombstoneBase = {
        erasureId: createUuidV7(), tenantKey: tenant.tenantKey, ...(eraseOptions.dataSubjectRef === undefined ? {} : { dataSubjectRef: eraseOptions.dataSubjectRef }), scope,
        state: "deleting", requestedAt, dueAt: requestedAt, copyPropagation: initialPropagation(requestedAt),
        suppressionRequiredUntil: epochMillisecondsToTimestamp(Date.now() + 10 * 365 * 24 * 60 * 60 * 1000),
        evidenceHash: privacyEvidenceHash({ scope, inventoryVersion: eraseOptions.inventory?.inventoryVersion ?? null }), recordVersion: 1n,
      } as ErasureRecord;
      let erasure = await this.options.runtime.directory.putErasureRecord(tombstoneBase, `${idempotencyKey}:erasure`);
      if (erasure.state === "failed") {
        erasure = await this.options.runtime.directory.compareAndSwapErasure(erasure.erasureId, erasure.recordVersion, { kind: "state-transition", targetState: "deleting", patch: {}, actorRef: eraseOptions.actorRef, reason: eraseOptions.reason });
      }
      if (!["completed", "failed", "cancelled"].includes(operation.state)) {
        const artifactsBefore = await this.listArtifactsAll({ tenantKey: tenant.tenantKey });
        const legalExceptions = new Map<string, UtcTimestamp | undefined>();
        let primaryBlocked = false; let quarantinedEvidence = false;
        try {
          if (tenant.state !== "erasing") tenant = await this.options.runtime.directory.compareAndSwapTenant(tenant.tenantKey, tenant.recordVersion, { kind: "state-transition", targetState: "erasing", actorRef: eraseOptions.actorRef, reason: eraseOptions.reason });
          if (tenant.isolation === "sqlite-database" && tenant.databaseId !== undefined) {
            try {
              const placement = await this.options.runtime.ownership.resolvePlacement(tenant.databaseId);
              await this.options.runtime.ownership.compareAndSwapPlacement(tenant.databaseId, placement.recordVersion, { kind: "state-transition", targetState: "fenced", patch: { ownerEpoch: (placement.ownerEpoch + 1n).toString() }, actorRef: eraseOptions.actorRef, reason: eraseOptions.reason });
            } catch (cause) { if (!(cause instanceof TenantDbError) || cause.code !== "OWNER_NOT_FOUND") throw cause }
            const close = await this.options.runtime.handles.fence(tenant.databaseId, "tenant-erasure", 5000, true, callOptions);
            if (!close.closeVerified) throw error("DATABASE_CORRUPT", op, "erasure close was not verified");
          }
          if (scope === "data-subject") {
            if (tenant.isolation === "sqlite-database") await this.eraseDatabaseSubjectRowsRebuilt(tenant, eraseOptions.inventory!, eraseOptions.dataSubjectRef!, eraseOptions.subjectColumns ?? {}, operation.operationId);
            else if (tenant.isolation === "sqlite-query") { await this.eraseQueryTenantRows(tenant, eraseOptions.inventory!, eraseOptions.dataSubjectRef, eraseOptions.subjectColumns ?? {}); primaryBlocked = true }
          } else if (tenant.isolation === "sqlite-database" && tenant.databaseId !== undefined) {
            const paths = canonicalDatabaseFileSet(this.options.runtime.options.storageRoot, tenant.databaseId, tenant.shardId ?? parseVirtualShardId(0));
            if ((eraseOptions.quarantineEvidence ?? false) && existsSync(paths.databasePath)) { quarantineFileSet(this.options.runtime.options.storageRoot, tenant.databaseId, paths); quarantinedEvidence = true }
            else {
              for (const p of [paths.databasePath, paths.walPath, paths.shmPath]) rmSync(p, { force: true });
              if (existsSync(paths.shardDirectory)) {
                fsyncDirectory(paths.shardDirectory);
                if (readdirSync(paths.shardDirectory).length === 0) rmSync(paths.shardDirectory, { recursive: true, force: true });
              }
              if (existsSync(path.dirname(paths.shardDirectory))) fsyncDirectory(path.dirname(paths.shardDirectory));
            }
          } else if (tenant.isolation === "sqlite-query") {
            await this.eraseQueryTenantRows(tenant, eraseOptions.inventory!); primaryBlocked = true;
          }
          for (const artifact of artifactsBefore) {
            if (artifact.state === "purged") continue;
            const deletion = await this.deleteCatalogedArtifact(artifact, eraseOptions.actorRef, eraseOptions.reason, true);
            if (!deletion.deleted && deletion.legalHoldId !== undefined) legalExceptions.set(artifact.artifactId, deletion.expiresAt);
          }
          for (const grant of await this.listGrantsAll({ tenantKey: tenant.tenantKey })) {
            if (grant.state === "purged") continue;
            const current = await this.options.runtime.directory.getDownloadGrant(grant.grantId);
            await this.options.runtime.directory.compareAndSwapDownloadGrant(grant.grantId, current.recordVersion, { kind: "terminal", targetState: "purged", patch: {}, actorRef: eraseOptions.actorRef, reason: eraseOptions.reason });
          }
          if (tenant.isolation === "sqlite-database" && tenant.databaseId !== undefined && !(eraseOptions.quarantineEvidence ?? false)) this.purgeQuarantinesForDatabase(tenant.databaseId);
          tenant = await this.options.runtime.directory.getTenantByKey(tenant.tenantKey);
          if (scope === "tenant") {
            if (tenant.state !== "erased") tenant = await this.options.runtime.directory.compareAndSwapTenant(tenant.tenantKey, tenant.recordVersion, { kind: "state-transition", targetState: "erased", patch: { tenantId: null }, actorRef: eraseOptions.actorRef, reason: eraseOptions.reason });
          } else {
            if (tenant.isolation === "sqlite-database" && tenant.databaseId !== undefined) {
              const placement = await this.options.runtime.ownership.resolvePlacement(tenant.databaseId);
              await this.options.runtime.ownership.compareAndSwapPlacement(tenant.databaseId, placement.recordVersion, { kind: "state-transition", targetState: "active", patch: { dataReadiness: "restore-verified" }, actorRef: eraseOptions.actorRef, reason: eraseOptions.reason });
            }
            tenant = await this.options.runtime.directory.compareAndSwapTenant(tenant.tenantKey, tenant.recordVersion, { kind: "state-transition", targetState: operation.priorTenantState === "suspended" || operation.priorTenantState === "archived" ? operation.priorTenantState : "active", actorRef: eraseOptions.actorRef, reason: eraseOptions.reason });
          }
          const finishedAt = this.now();
          const artifactState = (purposes: readonly string[]): CopyPropagationEntry => {
            const relevant = artifactsBefore.filter((artifact) => purposes.includes(artifact.purpose ?? ""));
            if (relevant.length === 0) return entry("not-applicable", finishedAt);
            const held = relevant.find((artifact) => legalExceptions.has(artifact.artifactId));
            if (held !== undefined) return entry("retention-exception", finishedAt, `legal-hold:${held.legalHoldId}`, legalExceptions.get(held.artifactId));
            return entry("completed", finishedAt, "artifact-bytes-and-catalog-purged");
          };
          const propagation = {
            primary: primaryBlocked ? entry("blocked", finishedAt, "shared-query-file-requires-physical-rebuild") : entry("completed", finishedAt, "primary-file-rebuilt-or-removed"),
            quarantine: quarantinedEvidence ? entry("retention-exception", finishedAt, "operator-requested-quarantine-evidence", epochMillisecondsToTimestamp(Date.now() + 30 * 24 * 60 * 60 * 1000)) : entry("completed", finishedAt),
            "transfer-artifact": artifactState(["movement-prefetch", "movement-final"]),
            "backup-artifact": artifactState(["backup"]),
            "archive-artifact": artifactState(["archive"]),
            "export-artifact": artifactState(["export"]),
            "download-cache": entry("completed", finishedAt, "download-grants-purged"),
            replica: entry("not-applicable", finishedAt),
            "object-version": artifactState(["backup", "archive", "export"]),
            "control-plane": scope === "tenant" ? entry("completed", finishedAt, "tenant-minimized-erasure-tombstone-retained") : entry("not-applicable", finishedAt, "tenant-control-plane-retained-for-remaining-subjects"),
            "control-plane-backup": entry("not-applicable", finishedAt),
            "log-trace": entry("not-applicable", finishedAt),
            "delivered-copy": entry("not-applicable", finishedAt),
          } as CopyPropagation;
          const finalState = primaryBlocked || legalExceptions.size !== 0 ? "blocked" : "completed";
          erasure = await this.options.runtime.directory.compareAndSwapErasure(erasure.erasureId, erasure.recordVersion, { kind: "terminal", targetState: finalState, patch: { copyPropagation: propagation as unknown as JsonValue, completedAt: finishedAt }, actorRef: eraseOptions.actorRef, reason: eraseOptions.reason });
          operation = await this.finishOperation(operation, "completed");
        } catch (cause) {
          if (isSqliteCrashFault(cause)) throw cause;
          try { erasure = await this.options.runtime.directory.compareAndSwapErasure(erasure.erasureId, erasure.recordVersion, { kind: "terminal", targetState: "failed", patch: {}, actorRef: eraseOptions.actorRef, reason: eraseOptions.reason }) } catch { }
          operation = await this.finishOperation(operation, cause instanceof TenantDbError && cause.code === "CANCELLED" ? "cancelled" : "failed", { errorCode: cause instanceof TenantDbError ? cause.code : "TENANT_STATE_CONFLICT" });
          throw cause;
        }
      } else {
        erasure = await this.options.runtime.directory.getErasureRecord(erasure.erasureId).catch(() => erasure);
      }
      await this.audit("lifecycle.erase", operation.state === "completed" ? "success" : "failure", { actorRef: eraseOptions.actorRef, tenantKey: tenant.tenantKey, operationId: operation.operationId, reason: eraseOptions.reason });
      return { tenant, operation, erasure };
    });
  }

  private purgeQuarantinesForDatabase(databaseId: DatabaseId): void {
    const root = path.join(this.options.runtime.options.storageRoot, "sqlite", "quarantine", databaseId);
    if (!existsSync(root)) return;
    for (const entry of readdirSync(root, { withFileTypes: true })) {
      if (entry.isDirectory()) rmSync(path.join(root, entry.name), { recursive: true, force: true });
    }
    fsyncDirectory(root); fsyncDirectory(path.dirname(root));
  }

  private async eraseDatabaseSubjectRowsRebuilt(tenant: TenantRecord, inventory: TenantDataInventory, subject: string, subjectColumns: Readonly<Record<string, string>>, operationId: string): Promise<void> {
    if (tenant.databaseId === undefined || tenant.shardId === undefined) throw error("TENANT_STATE_CONFLICT", "sqlite.eraseRows", "tenant is not a SQLite DATABASE tenant");
    const canonical = canonicalDatabaseFileSet(this.options.runtime.options.storageRoot, tenant.databaseId, tenant.shardId);
    const staging = stagingDatabaseFileSet(this.options.runtime.options.storageRoot, "erasure", operationId, tenant.databaseId);
    mkdirSync(staging.shardDirectory, { recursive: true, mode: 0o700 }); rmSync(staging.databasePath, { force: true });
    const adapter = new NodeSqliteAdapter(); const source = adapter.open(canonical.databasePath);
    try { source.exec(`VACUUM INTO ${sqlString(staging.databasePath)}`); source.close() } catch (cause) { if (source.isOpen) try { source.close() } catch { }; throw cause }
    this.deleteRowsInImage(staging.databasePath, inventory, "subject", subject, subjectColumns);
    this.rebuildImageInPlace(staging.databasePath);
    await validateSqliteImageFileAndDigest(staging.databasePath, { integrityLevel: "quick", normalizeWal: true, checkpointForPublish: true, expectedIdentity: { tenantKey: tenant.tenantKey, databaseId: tenant.databaseId, shardId: tenant.shardId, isolation: "sqlite-database", lifecycleGeneration: tenant.lifecycleGeneration } });
    if (existsSync(canonical.databasePath)) quarantineFileSet(this.options.runtime.options.storageRoot, tenant.databaseId, canonical);
    publishStagedFileSet(this.options.runtime.options.storageRoot, staging, canonical);
  }

  private async eraseQueryTenantRows(tenant: TenantRecord, inventory: TenantDataInventory, subject?: string, subjectColumns: Readonly<Record<string, string>> = {}): Promise<void> {
    const { databaseId, firstShard } = await this.queryGeometry(tenant);
    const paths = canonicalDatabaseFileSet(this.options.runtime.options.storageRoot, databaseId, firstShard);
    const generation = await this.options.runtime.openHandle(databaseId, paths, firstShard, { validateMetadata: { shardId: firstShard, databaseId, isolation: "sqlite-query", physicalShardIndex: tenant.physicalShardIndex } });
    const lease = this.options.runtime.handles.acquire(databaseId, "maintenance", "sqlite.eraseQueryTenantRows", generation);
    try {
      for (const table of [...inventory.tables].sort((a, b) => a.eraseOrder - b.eraseOrder)) {
        let sql = `DELETE FROM ${quoteIdent(table.table)} WHERE ${quoteIdent(table.tenantKeyColumn)} = ?`;
        const params: unknown[] = [tenant.tenantKey];
        if (subject !== undefined) { sql += ` AND ${quoteIdent(subjectColumn(inventory, table.table, subjectColumns))} = ?`; params.push(subject) }
        await this.options.runtime.backend.invoke({ kind: "execute", databaseId, generation, sql, params: params as never });
      }
    } finally { lease.release() }
  }

  async cancelOperation(operationId: string, actorRef = "operator", reason = "operator cancellation"): Promise<LifecycleOperationRecord> {
    const controller = this.controllers.get(parseUuidV7(operationId, "operationId")); controller?.abort();
    const operation = await this.options.runtime.directory.getLifecycleOperation(parseUuidV7(operationId, "operationId"));
    if (["completed", "failed", "cancelled"].includes(operation.state)) return operation;
    return await this.options.runtime.directory.compareAndSwapLifecycleOperation(operation.operationId, operation.recordVersion, { kind: "terminal", targetState: "cancelled", patch: { errorCode: "CANCELLED" }, actorRef, reason });
  }

  private async recoverDeleteOperation(operation: LifecycleOperationRecord): Promise<LifecycleOperationRecord> {
    const tenant = await this.options.runtime.directory.getTenantByKey(operation.tenantKey);
    if (tenant.state === "deleted") return await this.finishOperation(operation, "completed");
    if (tenant.state === "deleting" && tenant.isolation === "sqlite-database" && tenant.databaseId !== undefined && tenant.shardId !== undefined) {
      const paths = canonicalDatabaseFileSet(this.options.runtime.options.storageRoot, tenant.databaseId, tenant.shardId);
      if (existsSync(paths.databasePath)) {
        await this.options.runtime.handles.fence(tenant.databaseId, "delete-crash-recovery", 5000, true).catch(() => undefined);
        quarantineFileSet(this.options.runtime.options.storageRoot, tenant.databaseId, paths);
      }
      const current = await this.options.runtime.directory.getTenantByKey(operation.tenantKey);
      await this.options.runtime.directory.compareAndSwapTenant(current.tenantKey, current.recordVersion, { kind: "terminal", targetState: "deleted", actorRef: "embedded-control-plane", reason: "restart crash recovery" });
      return await this.finishOperation(operation, "completed");
    }
    return await this.finishOperation(operation, "failed", { errorCode: "TENANT_STATE_CONFLICT" });
  }
  async recoverInterruptedOperations(): Promise<readonly LifecycleOperationRecord[]> {
    const recovered: LifecycleOperationRecord[] = [];
    const all = await this.pageAll((page) => this.options.runtime.directory.listLifecycleOperations({}, page));
    for (const operation of all) {
      if (!["pending", "running", "blocked", "waiting-approval"].includes(operation.state)) continue;
      try {
        if (operation.kind === "delete") recovered.push(await this.recoverDeleteOperation(operation));
        else if (operation.kind === "erase") {
          const tombstones = await this.listErasuresAll({ tenantKey: operation.tenantKey });
          const interrupted = tombstones.find((item) => item.state === "deleting");
          if (interrupted !== undefined) {
            await this.options.runtime.directory.compareAndSwapErasure(interrupted.erasureId, interrupted.recordVersion, { kind: "terminal", targetState: "failed", patch: {}, actorRef: "embedded-control-plane", reason: "erasure crash recovery" });
          }
          recovered.push(await this.finishOperation(operation, "failed", { errorCode: "TENANT_STATE_CONFLICT" }));
        }
        else if ((operation.kind === "archive" || operation.kind === "export") && typeof operation.checkpoint?.artifactId === "string") {
          const artifact = await this.options.runtime.directory.getArtifactRecord(parseUuidV7(operation.checkpoint.artifactId, "artifactId"));
          if (!["available", "published"].includes(artifact.state)) throw error("BACKUP_FAILED", "sqlite.lifecycle.recover", "published artifact is absent");
          if (operation.kind === "archive") {
            const tenant = await this.options.runtime.directory.getTenantByKey(operation.tenantKey);
            if (tenant.state === "archiving") await this.options.runtime.directory.compareAndSwapTenant(tenant.tenantKey, tenant.recordVersion, { kind: "state-transition", targetState: "archived", actorRef: "embedded-control-plane", reason: "restart crash recovery" });
          }
          recovered.push(await this.finishOperation(operation, "completed", { artifactIds: [artifact.artifactId] as unknown as JsonValue }));
        }
        else if (operation.kind === "archive" || operation.kind === "export") {
          if (operation.kind === "archive") {
            const tenant = await this.options.runtime.directory.getTenantByKey(operation.tenantKey);
            if (tenant.state === "archiving") {
              const prior = operation.priorTenantState === "suspended" || operation.priorTenantState === "archived" ? operation.priorTenantState : "active";
              await this.options.runtime.directory.compareAndSwapTenant(tenant.tenantKey, tenant.recordVersion, { kind: "state-transition", targetState: prior, actorRef: "embedded-control-plane", reason: "archive crash compensation" });
            }
          }
          recovered.push(await this.finishOperation(operation, "failed", { errorCode: "BACKUP_FAILED" }));
        }
        else if (operation.kind === "restore" && operation.checkpoint?.publicationCommitted === true) {
          const checkpoint = operation.checkpoint;
          const databaseId = checkpoint.databaseId as DatabaseId | undefined;
          const shardId = checkpoint.shardId as VirtualShardId | undefined;
          if (databaseId === undefined || shardId === undefined || !existsSync(canonicalDatabaseFileSet(this.options.runtime.options.storageRoot, databaseId, shardId).databasePath)) throw error("RESTORE_FAILED", "sqlite.lifecycle.recover", "published restore image is absent");
          const canonical = canonicalDatabaseFileSet(this.options.runtime.options.storageRoot, databaseId, shardId);
          if (checkpoint.restoreKind === "same-owner-repair" || checkpoint.restoreKind === "restore-failover") {
            const placement = await this.options.runtime.ownership.resolvePlacement(databaseId);
            if (placement.state === "restoring") await this.options.runtime.ownership.compareAndSwapPlacement(databaseId, placement.recordVersion, { kind: "state-transition", targetState: "active", patch: { dataReadiness: "restore-verified", storageUri: `file://${canonical.databasePath}` }, actorRef: "embedded-control-plane", reason: "restart crash recovery" });
          }
          const targetState = operation.targetTenantState ?? "active";
          const current = await this.options.runtime.directory.getTenantByKey(operation.tenantKey);
          if (current.state !== targetState) await this.options.runtime.directory.compareAndSwapTenant(current.tenantKey, current.recordVersion, { kind: "state-transition", targetState, patch: { databaseId, shardId, ...(checkpoint.lifecycleGeneration === undefined ? {} : { lifecycleGeneration: String(checkpoint.lifecycleGeneration) }) }, actorRef: "embedded-control-plane", reason: "restart crash recovery" });
          recovered.push(await this.finishOperation(operation, "completed"));
        } else if (operation.kind === "restore") {
          const checkpoint = operation.checkpoint ?? {};
          const current = await this.options.runtime.directory.getTenantByKey(operation.tenantKey);
          const databaseId = (checkpoint.databaseId as DatabaseId | undefined) ?? current.databaseId;
          if ((checkpoint.restoreKind === "same-owner-repair" || checkpoint.restoreKind === "restore-failover") && databaseId !== undefined) {
            const placement = await this.options.runtime.ownership.resolvePlacement(databaseId).catch(() => undefined);
            if (placement !== undefined && placement.state === "restoring") await this.options.runtime.ownership.compareAndSwapPlacement(databaseId, placement.recordVersion, { kind: "state-transition", targetState: "active", patch: { dataReadiness: "unknown" }, actorRef: "embedded-control-plane", reason: "restore crash compensation" });
          }
          if (current.state === "restoring") {
            const prior = operation.priorTenantState === "suspended" || operation.priorTenantState === "archived" ? operation.priorTenantState : "active";
            await this.options.runtime.directory.compareAndSwapTenant(current.tenantKey, current.recordVersion, { kind: "state-transition", targetState: prior, actorRef: "embedded-control-plane", reason: "restore crash compensation" });
          }
          recovered.push(await this.finishOperation(operation, "failed", { errorCode: "RESTORE_FAILED" }));
        } else {
          recovered.push(await this.finishOperation(operation, "failed", { errorCode: "TENANT_STATE_CONFLICT" }));
        }
      } catch {
        recovered.push(await this.finishOperation(operation, "failed", { errorCode: operation.kind === "restore" ? "RESTORE_FAILED" : operation.kind === "archive" || operation.kind === "export" ? "BACKUP_FAILED" : "TENANT_STATE_CONFLICT" }).catch(() => operation));
      }
    }
    return recovered;
  }

}
