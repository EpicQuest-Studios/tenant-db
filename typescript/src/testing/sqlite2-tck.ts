import { mkdtempSync, rmSync, openSync, closeSync, writeSync, statSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { readdir, readFile } from "node:fs/promises";
import { canonicalJson, parseJsonWithDuplicateDetection, type JsonObject, type JsonValue } from "../core/canonical-json.js";
import { TenantDbError } from "../core/errors.js";
import { computeVirtualShard, createUuidV7, parseVirtualShardId, sqliteQueryDatabaseId, type InstanceId, type TenantId } from "../core/ids.js";
import { assertAuditEventPrivacy } from "../core/privacy.js";
import type { ArtifactRecord, AuditEvent, TenantDataInventory } from "../core/records.js";
import { epochMillisecondsToTimestamp } from "../core/timestamps.js";
import { createStandaloneSqliteRuntime } from "../controlplane/standalone-sqlite.js";
import { canonicalDatabaseFileSet, prepareCanonicalFileSet } from "../sqlite/path-safety.js";
import { SqliteArtifactFactory } from "../sqlite/artifact-factory.js";
import { validateTdbtar1Archive } from "../core/tdbtar1.js";
import { DeterministicKeyProvider } from "../transfer/key-provider.js";
import { machineReadableReportJson, type ConformanceVector, type MachineReadableTckReport, type TckResult, type VectorOutcome } from "./tck-runner.js";

function ok(value: JsonValue): TckResult { return { status: "ok", value }; }
function err(error: unknown): TckResult { return { status: "error", error: error instanceof TenantDbError ? { code: error.code } : { kind: "unexpected-error" } }; }
function eq(a: TckResult, b: TckResult): boolean { return canonicalJson(a as unknown as JsonValue) === canonicalJson(b as unknown as JsonValue); }

interface Context {
  standalone: ReturnType<typeof createStandaloneSqliteRuntime>;
  tenantId: TenantId;
  storageRoot: string;
  artifacts: Map<string, ArtifactRecord>;
  auditEvents: AuditEvent[];
  legalHolds: Map<string, string>;
}

const schemaSql = "CREATE TABLE items(id INTEGER PRIMARY KEY, tenant_key TEXT, subject TEXT, v TEXT);";
const inventory: TenantDataInventory = { inventoryVersion: "sqlite2-inventory-v1", tables: [{ table: "items", tenantKeyColumn: "tenant_key", ownership: "tenant", includeInTenantExport: true, exportOrder: 1, eraseOrder: 1, foreignKeys: [] }] };
const typeSchemaSql = "CREATE TABLE logical_types(id INTEGER PRIMARY KEY, tenant_key TEXT NOT NULL, tnull TEXT, tempty TEXT, tnulltext TEXT, tnum TEXT, i64min INTEGER, i64max INTEGER, rfrac REAL, rint REAL, b BLOB, d);";
const typeInventory: TenantDataInventory = { inventoryVersion: "sqlite2-types-inventory-v1", tables: [{ table: "logical_types", tenantKeyColumn: "tenant_key", ownership: "tenant", includeInTenantExport: true, exportOrder: 1, eraseOrder: 1, foreignKeys: [] }] };

async function provision(context: Context, tenantId = context.tenantId): Promise<void> {
  await context.standalone.runtime.provisionTenant({ tenantId, actorRef: "sqlite2-tck", reason: "conformance", targetSchemaVersion: 1n, desiredSchemaSql: schemaSql }, `sqlite2-${tenantId}`);
}
function lifecycle(context: Context) {
  const service = context.standalone.runtime.lifecycle;
  if (service === undefined) throw new Error("sqlite lifecycle service is unavailable");
  return service;
}
function artifactSummary(artifact: ArtifactRecord | undefined): JsonValue {
  return artifact === undefined ? null : { state: artifact.state, purpose: artifact.purpose, retentionClass: artifact.retentionClass } as unknown as JsonValue;
}
async function corruptArtifact(context: Context, label: string): Promise<void> {
  const artifact = context.artifacts.get(label);
  if (artifact === undefined) throw new Error("artifact label is unavailable");
  const file = fileURLToPath(artifact.locator.uri);
  const fd = openSync(file, "r+");
  try { const position = statSync(file).size - 1; writeSync(fd, Buffer.from([0x55]), 0, 1, position); } finally { closeSync(fd); }
}
async function decodeArtifactPayload(context: Context, artifact: ArtifactRecord): Promise<Uint8Array> {
  const transport = context.standalone.runtime.options.artifactTransport;
  if (transport === undefined) throw new Error("artifact transport unavailable");
  const keyProvider = context.standalone.runtime.options.keyProvider;
  const factory = new SqliteArtifactFactory({ storageRoot: context.storageRoot, transport, ...(keyProvider === undefined ? {} : { keyProvider }) });
  const output = path.join(context.storageRoot, `decoded-${artifact.artifactId}-${createUuidV7()}.bin`);
  await factory.decodeToFile(artifact, output);
  return readFileSync(output);
}
async function seedQueryTypes(context: Context): Promise<void> {
  const rt = context.standalone.runtime;
  const tenant = await context.standalone.tenantDirectory.getTenantById(context.tenantId);
  const databaseId = sqliteQueryDatabaseId(0);
  const shardId = parseVirtualShardId(0);
  const paths = canonicalDatabaseFileSet(context.storageRoot, databaseId, shardId);
  const generation = await rt.openHandle(databaseId, paths, shardId, { validateMetadata: { shardId, databaseId, isolation: "sqlite-query", physicalShardIndex: 0 } });
  await rt.backend.invoke({ kind: "execute", databaseId, generation, sql: typeSchemaSql });
  const base = "INSERT INTO logical_types(id,tenant_key,tnull,tempty,tnulltext,tnum,i64min,i64max,rfrac,rint,b,d) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)";
  await rt.backend.invoke({ kind: "execute", databaseId, generation, sql: base, params: [1n, tenant.tenantKey, null, "", "NULL", "123", -(1n << 63n), (1n << 63n) - 1n, 1.5, 1.0, new Uint8Array([0, 255]), 123n] });
  await rt.backend.invoke({ kind: "execute", databaseId, generation, sql: "INSERT INTO logical_types(id,tenant_key,d) VALUES(?,?,?)", params: [2n, tenant.tenantKey, 1.25] });
  await rt.backend.invoke({ kind: "execute", databaseId, generation, sql: "INSERT INTO logical_types(id,tenant_key,d) VALUES(?,?,?)", params: [3n, tenant.tenantKey, "dyn"] });
}
async function purgedArtifactCount(context: Context): Promise<number> {
  let count = 0; let cursor: string | undefined;
  do {
    const page = await context.standalone.tenantDirectory.listArtifacts({}, { limit: 500, ...(cursor === undefined ? {} : { cursor }) });
    count += page.items.filter((artifact) => artifact.state === "purged").length;
    cursor = page.nextCursor;
  } while (cursor !== undefined);
  return count;
}
async function seedQueryTenant(context: Context): Promise<void> {
  const rt = context.standalone.runtime;
  await rt.start();
  const databaseId = sqliteQueryDatabaseId(0);
  const shardId = parseVirtualShardId(0);
  const paths = canonicalDatabaseFileSet(context.storageRoot, databaseId, shardId);
  prepareCanonicalFileSet(paths, context.storageRoot);
  const schemaUnitId = `sqlite-shard/${databaseId}`;
  const generation = await rt.openHandle(databaseId, paths, shardId, { initializeMetadata: { namespaceId: "default", expectation: { databaseId, shardId, isolation: "sqlite-query", physicalShardIndex: 0 }, schemaUnitId, targetSchemaVersion: 1n, minimumToleratedSchemaVersion: 0n, createdAtUnixMs: BigInt(Date.now()) } });
  await rt.backend.invoke({ kind: "execute", databaseId, generation, sql: schemaSql });
  const tenantKey = createUuidV7();
  const now = epochMillisecondsToTimestamp(Date.now());
  await context.standalone.tenantDirectory.createTenant({ tenantId: context.tenantId, tenantKey, isolation: "sqlite-query", state: "active", shardId, physicalShardIndex: 0, schemaUnitId, lifecycleGeneration: 1n, createdAt: now, updatedAt: now, recordVersion: 1n } as never, `sqlite2-query-${context.tenantId}`);
  await rt.backend.invoke({ kind: "execute", databaseId, generation, sql: "INSERT INTO items(id,tenant_key,v) VALUES(?,?,?)", params: [1n, tenantKey, "mine"] });
  await rt.backend.invoke({ kind: "execute", databaseId, generation, sql: "INSERT INTO items(id,tenant_key,v) VALUES(?,?,?)", params: [2n, "other-tenant", "other"] });
}

async function execute(operation: JsonObject, context: Context): Promise<TckResult> {
  if (process.env.SQLITE2_DEBUG === "1") console.error("sqlite2 op start", operation.op);
  const result = await executeInner(operation, context);
  if (process.env.SQLITE2_DEBUG === "1") console.error("sqlite2 op end", operation.op, result.status);
  return result;
}
async function executeInner(operation: JsonObject, context: Context): Promise<TckResult> {
  const rt = context.standalone.runtime;
  const lc = lifecycle(context);
  try {
    switch (operation.op) {
      case "provision": await provision(context, String(operation.tenantId ?? context.tenantId) as TenantId); return ok({ state: "active" });
      case "insert": await rt.withTenant(context.tenantId, async (db) => { await db.execute("INSERT INTO items(id,tenant_key,subject,v) VALUES(?,?,?,?)", [BigInt(operation.id === undefined ? 1 : Number(operation.id)), "local", operation.subject === undefined ? null : String(operation.subject), String(operation.value ?? "mine")]); }); return ok({ inserted: true });
      case "archive": {
        const archiveTenantId = String(operation.tenantId ?? context.tenantId) as TenantId;
        const result = await lc.archiveTenant(archiveTenantId, { actorRef: "sqlite2-tck", reason: "archive", method: operation.method === "vacuum-into" ? "vacuum-into" : "online-backup", ...(operation.encrypted === true ? { encryptionKeyId: "sqlite2-key" } : {}) }, `archive-${archiveTenantId}`);
        context.artifacts.set(String(operation.label ?? "archive"), result.artifact!);
        return ok({ operation: result.operation.state, tenant: result.tenant.state, artifact: artifactSummary(result.artifact) });
      }
      case "export": {
        const tenant = await context.standalone.tenantDirectory.getTenantById(context.tenantId);
        const selectedInventory = operation.inventory === "types" ? typeInventory : inventory;
        const dataSubject = operation.scope === "data-subject";
        const result = await lc.exportTenant(context.tenantId, { actorRef: "sqlite2-tck", reason: "export", method: operation.method === "vacuum-into" ? "vacuum-into" : "online-backup", ...(tenant.isolation === "sqlite-query" || dataSubject ? { inventory: selectedInventory } : {}), ...(dataSubject ? { scope: "data-subject", dataSubjectRef: String(operation.dataSubjectRef), subjectColumns: { items: "subject" } } : {}), ...(operation.compression === "none" ? { compression: "none" } : {}), ...(operation.encrypted === true ? { encryptionKeyId: "sqlite2-key" } : {}) }, `export-${context.tenantId}${dataSubject ? `-subject-${String(operation.dataSubjectRef)}` : ""}`);
        context.artifacts.set(String(operation.label ?? "export"), result.artifact!);
        return ok({ operation: result.operation.state, artifact: artifactSummary(result.artifact) });
      }
      case "restore-test": {
        const artifact = context.artifacts.get(String(operation.artifact ?? "archive"))!;
        const result = await lc.restoreArtifact({ kind: "restore-test", artifactId: artifact.artifactId, tenantId: context.tenantId, actorRef: "sqlite2-tck", reason: "test" }, `restore-test-${artifact.artifactId}`);
        return ok({ operation: result.operation.state, tenant: result.tenant.state });
      }
      case "archive-restore": {
        const artifact = context.artifacts.get("archive")!;
        const result = await lc.restoreArtifact({ kind: "archive-restore", artifactId: artifact.artifactId, tenantId: context.tenantId, actorRef: "sqlite2-tck", reason: "restore" }, `restore-${context.tenantId}`);
        return ok({ operation: result.operation.state, tenant: result.tenant.state });
      }
      case "export-import": {
        const artifact = context.artifacts.get("export")!;
        const result = await lc.restoreArtifact({ kind: "export-import", artifactId: artifact.artifactId, tenantId: `${context.tenantId}-imported` as TenantId, actorRef: "sqlite2-tck", reason: "import" }, `import-${context.tenantId}`);
        return ok({ operation: result.operation.state, tenant: result.tenant.state });
      }
      case "rows": {
        const tenantId = String(operation.tenantId ?? context.tenantId) as TenantId;
        if (operation.types === true) return ok(await rt.withTenant(tenantId, async (db) => ({ rows: (await db.query<Record<string, unknown>>("SELECT typeof(tnull) AS tnull_type, tnull IS NULL AS tnull_is_null, tempty, length(tempty) AS tempty_len, tnulltext, tnum, i64min, i64max, rfrac, rint, hex(b) AS blob_hex, typeof(d) AS d_type, d FROM logical_types ORDER BY id")).map((row) => Object.fromEntries(Object.entries(row).map(([key, value]) => [key, typeof value === "bigint" ? value.toString() : value]))) })) as unknown as JsonValue);
        return ok(await rt.withTenant(tenantId, async (db) => ({ rows: operation.subject === undefined ? (await db.query<{ v: string }>("SELECT v FROM items ORDER BY id")).map((row) => row.v) : (await db.query<{ v: string }>("SELECT v FROM items WHERE subject = ? ORDER BY id", [String(operation.subject)])).map((row) => row.v) })) as unknown as JsonValue);
      }
      case "force-tenant-active": {
        const tenantId = String(operation.tenantId ?? context.tenantId) as TenantId;
        const tenant = await context.standalone.tenantDirectory.getTenantById(tenantId);
        await context.standalone.tenantDirectory.compareAndSwapTenant(tenant.tenantKey, tenant.recordVersion, { kind: "state-transition", targetState: "active", actorRef: "sqlite2-tck", reason: "matrix test state setup" });
        return ok({ state: "active" });
      }
      case "download-grant": {
        const artifact = context.artifacts.get("export")!;
        const grant = await lc.createDownloadGrant(artifact.artifactId, { requesterRef: "requester", maxDownloads: 1, ...(operation.delivery === undefined ? {} : { delivery: String(operation.delivery) as never }) });
        const first = await lc.resolveDownloadGrant(grant.grantId);
        for await (const _chunk of first.stream) { /* consume to authenticated EOF */ }
        const completed = await context.standalone.tenantDirectory.getDownloadGrant(grant.grantId);
        let second = "";
        try { await lc.resolveDownloadGrant(grant.grantId); } catch (error) { second = error instanceof TenantDbError ? error.code : "unexpected"; }
        return ok({ delivery: grant.delivery, count: completed.downloadCount, second });
      }
      case "corrupt-artifact": await corruptArtifact(context, String(operation.artifact ?? "export")); return ok({ corrupted: true });
      case "erase": {
        const result = await lc.eraseTenant(context.tenantId, { actorRef: "sqlite2-tck", reason: "erase", inventory, ...(operation.scope === "data-subject" ? { scope: "data-subject", dataSubjectRef: String(operation.dataSubjectRef), subjectColumns: { items: "subject" } } : {}) }, `erase-${context.tenantId}${operation.scope === "data-subject" ? `-${String(operation.dataSubjectRef)}` : ""}`);
        return ok({ operation: result.operation.state, tenant: result.tenant.state, erasure: result.erasure.state, propagation: { primary: result.erasure.copyPropagation.primary?.state ?? null, exportArtifact: result.erasure.copyPropagation["export-artifact"]?.state ?? null } });
      }
      case "delete": {
        const result = await lc.deleteTenant(context.tenantId, "sqlite2-tck", "delete", `delete-${context.tenantId}`);
        return ok({ operation: result.operation.state, tenant: result.tenant.state });
      }
      case "purge-artifacts": {
        const result = await lc.purgeTenantArtifacts(context.tenantId, "sqlite2-tck", "purge", `purge-${context.tenantId}${operation.key === undefined ? "" : `-${String(operation.key)}`}`, true);
        return ok({ operation: result.operation.state });
      }
      case "seed-query-shared": await seedQueryTenant(context); return ok({ seeded: true });
      case "simulate-interrupted": {
        const tenant = await context.standalone.tenantDirectory.getTenantById(context.tenantId);
        const now = epochMillisecondsToTimestamp(Date.now());
        await context.standalone.tenantDirectory.createLifecycleOperation({ operationId: createUuidV7(), idempotencyKey: `interrupted-${tenant.tenantKey}`, tenantKey: tenant.tenantKey, kind: "archive", state: "running", checkpoint: {}, actorRef: "sqlite2-tck", reason: "simulated crash", createdAt: now, updatedAt: now, recordVersion: 1n } as never, `interrupted-${tenant.tenantKey}`);
        return ok({ simulated: true });
      }
      case "recover-interrupted": {
        const recovered = await lc.recoverInterruptedOperations();
        return ok({ count: recovered.length, states: recovered.map((item) => item.state), errorCodes: recovered.map((item) => item.errorCode ?? "") });
      }
      case "seed-query-types": await seedQueryTypes(context); return ok({ seeded: true });
      case "artifact-byte-scan": {
        const artifact = context.artifacts.get(String(operation.artifact ?? "export"))!;
        const payload = await decodeArtifactPayload(context, artifact);
        return ok({ contains: Buffer.from(payload).includes(Buffer.from(String(operation.text), "utf8")) });
      }
      case "logical-csv-proof": {
        const artifact = context.artifacts.get(String(operation.artifact ?? "export"))!;
        const archive = await decodeArtifactPayload(context, artifact);
        const parsed = validateTdbtar1Archive(archive);
        const member = parsed.entries.find((entry) => entry.name === "tables/000001.csv");
        if (member === undefined) throw new Error("logical CSV member missing");
        const tenant = await context.standalone.tenantDirectory.getTenantById(context.tenantId);
        const csv = new TextDecoder().decode(archive.subarray(member.dataOffset, member.dataOffset + member.byteLength)).replaceAll(tenant.tenantKey, "<tenant-key>").replaceAll("\r\n", "\n");
        return ok({ csv });
      }
      case "inspect-artifact-encryption": {
        const artifact = context.artifacts.get(String(operation.artifact ?? "export"))!;
        const object = await context.standalone.runtime.options.artifactTransport!.getArtifact(artifact.locator);
        const encryption = object.manifest.encryption;
        const wrapped = encryption === undefined ? new Uint8Array() : Uint8Array.from(Buffer.from(encryption.wrappedDataKey, "base64url"));
        return ok({ encrypted: encryption !== undefined, keyId: encryption?.keyId ?? null, tdkw1: new TextDecoder().decode(wrapped.subarray(0, 5)) === "TDKW1" });
      }
      case "restore": {
        const artifact = context.artifacts.get(String(operation.artifact ?? "archive"))!;
        const result = await lc.restoreArtifact({ kind: String(operation.kind) as never, artifactId: artifact.artifactId, tenantId: String(operation.tenantId ?? context.tenantId) as TenantId, actorRef: "sqlite2-tck", reason: "matrix" }, `matrix-${String(operation.kind)}-${artifact.artifactId}-${String(operation.tenantId ?? context.tenantId)}`);
        return ok({ operation: result.operation.state, tenant: result.tenant.state });
      }
      case "shard-check": {
        const tenantId = String(operation.tenantId ?? context.tenantId) as TenantId;
        const tenant = await context.standalone.tenantDirectory.getTenantById(tenantId);
        return ok({ shardMatches: tenant.shardId === computeVirtualShard(tenantId, 1024), shardId: tenant.shardId ?? null });
      }
      case "download-partial": {
        const artifact = context.artifacts.get(String(operation.artifact ?? "export"))!;
        const grant = await lc.createDownloadGrant(artifact.artifactId, { requesterRef: "requester", maxDownloads: 1 });
        const resolved = await lc.resolveDownloadGrant(grant.grantId);
        const iterator = resolved.stream[Symbol.asyncIterator]();
        await iterator.next();
        await iterator.return?.();
        const current = await context.standalone.tenantDirectory.getDownloadGrant(grant.grantId);
        return ok({ count: current.downloadCount });
      }
      case "attach-legal-hold": {
        const artifact = context.artifacts.get(String(operation.artifact ?? "export"))!;
        const now = Date.now(); const expired = operation.expired === true;
        const legalHoldId = createUuidV7();
        await context.standalone.tenantDirectory.putLegalHold({ legalHoldId, scope: "artifact", authorityRef: "authority", reason: "legal matrix", createdAt: epochMillisecondsToTimestamp(now), expiresAt: epochMillisecondsToTimestamp(now + (expired ? -1000 : 3600000)), state: "active", recordVersion: 1n } as never);
        const current = await context.standalone.tenantDirectory.getArtifactRecord(artifact.artifactId);
        await context.standalone.tenantDirectory.compareAndSwapArtifact(artifact.artifactId, current.recordVersion, { kind: "evidence-update", patch: { legalHoldId }, actorRef: "sqlite2-tck", reason: "attach legal hold" });
        context.legalHolds.set(String(operation.label ?? "hold"), legalHoldId);
        return ok({ attached: true });
      }
      case "expire-legal-hold": {
        const legalHoldId = context.legalHolds.get(String(operation.label ?? "hold"));
        if (legalHoldId === undefined) throw new Error("legal hold label is unavailable");
        const hold = await context.standalone.tenantDirectory.getLegalHold(legalHoldId);
        await context.standalone.tenantDirectory.putLegalHold({ ...hold, expiresAt: epochMillisecondsToTimestamp(Date.now() - 1000) } as never);
        return ok({ expired: true });
      }
      case "seed-artifact-page": {
        const template = context.artifacts.get(String(operation.artifact ?? "export"))!;
        const count = Number(operation.count ?? 501);
        const now = epochMillisecondsToTimestamp(Date.now());
        for (let index = 0; index < count; index += 1) {
          await context.standalone.tenantDirectory.putArtifactRecord({ ...template, artifactId: createUuidV7(), state: "available", createdAt: now, recordVersion: 1n } as never);
        }
        return ok({ seeded: count });
      }
      case "purged-artifact-count": return ok({ count: await purgedArtifactCount(context) });
      case "simulate-delete-crash": {
        const tenant = await context.standalone.tenantDirectory.getTenantById(context.tenantId);
        await context.standalone.tenantDirectory.compareAndSwapTenant(tenant.tenantKey, tenant.recordVersion, { kind: "state-transition", targetState: "deleting", actorRef: "sqlite2-tck", reason: "simulated delete crash" });
        const now = epochMillisecondsToTimestamp(Date.now());
        await context.standalone.tenantDirectory.createLifecycleOperation({ operationId: createUuidV7(), idempotencyKey: `delete-crash-${tenant.tenantKey}`, tenantKey: tenant.tenantKey, kind: "delete", state: "running", checkpoint: {}, actorRef: "sqlite2-tck", reason: "simulated delete crash", createdAt: now, updatedAt: now, recordVersion: 1n } as never, `delete-crash-${tenant.tenantKey}`);
        return ok({ simulated: true });
      }
      case "audit-scan": {
        for (const event of context.auditEvents) assertAuditEventPrivacy(event);
        return ok({ events: context.auditEvents.length > 0, privacyClean: true });
      }
      default: throw new TypeError(`unknown sqlite-2 operation ${String(operation.op)}`);
    }
  } catch (error) { return err(error); }
}

export async function runSqlite2Vector(vector: ConformanceVector): Promise<VectorOutcome> {
  const storageRoot = mkdtempSync(path.join(tmpdir(), "tenant-db-sqlite2-tck-"));
  const auditEvents: AuditEvent[] = [];
  const standalone = createStandaloneSqliteRuntime({ storageRoot, instanceId: "sqlite2-tck" as InstanceId, executionMode: "direct", keyProvider: new DeterministicKeyProvider(), auditSink: { append: async (event) => { auditEvents.push(event); } } });
  const context: Context = { standalone, tenantId: String(vector.setup.tenantId ?? "sqlite2-tck-tenant") as TenantId, storageRoot, artifacts: new Map(), auditEvents, legalHolds: new Map() };
  const operations = [];
  try {
    for (let i = 0; i < vector.operations.length; i++) {
      const actual = await execute(vector.operations[i]!, context);
      const expected = (vector.expected.results as TckResult[])[i]!;
      operations.push({ index: i, operation: String(vector.operations[i]!.op), status: eq(actual, expected) ? "pass" as const : "fail" as const, actual, expected });
    }
  } finally {
    await standalone.runtime.close().catch(() => undefined);
    rmSync(storageRoot, { recursive: true, force: true });
  }
  return { vectorId: vector.id, status: operations.every((o) => o.status === "pass") ? "pass" : "fail", operations };
}

export async function runSqlite2VectorDirectory(directory: string): Promise<MachineReadableTckReport> {
  const outcomes: VectorOutcome[] = [];
  for (const name of (await readdir(directory)).filter((n) => n.endsWith(".json")).sort()) {
    const parsed = parseJsonWithDuplicateDetection(await readFile(path.join(directory, name), "utf8"));
    for (const document of Array.isArray(parsed) ? parsed : [parsed]) outcomes.push(await runSqlite2Vector(document as unknown as ConformanceVector));
  }
  outcomes.sort((left, right) => left.vectorId.localeCompare(right.vectorId));
  const passed = outcomes.filter((o) => o.status === "pass").length;
  return { reportVersion: 1, phase: "sqlite-2", status: passed === outcomes.length ? "pass" : "fail", vectorCount: outcomes.length, passed, failed: outcomes.length - passed, skipped: 0, outcomes };
}
export function sqlite2MachineReadableReportJson(report: MachineReadableTckReport): string { return machineReadableReportJson(report); }
