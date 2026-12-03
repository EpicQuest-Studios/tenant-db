import { mkdtempSync, rmSync, openSync, closeSync, writeSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { readdir, readFile } from "node:fs/promises";
import { canonicalJson, parseJsonWithDuplicateDetection, type JsonObject, type JsonValue } from "../core/canonical-json.js";
import { TenantDbError } from "../core/errors.js";
import { createUuidV7, parseVirtualShardId, sqliteQueryDatabaseId, type InstanceId, type TenantId } from "../core/ids.js";
import { assertAuditEventPrivacy } from "../core/privacy.js";
import type { ArtifactRecord, AuditEvent, TenantDataInventory } from "../core/records.js";
import { epochMillisecondsToTimestamp } from "../core/timestamps.js";
import { createStandaloneSqliteRuntime } from "../controlplane/standalone-sqlite.js";
import { canonicalDatabaseFileSet, prepareCanonicalFileSet } from "../sqlite/path-safety.js";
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
}

const schemaSql = "CREATE TABLE items(id INTEGER PRIMARY KEY, tenant_key TEXT, v TEXT);";
const inventory: TenantDataInventory = { inventoryVersion: "sqlite2-inventory-v1", tables: [{ table: "items", tenantKeyColumn: "tenant_key", ownership: "tenant", includeInTenantExport: true, exportOrder: 1, eraseOrder: 1, foreignKeys: [] }] };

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
  const rt = context.standalone.runtime;
  const lc = lifecycle(context);
  try {
    switch (operation.op) {
      case "provision": await provision(context); return ok({ state: "active" });
      case "insert": await rt.withTenant(context.tenantId, async (db) => { await db.execute("INSERT INTO items(id,tenant_key,v) VALUES(?,?,?)", [1n, "local", String(operation.value ?? "mine")]); }); return ok({ inserted: true });
      case "archive": {
        const result = await lc.archiveTenant(context.tenantId, { actorRef: "sqlite2-tck", reason: "archive", method: operation.method === "vacuum-into" ? "vacuum-into" : "online-backup", encryptionKeyId: operation.encrypted === true ? "sqlite2-key" : undefined }, `archive-${context.tenantId}`);
        context.artifacts.set("archive", result.artifact!);
        return ok({ operation: result.operation.state, tenant: result.tenant.state, artifact: artifactSummary(result.artifact) });
      }
      case "export": {
        const tenant = await context.standalone.tenantDirectory.getTenantById(context.tenantId);
        const result = await lc.exportTenant(context.tenantId, { actorRef: "sqlite2-tck", reason: "export", method: operation.method === "vacuum-into" ? "vacuum-into" : "online-backup", ...(tenant.isolation === "sqlite-query" ? { inventory } : {}), encryptionKeyId: operation.encrypted === true ? "sqlite2-key" : undefined }, `export-${context.tenantId}`);
        context.artifacts.set("export", result.artifact!);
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
        return ok(await rt.withTenant(tenantId, async (db) => ({ rows: (await db.query<{ v: string }>("SELECT v FROM items ORDER BY id")).map((row) => row.v) })) as unknown as JsonValue);
      }
      case "download-grant": {
        const artifact = context.artifacts.get("export")!;
        const grant = await lc.createDownloadGrant(artifact.artifactId, { requesterRef: "requester", maxDownloads: 1 });
        const first = await lc.resolveDownloadGrant(grant.grantId);
        let second = "";
        try { await lc.resolveDownloadGrant(grant.grantId); } catch (error) { second = error instanceof TenantDbError ? error.code : "unexpected"; }
        return ok({ delivery: grant.delivery, count: first.grant.downloadCount, second });
      }
      case "corrupt-artifact": await corruptArtifact(context, String(operation.artifact ?? "export")); return ok({ corrupted: true });
      case "erase": {
        const result = await lc.eraseTenant(context.tenantId, { actorRef: "sqlite2-tck", reason: "erase", inventory }, `erase-${context.tenantId}`);
        return ok({ operation: result.operation.state, tenant: result.tenant.state, erasure: result.erasure.state });
      }
      case "delete": {
        const result = await lc.deleteTenant(context.tenantId, "sqlite2-tck", "delete", `delete-${context.tenantId}`);
        return ok({ operation: result.operation.state, tenant: result.tenant.state });
      }
      case "purge-artifacts": {
        const result = await lc.purgeTenantArtifacts(context.tenantId, "sqlite2-tck", "purge", `purge-${context.tenantId}`, true);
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
  const context: Context = { standalone, tenantId: String(vector.setup.tenantId ?? "sqlite2-tck-tenant") as TenantId, storageRoot, artifacts: new Map(), auditEvents };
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
