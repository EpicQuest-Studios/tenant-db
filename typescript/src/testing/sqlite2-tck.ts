import { mkdtempSync, rmSync, openSync, closeSync, writeSync, statSync, readFileSync, readdirSync, writeFileSync, utimesSync } from "node:fs";
import { tmpdir } from "node:os";
import { createHash } from "node:crypto";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { readdir, readFile } from "node:fs/promises";
import { canonicalJson, parseJsonWithDuplicateDetection, type JsonObject, type JsonValue } from "../core/canonical-json.js";
import { TenantDbError } from "../core/errors.js";
import { computeVirtualShard, createUuidV7, parseDatabaseId, parseTenantKey, parseVirtualShardId, sqliteQueryDatabaseId, type InstanceId, type TenantId } from "../core/ids.js";
import { assertAuditEventPrivacy } from "../core/privacy.js";
import type { ArtifactRecord, AuditEvent, TenantArtifactManifest, TenantArtifactManifestHeader, TenantDataInventory } from "../core/records.js";
import { epochMillisecondsToTimestamp } from "../core/timestamps.js";
import { createStandaloneSqliteRuntime } from "../controlplane/standalone-sqlite.js";
import { canonicalDatabaseFileSet, prepareCanonicalFileSet } from "../sqlite/path-safety.js";
import { NodeSqliteAdapter } from "../sqlite/adapter.js";
import { SqliteArtifactFactory } from "../sqlite/artifact-factory.js";
import { validateTdbtar1Archive } from "../core/tdbtar1.js";
import { encodeTdba1Envelope } from "../core/tdba1.js";
import { DeterministicKeyProvider } from "../transfer/key-provider.js";
import { SqliteCrashFault } from "../sqlite/crash-fault.js";
import { machineReadableReportJson, type ConformanceVector, type MachineReadableTckReport, type TckResult, type VectorOutcome } from "./tck-runner.js";

function ok(value: JsonValue): TckResult { return { status: "ok", value }; }
function err(error: unknown): TckResult { return error instanceof SqliteCrashFault ? ok({ crashed: true }) : { status: "error", error: error instanceof TenantDbError ? { code: error.code } : { kind: "unexpected-error" } }; }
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
const multiInventory: TenantDataInventory = { inventoryVersion: "sqlite2-multi-inventory-v1", tables: [
  { table: "items", tenantKeyColumn: "tenant_key", ownership: "tenant", includeInTenantExport: true, exportOrder: 1, eraseOrder: 1, foreignKeys: [] },
  { table: "items_shadow", tenantKeyColumn: "tenant_key", ownership: "tenant", includeInTenantExport: true, exportOrder: 2, eraseOrder: 2, foreignKeys: [] },
] };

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

type PatchRestore = () => void;
type UnknownAsyncMethod = (...args: never[]) => Promise<unknown>;

function patchAsyncMethod(object: object, key: string, wrapper: (original: UnknownAsyncMethod) => UnknownAsyncMethod): PatchRestore {
  const target = object as unknown as Record<string, unknown>;
  const originalValue = target[key];
  if (typeof originalValue !== "function") throw new TypeError(`cannot patch non-function member ${key}`);
  const original = (originalValue as UnknownAsyncMethod).bind(object) as UnknownAsyncMethod;
  target[key] = wrapper(original);
  return () => { target[key] = originalValue; };
}

function crashOnce(point: string): () => never {
  let fired = false;
  return () => {
    if (fired) throw new Error(`crash point ${point} matched more than once`);
    fired = true;
    throw new SqliteCrashFault(point);
  };
}

function afterPatch(object: object, key: string, predicate: (args: readonly unknown[], result: unknown) => boolean, fire: () => never): PatchRestore {
  return patchAsyncMethod(object, key, (original) => async (...args) => {
    const result = await original(...args);
    if (predicate(args, result)) fire();
    return result;
  });
}

function beforePatch(object: object, key: string, predicate: (args: readonly unknown[]) => boolean, fire: () => never): PatchRestore {
  return patchAsyncMethod(object, key, (original) => async (...args) => {
    if (predicate(args)) fire();
    return await original(...args);
  });
}

async function expectCrash(promise: Promise<unknown>): Promise<void> {
  try { await promise; } catch (error) { if (error instanceof SqliteCrashFault) return; throw error }
  throw new Error("armed crash fault did not fire");
}

function transitionTarget(args: readonly unknown[]): unknown {
  return (args[2] as { targetState?: unknown } | undefined)?.targetState;
}

function transitionPatchText(args: readonly unknown[]): string {
  return JSON.stringify((args[2] as { patch?: unknown } | undefined)?.patch ?? {}, (_key, value: unknown) => typeof value === "bigint" ? value.toString() : value) ?? "";
}
async function corruptArtifact(context: Context, label: string): Promise<void> {
  const artifact = context.artifacts.get(label);
  if (artifact === undefined) throw new Error("artifact label is unavailable");
  if (artifact.locator.uri === undefined) throw new TypeError("local artifact locator URI is missing");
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

async function seedQueryShadow(context: Context): Promise<void> {
  const databaseId = sqliteQueryDatabaseId(0);
  const shardId = parseVirtualShardId(0);
  const tenant = await context.standalone.tenantDirectory.getTenantById(context.tenantId);
  const paths = canonicalDatabaseFileSet(context.storageRoot, databaseId, shardId);
  const db = new NodeSqliteAdapter().open(paths.databasePath);
  try {
    db.exec("PRAGMA busy_timeout=5000");
    db.exec("CREATE TABLE items_shadow(id INTEGER PRIMARY KEY, tenant_key TEXT, v TEXT)");
    db.prepare("INSERT INTO items_shadow(id,tenant_key,v) VALUES(?,?,?)").run(...([1n, tenant.tenantKey, "base-shadow"] as never[]));
    db.prepare("INSERT INTO items_shadow(id,tenant_key,v) VALUES(?,?,?)").run(...([2n, "other-tenant", "other-shadow"] as never[]));
  } finally { db.close(); }
}

function restorePatches(patches: readonly PatchRestore[]): void {
  for (const restore of [...patches].reverse()) restore();
}

function probeResult(extra: Record<string, unknown>): TckResult {
  return ok({ converged: true, crashed: true, ...extra } as unknown as JsonValue);
}

async function restartAfterInjectedCrash(context: Context): Promise<void> {
  await context.standalone.runtime.close().catch(() => undefined);
  context.standalone = createStandaloneSqliteRuntime({
    storageRoot: context.storageRoot,
    instanceId: "sqlite2-tck" as InstanceId,
    executionMode: "direct",
    keyProvider: new DeterministicKeyProvider(),
    auditSink: { append: async (event) => { context.auditEvents.push(event); } },
  });
  await context.standalone.runtime.start();
}

async function crashLifecycleProbe(operation: JsonObject, context: Context): Promise<TckResult> {
  const kind = String(operation.lifecycle ?? "");
  const window = String(operation.window ?? "");
  const rt = context.standalone.runtime;
  const lc = lifecycle(context);
  const directory = context.standalone.tenantDirectory;
  const ownership = context.standalone.ownershipStore;
  const key = `crash-${kind}-${window}-${context.tenantId}`;
  const fire = crashOnce(`${kind}:${window}`);
  const patches: PatchRestore[] = [];

  if (kind === "provision") {
    if (window === "after-tenant-catalog") patches.push(afterPatch(directory, "createTenant", () => true, fire));
    else if (window === "after-operation-catalog") patches.push(afterPatch(directory, "createLifecycleOperation", (args) => (args[0] as { kind?: unknown }).kind === "provision", fire));
    else if (window === "pre-placement-catalog") patches.push(beforePatch(ownership, "createPlacement", () => true, fire));
    else if (window === "after-placement-catalog") patches.push(afterPatch(ownership, "createPlacement", () => true, fire));
    else if (window === "pre-publication") patches.push(afterPatch(rt.handles, "evict", (args) => args[1] === "provision-publish", fire));
    else if (window === "post-publication-placement-active") patches.push(afterPatch(ownership, "compareAndSwapPlacement", (args) => transitionTarget(args) === "active", fire));
    else throw new Error(`unknown provision crash window ${window}`);
    const request = { tenantId: context.tenantId, actorRef: "sqlite2-tck", reason: "crash probe", targetSchemaVersion: 1n, desiredSchemaSql: schemaSql };
    try { await expectCrash(rt.provisionTenant(request, key)); } finally { restorePatches(patches); }
    await restartAfterInjectedCrash(context);
    const restarted = context.standalone;
    const interruptedTenant = await restarted.tenantDirectory.getTenantById(context.tenantId);
    if (interruptedTenant.state !== "provisioning") throw new Error("provision crash did not leave the tenant in provisioning state");
    if (window !== "after-tenant-catalog") {
      const operations = await restarted.tenantDirectory.listLifecycleOperations({ tenantKey: interruptedTenant.tenantKey }, { limit: 500 });
      if (!operations.items.some((entry) => entry.idempotencyKey === key && entry.state === "running")) throw new Error("provision crash did not leave a running durable operation");
    }
    const retried = await restarted.runtime.provisionTenant(request, key);
    return probeResult({ operation: retried.operation.state, placement: retried.placement.state, tenant: retried.tenant.state });
  }

  const tenant0 = await directory.getTenantById(context.tenantId);

  if (kind === "delete") {
    if (window === "pre-quarantine") patches.push(afterPatch(rt.handles, "fence", (args) => args[1] === "tenant-delete", fire));
    else if (window === "post-quarantine-pre-catalog") patches.push(beforePatch(directory, "compareAndSwapTenant", (args) => transitionTarget(args) === "deleted", fire));
    else if (window === "post-catalog") patches.push(afterPatch(directory, "compareAndSwapTenant", (args) => transitionTarget(args) === "deleted", fire));
    else throw new Error(`unknown delete crash window ${window}`);
    try { await expectCrash(lc.deleteTenant(context.tenantId, "sqlite2-tck", "crash probe", key)); } finally { restorePatches(patches); }
    await restartAfterInjectedCrash(context);
    const recovered = await lifecycle(context).recoverInterruptedOperations();
    const tenant = await context.standalone.tenantDirectory.getTenantByKey(tenant0.tenantKey);
    return probeResult({ operation: "recovered", recovered: recovered.length === 0 ? 0 : 1, recoveryStates: [...new Set(recovered.map((entry) => entry.state))], tenant: tenant.state });
  }

  if (kind === "archive") {
    if (window === "pre-artifact-catalog") patches.push(beforePatch(directory, "putArtifactRecord", (args) => (args[0] as ArtifactRecord).purpose === "archive", fire));
    else if (window === "post-artifact-catalog") patches.push(afterPatch(directory, "putArtifactRecord", (args) => (args[0] as ArtifactRecord).purpose === "archive", fire));
    else if (window === "post-artifact-checkpoint") patches.push(afterPatch(directory, "compareAndSwapLifecycleOperation", (args) => transitionPatchText(args).includes('"artifactId"'), fire));
    else throw new Error(`unknown archive crash window ${window}`);
    try { await expectCrash(lc.archiveTenant(context.tenantId, { actorRef: "sqlite2-tck", reason: "crash probe" }, key)); } finally { restorePatches(patches); }
    await restartAfterInjectedCrash(context);
    const recoveredLifecycle = lifecycle(context);
    const recovered = await recoveredLifecycle.recoverInterruptedOperations();
    let retried = "not-needed";
    if (recovered.some((entry) => entry.state === "failed")) retried = (await recoveredLifecycle.archiveTenant(context.tenantId, { actorRef: "sqlite2-tck", reason: "crash probe retry" }, key)).operation.state;
    const tenant = await context.standalone.tenantDirectory.getTenantByKey(tenant0.tenantKey);
    return probeResult({ recovered: recovered.length, recoveryStates: recovered.map((entry) => entry.state), retried, tenant: tenant.state });
  }

  if (kind === "restore") {
    const artifact = context.artifacts.get(String(operation.artifact ?? "archive"));
    if (artifact === undefined) throw new Error("restore crash probe requires an archive artifact");
    if (window === "pre-ownership-transition") patches.push(beforePatch(ownership, "compareAndSwapPlacement", (args) => transitionTarget(args) === "restoring", fire));
    else if (window === "post-ownership-pre-publication") patches.push(afterPatch(ownership, "compareAndSwapPlacement", (args) => transitionTarget(args) === "restoring", fire));
    else if (window === "post-publication-pre-placement-active") patches.push(afterPatch(directory, "compareAndSwapLifecycleOperation", (args) => transitionPatchText(args).includes('"publicationCommitted":true'), fire));
    else if (window === "post-placement-pre-tenant-catalog") patches.push(afterPatch(ownership, "compareAndSwapPlacement", (args) => transitionTarget(args) === "active" && transitionPatchText(args).includes("restore-verified"), fire));
    else throw new Error(`unknown restore crash window ${window}`);
    const request = { kind: "same-owner-repair" as const, artifactId: artifact.artifactId, tenantId: context.tenantId, actorRef: "sqlite2-tck", reason: "crash probe" };
    try { await expectCrash(lc.restoreArtifact(request, key)); } finally { restorePatches(patches); }
    await restartAfterInjectedCrash(context);
    const recoveredLifecycle = lifecycle(context);
    const recovered = await recoveredLifecycle.recoverInterruptedOperations();
    let retried = "not-needed";
    if (recovered.some((entry) => entry.state === "failed")) retried = (await recoveredLifecycle.restoreArtifact(request, key)).operation.state;
    const tenant = await context.standalone.tenantDirectory.getTenantByKey(tenant0.tenantKey);
    const placement = tenant.databaseId === undefined ? undefined : await context.standalone.ownershipStore.resolvePlacement(tenant.databaseId);
    return probeResult({ placement: placement?.state ?? "absent", recovered: recovered.length, recoveryStates: recovered.map((entry) => entry.state), retried, tenant: tenant.state });
  }

  if (kind === "erasure") {
    const transport = rt.options.artifactTransport;
    if (transport === undefined) throw new Error("artifact transport is unavailable");
    if (window === "pre-tombstone") patches.push(beforePatch(directory, "putErasureRecord", () => true, fire));
    else if (window === "post-tombstone-pre-destructive") patches.push(afterPatch(directory, "putErasureRecord", () => true, fire));
    else if (window === "post-primary-pre-artifact-propagation") patches.push(beforePatch(transport, "deleteArtifact", () => true, fire));
    else throw new Error(`unknown erasure crash window ${window}`);
    const request = { actorRef: "sqlite2-tck", reason: "crash probe", inventory };
    try { await expectCrash(lc.eraseTenant(context.tenantId, request, key)); } finally { restorePatches(patches); }
    await restartAfterInjectedCrash(context);
    const restartedDirectory = context.standalone.tenantDirectory;
    const erasures = await restartedDirectory.listErasureTombstones({ tenantKey: tenant0.tenantKey }, { limit: 500 });
    const operations = await restartedDirectory.listLifecycleOperations({ tenantKey: tenant0.tenantKey }, { limit: 500 });
    const tombstoneExpected = window !== "pre-tombstone";
    if (erasures.items.some((entry) => entry.state === "deleting") !== tombstoneExpected || !operations.items.some((entry) => entry.idempotencyKey === key && entry.state === "running")) throw new Error("erasure crash did not leave the expected tombstone and running operation state");
    const recoveredLifecycle = lifecycle(context);
    const recovered = await recoveredLifecycle.recoverInterruptedOperations();
    const retried = await recoveredLifecycle.eraseTenant(context.tenantId, request, key);
    return probeResult({ erasure: retried.erasure.state, operation: retried.operation.state, recovered: recovered.length, recoveryStates: recovered.map((entry) => entry.state), retried: retried.operation.state, tenant: retried.tenant.state });
  }

  throw new Error(`unknown crash lifecycle ${kind}`);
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
        const selectedInventory = operation.inventory === "types" ? typeInventory : operation.inventory === "multi" ? multiInventory : inventory;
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
      case "live-handle-restore-proof": {
        const artifact = context.artifacts.get(String(operation.artifact ?? "archive"))!;
        const tenantBefore = await context.standalone.tenantDirectory.getTenantById(context.tenantId);
        if (tenantBefore.databaseId === undefined) throw new Error("tenant database is absent");
        const databaseId = tenantBefore.databaseId;
        let generationBefore: bigint | undefined;
        let restored: Awaited<ReturnType<typeof lc.restoreArtifact>> | undefined;
        await rt.withTenant(context.tenantId, async (db) => {
          generationBefore = rt.handles.generation(databaseId);
          await db.query("SELECT COUNT(*) FROM items");
          restored = await lc.restoreArtifact({ kind: "same-owner-repair", artifactId: artifact.artifactId, tenantId: context.tenantId, actorRef: "sqlite2-tck", reason: "live handle restore proof", desiredSchemaSql: `${schemaSql}CREATE TABLE restored_extra(id INTEGER PRIMARY KEY);`, targetSchemaVersion: 2n }, `live-restore-${context.tenantId}`);
        });
        if (restored === undefined) throw new Error("restore did not execute");
        const tenantAfter = await context.standalone.tenantDirectory.getTenantById(context.tenantId);
        const observed = await rt.withTenant(context.tenantId, async (db) => ({
          objects: (await db.query<{ name: string }>("SELECT name FROM sqlite_master WHERE type='table' AND name IN ('items','restored_extra') ORDER BY name")).map((row) => row.name),
          rows: (await db.query<{ v: string }>("SELECT v FROM items ORDER BY id")).map((row) => row.v),
        }));
        const placement = await context.standalone.ownershipStore.resolvePlacement(databaseId);
        return ok({ converged: true, generationChanged: generationBefore !== undefined && rt.handles.generation(databaseId) !== generationBefore, objects: observed.objects, operation: restored.operation.state, placementDataReadiness: placement.dataReadiness, rows: observed.rows, tenant: tenantAfter.state } as unknown as JsonValue);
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
        const propagation: Record<string, unknown> = { primary: result.erasure.copyPropagation.primary?.state ?? null, exportArtifact: result.erasure.copyPropagation["export-artifact"]?.state ?? null };
        if (operation.propagationProof === true) {
          const objectVersion = result.erasure.copyPropagation["object-version"];
          propagation.objectVersion = objectVersion?.state ?? null;
          propagation.objectVersionEvidence = objectVersion?.evidenceRef?.startsWith("legal-hold:") ?? false;
          propagation.objectVersionRetentionExceptionExpires = objectVersion?.retentionExceptionExpiresAt !== undefined;
        }
        return ok({ operation: result.operation.state, tenant: result.tenant.state, erasure: result.erasure.state, propagation } as unknown as JsonValue);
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
      case "crash-recovery-probe": return await crashLifecycleProbe(operation, context);
      case "recover-interrupted": {
        const recovered = await lc.recoverInterruptedOperations();
        return ok({ count: recovered.length, states: recovered.map((item) => item.state), errorCodes: recovered.map((item) => item.errorCode ?? "") });
      }
      case "seed-query-types": await seedQueryTypes(context); return ok({ seeded: true });
      case "seed-query-multi-shadow": await seedQueryShadow(context); return ok({ seeded: true });
      case "multi-table-snapshot-proof": {
        const artifactLabel = String(operation.artifact ?? "export");
        let injected = false;
        if (!context.artifacts.has(artifactLabel)) {
          const tenant = await context.standalone.tenantDirectory.getTenantById(context.tenantId);
          const backend = rt.backend as unknown as { invoke: (request: never) => Promise<unknown> };
          const originalInvoke = backend.invoke.bind(rt.backend) as (request: never) => Promise<unknown>;
          backend.invoke = (async (request: unknown) => {
            const typed = request as { kind?: string; sql?: string; params?: readonly unknown[] };
            if (!injected && typed.kind === "query" && typed.sql?.includes("sqlite_master") === true && typed.params?.[0] === "items_shadow") {
              const paths = canonicalDatabaseFileSet(context.storageRoot, sqliteQueryDatabaseId(0), parseVirtualShardId(0));
              const writer = new NodeSqliteAdapter().open(paths.databasePath);
              try {
                writer.exec("PRAGMA busy_timeout=5000");
                writer.prepare("INSERT INTO items_shadow(id,tenant_key,v) VALUES(?,?,?)").run(...([99n, tenant.tenantKey, "late-shadow"] as never[]));
              } finally { writer.close(); }
              injected = true;
            }
            return await originalInvoke(request as never);
          }) as typeof backend.invoke;
          let exported;
          try {
            exported = await lc.exportTenant(context.tenantId, { actorRef: "sqlite2-tck", reason: "multi table snapshot proof", inventory: multiInventory }, `multi-snapshot-${context.tenantId}`);
          } finally { backend.invoke = originalInvoke as typeof backend.invoke; }
          context.artifacts.set(artifactLabel, exported.artifact!);
        }
        const artifact = context.artifacts.get(artifactLabel)!;
        const archive = await decodeArtifactPayload(context, artifact);
        const parsed = validateTdbtar1Archive(archive);
        const bytes = (name: string): Uint8Array => {
          const entry = parsed.entries.find((item) => item.name === name);
          if (entry === undefined) throw new Error(`logical member ${name} is missing`);
          return archive.subarray(entry.dataOffset, entry.dataOffset + entry.byteLength);
        };
        const manifestEntry = parsed.entries.find((entry) => entry.name === "manifest.json");
        if (manifestEntry === undefined) throw new Error("logical export manifest is missing");
        const manifest = JSON.parse(new TextDecoder().decode(bytes("manifest.json"))) as { tables?: Array<{ table?: unknown; member?: unknown; rowCount?: unknown; sha256?: unknown }> };
        const shadow = new TextDecoder().decode(bytes("tables/000002.csv"));
        const shadowRowCount = manifest.tables?.find((table) => table.table === "items_shadow")?.rowCount;
        const rawSha = (manifest.tables ?? []).every((table) => typeof table.sha256 === "string" && createHash("sha256").update(bytes(String(table.member))).digest("hex") === table.sha256);
        const lateExcluded = !shadow.includes("late-shadow");
        return ok({ baseIncluded: shadow.includes("base-shadow"), injected, lateExcluded, members: (manifest.tables ?? []).length, rawMemberSha256: rawSha, rowCountNumber: typeof shadowRowCount === "number", shadowRowCount, singleSnapshot: lateExcluded } as unknown as JsonValue);
      }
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
      case "logical-manifest-proof": {
        const artifact = context.artifacts.get(String(operation.artifact ?? "export"))!;
        const archive = await decodeArtifactPayload(context, artifact);
        const parsed = validateTdbtar1Archive(archive);
        const manifestEntry = parsed.entries.find((entry) => entry.name === "manifest.json");
        if (manifestEntry === undefined) throw new Error("logical export manifest is missing");
        const manifest = JSON.parse(new TextDecoder().decode(archive.subarray(manifestEntry.dataOffset, manifestEntry.dataOffset + manifestEntry.byteLength))) as { tables?: Array<{ rowCount?: unknown; sha256?: unknown; member?: unknown }> };
        const rowCountNumber = (manifest.tables ?? []).every((table) => typeof table.rowCount === "number" && Number.isSafeInteger(table.rowCount) && table.rowCount >= 0);
        const rawMemberSha256 = (manifest.tables ?? []).every((table) => {
          const member = parsed.entries.find((entry) => entry.name === table.member);
          return member !== undefined && typeof table.sha256 === "string" && createHash("sha256").update(archive.subarray(member.dataOffset, member.dataOffset + member.byteLength)).digest("hex") === table.sha256;
        });
        return ok({ members: (manifest.tables ?? []).length, rawMemberSha256, rowCountNumber });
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
      case "concurrent-staging-cleanup-proof": {
        const transport = rt.options.artifactTransport as (NonNullable<typeof rt.options.artifactTransport> & { purgeIncompleteArtifacts?: (nowMilliseconds?: number, maxAgeMilliseconds?: number) => number }) | undefined;
        if (transport === undefined || typeof transport.purgeIncompleteArtifacts !== "function") throw new Error("artifact transport staging cleanup is unavailable");
        const artifactId = createUuidV7();
        const payload = new TextEncoder().encode("concurrent staging payload");
        const payloadSha256 = createHash("sha256").update(payload).digest("hex");
        const header: TenantArtifactManifestHeader = {
          formatVersion: 1, envelope: "tdba1", artifactId, purpose: "backup", artifactKind: "sqlite-database-image", engine: "sqlite", isolation: "sqlite-database",
          tenantKey: parseTenantKey(createUuidV7()), databaseId: parseDatabaseId(`dbt-${createUuidV7().replaceAll("-", "")}`), coverage: "consistent-snapshot", payloadMediaType: "application/vnd.sqlite3",
          compression: "none", payloadByteLength: BigInt(payload.length), payloadSha256, createdAt: epochMillisecondsToTimestamp(Date.now()),
        };
        const encoded = encodeTdba1Envelope(header, payload);
        const manifest: TenantArtifactManifest = { ...header, storedByteLength: encoded.storedByteLength, storedSha256: encoded.storedSha256 };
        let release!: () => void;
        let started!: () => void;
        const gate = new Promise<void>((resolve) => { release = resolve; });
        const firstChunk = new Promise<void>((resolve) => { started = resolve; });
        async function* chunks(): AsyncIterable<Uint8Array> {
          yield encoded.bytes.subarray(0, 1);
          started();
          await gate;
          yield encoded.bytes.subarray(1);
        }
        const publish = transport.putArtifact(manifest, chunks());
        await firstChunk;
        const root = (transport as unknown as { root: string }).root;
        const stagingDirectory = path.join(root, "staging");
        let activeName = "";
        for (let attempt = 0; attempt < 100 && activeName === ""; attempt += 1) {
          activeName = readdirSync(stagingDirectory).find((name) => name.startsWith(`.${artifactId}.`)) ?? "";
          if (activeName === "") await new Promise<void>((resolve) => setTimeout(resolve, 2));
        }
        if (activeName === "") throw new Error("active artifact staging file was not observed");
        const orphanName = `.${createUuidV7()}.${createUuidV7()}.tdba`;
        const orphanPath = path.join(stagingDirectory, orphanName);
        writeFileSync(orphanPath, new Uint8Array([1]), { mode: 0o600 });
        const old = new Date(Date.now() - 3_600_000);
        utimesSync(orphanPath, old, old);
        const purged = transport.purgeIncompleteArtifacts!(Date.now(), 3_600_000);
        const activePreserved = readdirSync(stagingDirectory).includes(activeName);
        const orphanPurged = !readdirSync(stagingDirectory).includes(orphanName);
        release();
        const locator = await publish;
        const verification = await transport.verifyArtifact(locator, manifest);
        return ok({ activePreserved, orphanPurged, published: true, purged, valid: verification.valid });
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
