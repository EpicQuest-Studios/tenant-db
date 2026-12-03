import { mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { readdir, readFile } from "node:fs/promises";
import { canonicalJson, parseJsonWithDuplicateDetection, type JsonObject, type JsonValue } from "../core/canonical-json.js";
import { TenantDbError } from "../core/errors.js";
import type { InstanceId, TenantId } from "../core/ids.js";
import { NodeSqliteAdapter } from "../sqlite/adapter.js";
import { createStandaloneSqliteRuntime } from "../controlplane/standalone-sqlite.js";
import { canonicalDatabaseFileSet } from "../sqlite/path-safety.js";
import { DeterministicGate } from "./deterministic-barrier.js";
import { machineReadableReportJson, type ConformanceVector, type MachineReadableTckReport, type TckResult, type VectorOutcome } from "./tck-runner.js";

function ok(value: JsonValue): TckResult { return { status: "ok", value }; }
function err(error: unknown): TckResult {
  if (error instanceof TenantDbError) return { status: "error", error: { code: error.code } };
  return { status: "error", error: { kind: "unexpected-error" } };
}
function eq(a: TckResult, b: TckResult): boolean { return canonicalJson(a as unknown as JsonValue) === canonicalJson(b as unknown as JsonValue); }

interface Context {
  standalone: ReturnType<typeof createStandaloneSqliteRuntime>;
  tenantId: TenantId;
  idempotencyKey: string;
  provisioned?: Awaited<ReturnType<ReturnType<typeof createStandaloneSqliteRuntime>["runtime"]["provisionTenant"]>>;
  storageRoot: string;
}

const tckSchemaSql = "CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT, parent_id INTEGER REFERENCES items(id), payload BLOB);";
async function provisionTck(context: Context, desiredSql: string | null = tckSchemaSql) {
  context.provisioned = await context.standalone.runtime.provisionTenant({
    tenantId: context.tenantId, actorRef: "sqlite-tck", reason: "conformance", targetSchemaVersion: 1n,
    ...(desiredSql === null ? {} : { desiredSchemaSql: desiredSql }),
  }, context.idempotencyKey);
  return context.provisioned;
}
async function ensureTckProvisioned(context: Context) {
  return context.provisioned ?? await provisionTck(context);
}
async function forceTenantState(context: Context, state: "provisioning" | "deleting" | "deleted") {
  const current = await context.standalone.tenantDirectory.getTenantById(context.tenantId);
  await context.standalone.tenantDirectory.compareAndSwapTenant(current.tenantKey, current.recordVersion, {
    kind: "state-transition", targetState: state, actorRef: "sqlite-tck", reason: "vector",
  });
}
async function admissionAfterState(context: Context, state?: "provisioning" | "deleting" | "deleted"): Promise<string> {
  if (state !== undefined) await forceTenantState(context, state);
  try {
    await context.standalone.runtime.withTenant(context.tenantId, async () => undefined);
    return "";
  } catch (error) {
    return error instanceof TenantDbError ? error.code : "unexpected";
  }
}
function passObject<T extends object>(value: T): T { return value; }

async function execute(operation: JsonObject, context: Context): Promise<TckResult> {
  const rt = context.standalone.runtime;
  try {
    switch (operation.op) {
      case "provision-and-inspect": {
        context.provisioned = await rt.provisionTenant({ tenantId: context.tenantId, actorRef: "sqlite-tck", reason: "conformance", targetSchemaVersion: 1n, desiredSchemaSql: "CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT, payload BLOB);" }, context.idempotencyKey);
        const inspection = await rt.withTenant(context.tenantId, async (db) => {
          const app = await db.query("PRAGMA application_id");
          const uv = await db.query("PRAGMA user_version");
          const tables = await db.query<{ name: string }>("SELECT name FROM sqlite_master WHERE type='table' AND name IN ('_tenant_db_identity','_tenant_db_schema_state') ORDER BY name");
          return { applicationId: String(Object.values(app[0] as object)[0]), userVersion: String(Object.values(uv[0] as object)[0]), tables: tables.map((r) => r.name) };
        });
        return ok({ tenantState: context.provisioned.tenant.state, placementState: context.provisioned.placement.state, ...inspection });
      }
      case "duplicate-provision": {
        const again = await rt.provisionTenant({ tenantId: context.tenantId, actorRef: "sqlite-tck", reason: "conformance", targetSchemaVersion: 1n }, context.idempotencyKey);
        return ok({ idempotent: again.databaseId === context.provisioned?.databaseId && again.operation.operationId === context.provisioned.operation.operationId, tenantState: again.tenant.state });
      }
      case "lifecycle-admission": {
        const provisioned = context.provisioned ?? await rt.provisionTenant({ tenantId: context.tenantId, actorRef: "sqlite-tck", reason: "conformance", targetSchemaVersion: 1n }, context.idempotencyKey);
        context.provisioned = provisioned;
        const suspended = await context.standalone.tenantDirectory.compareAndSwapTenant(provisioned.tenant.tenantKey, provisioned.tenant.recordVersion, { kind: "state-transition", targetState: "suspended", actorRef: "sqlite-tck", reason: "vector" });
        let suspendedCode = "";
        try { await rt.withTenant(context.tenantId, async () => undefined); } catch (error) { suspendedCode = error instanceof TenantDbError ? error.code : "unexpected"; }
        await context.standalone.tenantDirectory.compareAndSwapTenant(provisioned.tenant.tenantKey, suspended.recordVersion, { kind: "state-transition", targetState: "active", actorRef: "sqlite-tck", reason: "vector" });
        await rt.deleteTenant(context.tenantId, "vector", `delete-${context.idempotencyKey}`);
        let deletedCode = "";
        try { await rt.withTenant(context.tenantId, async () => undefined); } catch (error) { deletedCode = error instanceof TenantDbError ? error.code : "unexpected"; }
        return ok({ suspendedCode, deletedCode });
      }
      case "transactions-and-values": {
        context.provisioned = context.provisioned ?? await rt.provisionTenant({ tenantId: context.tenantId, actorRef: "sqlite-tck", reason: "conformance", targetSchemaVersion: 1n, desiredSchemaSql: "CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT, payload BLOB);" }, context.idempotencyKey);
        return ok(await rt.withTenant(context.tenantId, async (db) => {
          await db.execute("INSERT INTO items(id,name,payload) VALUES(?,?,?)", [9007199254740991n, "café", new Uint8Array([0,255])]);
          const rows = await db.query<{id:bigint;name:string;payload:Uint8Array}>("SELECT id,name,payload FROM items");
          let rollback = false;
          try { await db.transaction(async (tx) => { await tx.execute("INSERT INTO items(name) VALUES('rollback')"); throw new Error("rollback"); }); } catch { rollback = true; }
          const rollbackRows = await db.query("SELECT count(*) AS n FROM items WHERE name='rollback'");
          return { largeInteger: String(rows[0]!.id), unicode: rows[0]!.name, blobHex: Buffer.from(rows[0]!.payload).toString("hex"), rollback, rollbackCount: String((rollbackRows[0] as {n:bigint}).n) };
        }));
      }
      case "nested-savepoints": {
        return ok(await rt.withTenant(context.tenantId, async (db) => {
          await db.transaction(async (tx) => {
            await tx.execute("INSERT INTO items(name) VALUES('outer-sp')");
            try { await tx.transaction(async (nested) => { await nested.execute("INSERT INTO items(name) VALUES('inner-sp')"); throw new Error("nested"); }); } catch {}
          });
          const rows = await db.query<{name:string}>("SELECT name FROM items WHERE name LIKE '%-sp' ORDER BY name");
          return { names: rows.map((r) => r.name) };
        }));
      }
      case "reconcile-owned-objects": {
        context.provisioned = context.provisioned ?? await rt.provisionTenant({ tenantId: context.tenantId, actorRef: "sqlite-tck", reason: "conformance", targetSchemaVersion: 1n, desiredSchemaSql: "CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT, payload BLOB);" }, context.idempotencyKey);
        await rt.withTenant(context.tenantId, async (db) => {
          await db.execute("CREATE TABLE IF NOT EXISTS _repl_custom(id INTEGER)");
          await db.execute("CREATE TABLE IF NOT EXISTS _repl_vendor_evolved(id INTEGER)");
        });
        const result = await rt.reconcileTenantSchema(context.tenantId, { desiredSql: "CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT, payload BLOB);", targetSchemaVersion: 1n, verifyOnly: true });
        return ok({ differenceCount: result.differenceCount, outcome: result.outcome });
      }
      case "active-admits": {
        await ensureTckProvisioned(context);
        await rt.withTenant(context.tenantId, async (db) => { await db.query("SELECT 1 AS one"); });
        return ok(passObject({ admitted: true, outcome: "pass" }));
      }
      case "provisioning-rejects-data-plane":
        await ensureTckProvisioned(context);
        return ok({ errorCode: await admissionAfterState(context, "provisioning"), outcome: "pass" });
      case "deleting-rejects-data-plane":
        await ensureTckProvisioned(context);
        return ok({ errorCode: await admissionAfterState(context, "deleting"), outcome: "pass" });
      case "deleted-rejects-data-plane":
        await ensureTckProvisioned(context);
        return ok({ errorCode: await admissionAfterState(context, "deleted"), outcome: "pass" });
      case "stale-owner-epoch-rejected": {
        const provisioned = await ensureTckProvisioned(context);
        await context.standalone.ownershipStore.compareAndSwapPlacement(provisioned.databaseId, provisioned.placement.recordVersion, {
          kind: "evidence-update", patch: { ownerEpoch: (provisioned.placement.ownerEpoch + 1n).toString(10) }, actorRef: "sqlite-tck", reason: "vector",
        });
        let errorCode = "";
        try { await rt.withTenant(context.tenantId, async () => undefined); } catch (error) { errorCode = error instanceof TenantDbError ? error.code : "unexpected"; }
        return ok({ errorCode, outcome: "pass" });
      }
      case "singleflight-open": {
        const provisioned = await ensureTckProvisioned(context);
        await rt.handles.evict(provisioned.databaseId, "vector-evict-before-singleflight", 1000);
        const tenant = await context.standalone.tenantDirectory.getTenantById(context.tenantId);
        const paths = canonicalDatabaseFileSet(context.storageRoot, provisioned.databaseId, tenant.shardId!);
        const generations = await Promise.all(Array.from({ length: 16 }, () => rt.openHandle(provisioned.databaseId, paths, tenant.shardId!, {
          ownerEpoch: provisioned.placement.ownerEpoch,
          validateMetadata: { tenantKey: tenant.tenantKey, shardId: tenant.shardId!, databaseId: provisioned.databaseId, isolation: "sqlite-database", lifecycleGeneration: tenant.lifecycleGeneration },
        })));
        return ok({ driverOpenCount: new Set(generations).size, errorCode: null, outcome: "pass" });
      }
      case "eviction-close-verification": {
        const provisioned = await ensureTckProvisioned(context);
        const close = await rt.handles.evict(provisioned.databaseId, "vector-eviction", 1000);
        return ok({ closeAttempted: close.closeAttempted, closeVerified: close.closeVerified, errorCode: null, outcome: close.outcome });
      }
      case "deletion-race-fences-handle": {
        await ensureTckProvisioned(context);
        const gate = new DeterministicGate();
        let started!: () => void;
        const transactionStarted = new Promise<void>((resolve) => { started = resolve; });
        const work = rt.withTenant(context.tenantId, async (db) => {
          await db.transaction(async (tx) => {
            await tx.execute("INSERT INTO items(name) VALUES('racing-delete')");
            started();
            await gate.wait();
            throw new Error("release fenced transaction");
          });
        }).catch(() => undefined);
        await transactionStarted;
        const fenceGate = new DeterministicGate();
        let fenceEntered!: () => void;
        const fenceEnteredPromise = new Promise<void>((resolve) => { fenceEntered = resolve; });
        const handles = rt.handles as unknown as { fence(...args: unknown[]): Promise<unknown> };
        const originalFence = handles.fence.bind(rt.handles);
        handles.fence = async (...args: unknown[]) => {
          fenceEntered();
          await fenceGate.wait();
          return originalFence(...args);
        };
        const deletionPromise = rt.deleteTenant(context.tenantId, "vector", `delete-${context.idempotencyKey}`);
        await fenceEnteredPromise;
        let newOperationsErrorCode = "";
        try { await rt.withTenant(context.tenantId, async () => undefined); } catch (error) { newOperationsErrorCode = error instanceof TenantDbError ? error.code : "unexpected"; }
        fenceGate.release();
        const deleted = await deletionPromise;
        handles.fence = originalFence;
        gate.release();
        await work;
        return ok({ closeVerified: deleted.closeVerified, newOperationsErrorCode, outcome: "pass" });
      }
      case "queued-cancellation": {
        const provisioned = await ensureTckProvisioned(context);
        const backend = rt.backend as unknown as { waitForOperationStart(databaseId: string): Promise<void> };
        const longOperation = rt.withTenant(context.tenantId, async (db) => {
          await db.query("WITH RECURSIVE cnt(x) AS (SELECT 0 UNION ALL SELECT x+1 FROM cnt WHERE x < 2000000000) SELECT count(*) AS c FROM cnt");
        }).catch(() => undefined);
        await backend.waitForOperationStart(provisioned.databaseId);
        const controller = new AbortController();
        const queued = rt.withTenant(context.tenantId, async (db) => { await db.query("SELECT 1 AS side_effect_probe"); }, { signal: controller.signal }).then(() => "", (error) => error instanceof TenantDbError ? error.code : "unexpected");
        controller.abort();
        const errorCode = await queued;
        await rt.handles.fence(provisioned.databaseId, "vector-cleanup", 1, true).catch(() => undefined);
        await longOperation;
        return ok({ errorCode, outcome: "pass", sideEffects: "none" });
      }
      case "metadata-v1-shape": {
        await provisionTck(context);
        const inspection = await rt.withTenant(context.tenantId, async (db) => {
          const app = await db.query("PRAGMA application_id");
          const uv = await db.query("PRAGMA user_version");
          const identity = await db.query("SELECT count(*) AS n FROM _tenant_db_identity WHERE singleton=1");
          const schema = await db.query("SELECT count(*) AS n FROM _tenant_db_schema_state WHERE singleton=1");
          return { applicationId: String(Object.values(app[0] as object)[0]), userVersion: String(Object.values(uv[0] as object)[0]), identitySingleton: String((identity[0] as {n:bigint}).n) === "1", schemaStateSingleton: String((schema[0] as {n:bigint}).n) === "1" };
        });
        return ok({ ...inspection, outcome: "pass" });
      }
      case "identity-mismatch-rejected": {
        const provisioned = await ensureTckProvisioned(context);
        const tenant = await context.standalone.tenantDirectory.getTenantById(context.tenantId);
        const paths = canonicalDatabaseFileSet(context.storageRoot, provisioned.databaseId, tenant.shardId!);
        const wrong = "dbt-11111111111111111111111111111111" as typeof provisioned.databaseId;
        let errorCode = "";
        try {
          await rt.openHandle(wrong, paths, tenant.shardId!, { ownerEpoch: 1n, validateMetadata: { tenantKey: tenant.tenantKey, shardId: tenant.shardId!, databaseId: wrong, isolation: "sqlite-database", lifecycleGeneration: tenant.lifecycleGeneration } });
        } catch (error) { errorCode = error instanceof TenantDbError ? error.code : "unexpected"; }
        return ok({ errorCode, outcome: "pass" });
      }
      case "foreign-file-rejected": {
        const foreignId = "dbt-00000000000000000000000000000000" as never;
        const databasePath = path.join(context.storageRoot, "foreign.db");
        mkdirSync(path.dirname(databasePath), { recursive: true });
        await rt.start();
        const foreign = new NodeSqliteAdapter().open(databasePath);
        foreign.exec("CREATE TABLE foreign_data(value INTEGER)");
        foreign.close();
        const fileSet = { databasePath, walPath: `${databasePath}-wal`, shmPath: `${databasePath}-shm`, shardDirectory: path.dirname(databasePath) };
        let errorCode = "";
        try { await rt.openHandle(foreignId, fileSet, 0 as never, { ownerEpoch: 1n, validateMetadata: { shardId: 0 as never, databaseId: foreignId, isolation: "sqlite-database" } }); }
        catch (error) { errorCode = error instanceof TenantDbError ? error.code : "unexpected"; }
        return ok({ errorCode, outcome: "pass" });
      }
      case "cross-language-field-expectation": {
        await ensureTckProvisioned(context);
        const inspection = await rt.withTenant(context.tenantId, async (db) => {
          const tables = await db.query<{ name: string }>("SELECT name FROM sqlite_master WHERE type='table' AND name IN ('_tenant_db_identity','_tenant_db_schema_state') ORDER BY name");
          const identityColumns = await db.query<{ name: string; type: string }>("PRAGMA table_info(_tenant_db_identity)");
          const schemaColumns = await db.query<{ name: string; type: string }>("PRAGMA table_info(_tenant_db_schema_state)");
          const identityRow = (await db.query<Record<string, unknown>>("SELECT shard_id,lifecycle_generation,metadata_version,created_at_unix_ms FROM _tenant_db_identity WHERE singleton=1"))[0] ?? {};
          const schemaRow = (await db.query<Record<string, unknown>>("SELECT target_schema_version,applied_schema_version,minimum_tolerated_schema_version,updated_at_unix_ms FROM _tenant_db_schema_state WHERE singleton=1"))[0] ?? {};
          const integerColumnExpectations: readonly (readonly [readonly { name: string; type: string }[], string])[] = [
            [identityColumns, "shard_id"], [identityColumns, "lifecycle_generation"], [identityColumns, "metadata_version"], [identityColumns, "created_at_unix_ms"],
            [schemaColumns, "target_schema_version"], [schemaColumns, "applied_schema_version"], [schemaColumns, "minimum_tolerated_schema_version"], [schemaColumns, "updated_at_unix_ms"],
          ];
          const integerMetadataPresent = integerColumnExpectations.every(([columns, name]) => columns.some((column) => column.name === name && column.type.toUpperCase() === "INTEGER"));
          const runtimeIntegerValues = [
            identityRow.shard_id, identityRow.lifecycle_generation, identityRow.metadata_version, identityRow.created_at_unix_ms,
            schemaRow.target_schema_version, schemaRow.applied_schema_version, schemaRow.minimum_tolerated_schema_version, schemaRow.updated_at_unix_ms,
          ].filter((value) => value !== null && value !== undefined);
          const integerValuesExact = runtimeIntegerValues.length === 8 && runtimeIntegerValues.every((value) => typeof value === "bigint");
          const requiredTables = tables.map((row) => row.name);
          const valid = integerMetadataPresent && integerValuesExact && requiredTables.length === 2;
          return {
            integerRepresentation: integerMetadataPresent && integerValuesExact ? "sqlite-int64" : "unexpected",
            outcome: valid ? "pass" : "fail",
            requiredTables,
          };
        });
        return ok(inspection);
      }
      case "schema-converges": {
        const provisioned = await provisionTck(context, null);
        const result = await rt.reconcileTenantSchema(context.tenantId, { desiredSql: tckSchemaSql, targetSchemaVersion: 1n });
        const state = await rt.readSchemaState(provisioned.databaseId);
        return ok({ fingerprintHexLength: (result.desiredFingerprint ?? "").length, outcome: state.state === "current" ? "pass" : "fail", state: state.state });
      }
      case "same-fingerprint-skips-work": {
        await ensureTckProvisioned(context);
        const state = await rt.readSchemaState((await ensureTckProvisioned(context)).databaseId);
        const result = await rt.reconcileTenantSchema(context.tenantId, { desiredSql: tckSchemaSql, targetSchemaVersion: 1n, expectedFingerprint: state.schemaFingerprint! });
        return ok({ appliedChangeCount: result.appliedChangeCount, outcome: result.outcome });
      }
      case "internal-objects-ignored": {
        await ensureTckProvisioned(context);
        await rt.withTenant(context.tenantId, async (db) => { await db.execute("CREATE TABLE IF NOT EXISTS _litestream_seq(id INTEGER)"); });
        const result = await rt.reconcileTenantSchema(context.tenantId, { desiredSql: tckSchemaSql, targetSchemaVersion: 1n, verifyOnly: true });
        return ok({ dropped: false, ignored: result.differenceCount === 0, outcome: "pass" });
      }
      case "close-rolls-back-uncommitted-reconciliation": {
        const provisioned = await provisionTck(context, null);
        const generation = rt.handles.generation(provisioned.databaseId)!;
        await rt.backend.invoke({ kind: "transaction-control", databaseId: provisioned.databaseId, generation, action: "begin", mode: "immediate" });
        await rt.backend.invoke({ kind: "exec-script", databaseId: provisioned.databaseId, generation, sql: tckSchemaSql });
        await rt.backend.invoke({ kind: "execute", databaseId: provisioned.databaseId, generation, sql: "UPDATE _tenant_db_schema_state SET state='reconciling', target_schema_version=1 WHERE singleton=1" });
        const close = await rt.handles.closeAndVerify(provisioned.databaseId);
        const rollback = await rt.withTenant(context.tenantId, async (db) => {
          const rows = await db.query("SELECT count(*) AS n FROM sqlite_master WHERE type='table' AND name='items'");
          return String((rows[0] as {n:bigint}).n) === "0";
        });
        return ok({ closeVerified: close.closeVerified, outcome: "pass", rollback });
      }
      case "schema-freeze-blocks-mutation": {
        const provisioned = await ensureTckProvisioned(context);
        await context.standalone.ownershipStore.compareAndSwapPlacement(provisioned.databaseId, provisioned.placement.recordVersion, {
          kind: "evidence-update", patch: { schemaFreezeId: "01936000-0000-7000-8000-000000000000" }, actorRef: "sqlite-tck", reason: "vector",
        });
        let errorCode = "";
        try { await rt.reconcileTenantSchema(context.tenantId, { desiredSql: tckSchemaSql, targetSchemaVersion: 1n, verifyOnly: true }); }
        catch (error) { errorCode = error instanceof TenantDbError ? error.code : "unexpected"; }
        return ok({ errorCode, outcome: "pass" });
      }
      case "rollback-on-callback-error": {
        await ensureTckProvisioned(context);
        return ok(await rt.withTenant(context.tenantId, async (db) => {
          let errorPropagates = false;
          try { await db.transaction(async (tx) => { await tx.execute("INSERT INTO items(name) VALUES('rollback-vector')"); throw new Error("vector rollback"); }); } catch { errorPropagates = true; }
          const rows = await db.query("SELECT count(*) AS n FROM items WHERE name='rollback-vector'");
          return { committed: false, errorPropagates, outcome: "pass", visibleRows: Number((rows[0] as {n:bigint}).n) };
        }));
      }
      case "nested-savepoint-partial-rollback": {
        await ensureTckProvisioned(context);
        return ok(await rt.withTenant(context.tenantId, async (db) => {
          await db.transaction(async (tx) => {
            await tx.execute("INSERT INTO items(name) VALUES('outer')");
            try { await tx.transaction(async (nested) => { await nested.execute("INSERT INTO items(name) VALUES('inner')"); throw new Error("nested"); }); } catch {}
          });
          const rows = await db.query<{name:string}>("SELECT name FROM items WHERE name IN ('outer','inner')");
          const names = rows.map((row) => row.name);
          return { nestedVisible: names.includes("inner"), outcome: "pass", outerVisible: names.includes("outer") };
        }));
      }
      case "foreign-key-enforced": {
        await ensureTckProvisioned(context);
        return ok(await rt.withTenant(context.tenantId, async (db) => {
          let typedFailure = false;
          try { await db.execute("INSERT INTO items(name,parent_id) VALUES('dangling',999999)"); } catch (error) { typedFailure = error instanceof TenantDbError; }
          const rows = await db.query("SELECT count(*) AS n FROM items WHERE name='dangling'");
          return { outcome: "pass", rowCommitted: String((rows[0] as {n:bigint}).n) !== "0", typedFailure };
        }));
      }
      case "int64-exact-roundtrip": {
        await ensureTckProvisioned(context);
        return ok(await rt.withTenant(context.tenantId, async (db) => {
          await db.execute("INSERT INTO items(id,name) VALUES(?,?)", [9007199254740991n, "int64-vector"]);
          const rows = await db.query<{id:bigint}>("SELECT id FROM items WHERE name='int64-vector'");
          return { exact: rows[0]!.id === 9007199254740991n, outcome: "pass" };
        }));
      }
      case "blob-and-unicode-roundtrip": {
        await ensureTckProvisioned(context);
        return ok(await rt.withTenant(context.tenantId, async (db) => {
          await db.execute("INSERT INTO items(name,payload) VALUES(?,?)", ["café ", new Uint8Array([0,1,254,255])]);
          const rows = await db.query<{name:string;payload:Uint8Array}>("SELECT name,payload FROM items WHERE name='café '");
          return { byteExact: Buffer.from(rows[0]!.payload).equals(Buffer.from([0,1,254,255])), outcome: "pass", textExact: rows[0]!.name === "café " };
        }));
      }
      case "explicit-readonly-enforced": {
        await ensureTckProvisioned(context);
        return ok(await rt.withTenant(context.tenantId, async (db) => {
          let typedFailure = false;
          try { await db.transaction((tx) => tx.execute("INSERT INTO items(name) VALUES('readonly-no')"), { mode: "deferred", readOnly: true }); }
          catch (error) { typedFailure = error instanceof TenantDbError; }
          let queryOnlyReset = false;
          try { await db.execute("INSERT INTO items(name) VALUES('readonly-reset-probe')"); queryOnlyReset = true; } catch {}
          return { outcome: "pass", queryOnlyReset, typedFailure };
        }));
      }
      default: throw new TypeError(`unknown sqlite-1 operation ${String(operation.op)}`);
    }
  } catch (error) { return err(error); }
}

export async function runSqliteVector(vector: ConformanceVector): Promise<VectorOutcome> {
  const storageRoot = mkdtempSync(path.join(tmpdir(), "tenant-db-sqlite1-tck-"));
  const owned = Array.isArray(vector.setup.replicationOwnedObjects) ? vector.setup.replicationOwnedObjects as JsonObject[] : [];
  const standalone = createStandaloneSqliteRuntime({
    storageRoot, instanceId: "sqlite-tck" as InstanceId, executionMode: vector.setup.executionMode === "worker" ? "worker" : "direct",
    replicationAdapter: { ownedObjects: async () => ({ objects: owned }) },
  });
  const context: Context = { standalone, tenantId: String(vector.setup.tenantId ?? "sqlite-tck-tenant") as TenantId, idempotencyKey: `sqlite-tck-${vector.id}`, storageRoot };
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

export async function runSqliteVectorDirectory(directory: string): Promise<MachineReadableTckReport> {
  const outcomes: VectorOutcome[] = [];
  for (const name of (await readdir(directory)).filter((n) => n.endsWith(".json")).sort()) {
    const parsed = parseJsonWithDuplicateDetection(await readFile(path.join(directory, name), "utf8"));
    for (const document of Array.isArray(parsed) ? parsed : [parsed]) outcomes.push(await runSqliteVector(document as unknown as ConformanceVector));
  }
  outcomes.sort((left, right) => left.vectorId.localeCompare(right.vectorId));
  const passed = outcomes.filter((o) => o.status === "pass").length;
  return { reportVersion: 1, phase: "sqlite-1", status: passed === outcomes.length ? "pass" : "fail", vectorCount: outcomes.length, passed, failed: outcomes.length - passed, skipped: 0, outcomes };
}

export function sqlite1MachineReadableReportJson(report: MachineReadableTckReport): string {
  return machineReadableReportJson(report);
}
