import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { createStandaloneSqliteRuntime, type StandaloneSqliteRuntime } from "../../src/controlplane/index.js";
import { parseTenantId, TenantDbError, type InstanceId, type TenantId, type TenantTransaction } from "../../src/core/index.js";
import { detectNodeSqliteFeatures } from "../../src/sqlite/index.js";

function tid(value: string): TenantId { return parseTenantId(value); }

function fixture(options: { executionMode?: "direct" | "worker"; workerCount?: number; idleCloseMs?: number } = {}) {
  const storageRoot = mkdtempSync(path.join(tmpdir(), "tenant-db-p1-test-"));
  const standalone = createStandaloneSqliteRuntime({ storageRoot, instanceId: "test-instance" as InstanceId, ...options });
  return {
    storageRoot,
    standalone,
    async cleanup() {
      await standalone.runtime.close().catch(() => undefined);
      rmSync(storageRoot, { recursive: true, force: true });
    },
  };
}

async function provision(standalone: StandaloneSqliteRuntime, tenantId = tid("acme")) {
  return standalone.runtime.provisionTenant({
    tenantId: tid(tenantId),
    actorRef: "test",
    reason: "phase-1 test",
    targetSchemaVersion: 1n,
    desiredSchemaSql: `CREATE TABLE items(
      id INTEGER PRIMARY KEY,
      name TEXT NOT NULL,
      parent_id INTEGER REFERENCES items(id),
      payload BLOB
    );`,
  }, `provision-${tenantId}`);
}

test("node:sqlite feature detection reports a usable synchronous driver", () => {
  const features = detectNodeSqliteFeatures();
  assert.equal(features.databaseSyncAvailable, true);
  assert.equal(features.selectedConstructor, "DatabaseSync");
  assert.equal(typeof features.nodeVersion, "string");
  assert.equal(typeof features.sqliteVersion, "string");
});

test("sqlite provisioning initializes canonical metadata v1 and converges schema-reconciler state", async () => {
  const f = fixture();
  try {
    const result = await provision(f.standalone);
    assert.equal(result.tenant.state, "active");
    assert.match(result.databaseId, /^dbt-[0-9a-f]{32}$/);
    const state = await f.standalone.runtime.readSchemaState(result.databaseId);
    assert.equal(state.state, "current");
    assert.equal(state.appliedSchemaVersion, 1n);
    assert.match(state.schemaFingerprint ?? "", /^[0-9a-f]{64}$/);
    assert.equal(result.tenant.databaseId, result.databaseId);
    assert.equal(result.tenant.schemaUnitId, `sqlite-db/${result.databaseId}`);
    assert.equal(result.placement.ownerEpoch, 1n);
    assert.equal(result.placement.state, "active");
    const report = f.standalone.runtime.poolReport();
    assert.equal(report.openDatabaseCount, 1);
    assert.equal(report.activeDatabaseCount, 1);
  } finally { await f.cleanup(); }
});

test("sqlite scoped transactions support bigint, blob, Unicode, rollback, foreign keys, and savepoints", async () => {
  const f = fixture();
  try {
    await provision(f.standalone);
    await f.standalone.runtime.withTenant(tid("acme"), async (db) => {
      const inserted = await db.execute("INSERT INTO items(name,payload) VALUES (?,?)", ["café ", new Uint8Array([0, 1, 254, 255])]);
      assert.equal(inserted.rowsAffected, 1n);
      assert.equal(typeof inserted.lastInsertId, "bigint");
      await db.execute("INSERT INTO items(id,name,parent_id) VALUES (?,?,?)", [9007199254740991n, "int64", inserted.lastInsertId!]);
      const rows = await db.query<{ id: bigint; name: string; payload: Uint8Array | null }>("SELECT id,name,payload FROM items ORDER BY id");
      assert.equal(rows.length, 2);
      assert.equal(rows[0]!.name, "café ");
      assert.deepEqual([...rows[0]!.payload!], [0, 1, 254, 255]);
      assert.equal(rows[1]!.id, 9007199254740991n);
      await assert.rejects(db.execute("INSERT INTO items(name,parent_id) VALUES ('bad', 99999)"), (error: unknown) => error instanceof TenantDbError);
      await assert.rejects(db.transaction(async (tx) => {
        await tx.execute("INSERT INTO items(name) VALUES ('rolled-back')");
        throw new Error("force rollback");
      }), /force rollback/);
      const afterRollback = await db.query("SELECT COUNT(*) AS n FROM items WHERE name = 'rolled-back'");
      assert.equal((afterRollback[0] as { n: bigint }).n, 0n);
      await db.transaction(async (tx) => {
        await tx.execute("INSERT INTO items(name) VALUES ('outer')");
        await assert.rejects(tx.transaction(async (nested) => {
          await nested.execute("INSERT INTO items(name) VALUES ('inner')");
          throw new Error("nested rollback");
        }), /nested rollback/);
      });
      const savepointRows = await db.query<{ name: string }>("SELECT name FROM items WHERE name IN ('outer','inner') ORDER BY name");
      assert.deepEqual(savepointRows.map((row) => row.name), ["outer"]);
    });
  } finally { await f.cleanup(); }
});

test("explicit read-only sqlite transactions reject writes and always release query_only", async () => {
  const f = fixture();
  try {
    await provision(f.standalone);
    await f.standalone.runtime.withTenant(tid("acme"), async (db) => {
      await assert.rejects(
        db.transaction((tx) => tx.execute("INSERT INTO items(name) VALUES ('nope')"), { readOnly: true }),
        (error: unknown) => error instanceof TenantDbError,
      );
      await db.execute("INSERT INTO items(name) VALUES ('write-still-works')");
      const rows = await db.query("SELECT COUNT(*) AS n FROM items WHERE name = 'write-still-works'");
      assert.equal((rows[0] as { n: bigint }).n, 1n);
    });
  } finally { await f.cleanup(); }
});

test("tenant facades are scoped and reopening a tenant uses singleflight open", async () => {
  const f = fixture();
  try {
    await provision(f.standalone);
    const before = f.standalone.runtime.poolReport().openDatabaseCount;
    await Promise.all(Array.from({ length: 8 }, () => f.standalone.runtime.withTenant(tid("acme"), async (db) => {
      const rows = await db.query("SELECT 1 AS one");
      assert.equal((rows[0] as { one: bigint }).one, 1n);
    })));
    assert.equal(before, 1);
    assert.equal(f.standalone.runtime.poolReport().openDatabaseCount, 1);
  } finally { await f.cleanup(); }
});

test("worker execution mode preserves values, affinity, and streaming early-close lease ownership", async () => {
  const f = fixture({ executionMode: "worker", workerCount: 2 });
  try {
    const result = await provision(f.standalone);
    await f.standalone.runtime.withTenant(tid("acme"), async (db) => {
      await db.execute("INSERT INTO items(name) VALUES (?)", ["worker"]);
      const stream = db.stream<{ id: bigint; name: string }>("SELECT id,name FROM items");
      const iterator = stream[Symbol.asyncIterator]();
      const first = await iterator.next();
      assert.equal(first.done, false);
      assert.equal(first.value.name, "worker");
      await iterator.return?.();
      await assert.rejects(iterator.next(), (error: unknown) => error instanceof TenantDbError);
    });
    const workerIndex = f.standalone.runtime.backend.workerIndexFor(result.databaseId);
    assert.equal(workerIndex !== undefined, true);
    assert.equal(f.standalone.runtime.backend.workerIndexFor(result.databaseId), workerIndex);
    const report = f.standalone.runtime.poolReport();
    assert.equal(report.executionMode, "worker");
    assert.equal(report.workerCount, 2);
  } finally { await f.cleanup(); }
});

test("drain/close verification removes idle handles and reports object accounting", async () => {
  const f = fixture();
  try {
    const result = await provision(f.standalone);
    const close = await f.standalone.runtime.handles.evict(result.databaseId, "test-eviction", 1000);
    assert.equal(close.closeAttempted, true);
    assert.equal(close.closeVerified, true);
    assert.equal(close.outcome, "verified-closed");
    assert.equal(f.standalone.runtime.poolReport().openDatabaseCount, 0);
  } finally { await f.cleanup(); }
});

test("schema reconciliation is idempotent and ignores internal tenant-db objects", async () => {
  const f = fixture();
  try {
    const result = await provision(f.standalone);
    const state = await f.standalone.runtime.readSchemaState(result.databaseId);
    const again = await f.standalone.runtime.reconcileTenantSchema(tid("acme"), {
      desiredSql: `CREATE TABLE items(
        id INTEGER PRIMARY KEY,
        name TEXT NOT NULL,
        parent_id INTEGER REFERENCES items(id),
        payload BLOB
      );`,
      targetSchemaVersion: 1n,
      expectedFingerprint: state.schemaFingerprint!,
    });
    assert.equal(again.outcome, "skipped");
    assert.equal(again.appliedChangeCount, 0);
    const verify = await f.standalone.runtime.reconcileTenantSchema(tid("acme"), {
      desiredSql: `CREATE TABLE items(
        id INTEGER PRIMARY KEY,
        name TEXT NOT NULL,
        parent_id INTEGER REFERENCES items(id),
        payload BLOB
      );`,
      targetSchemaVersion: 1n,
      verifyOnly: true,
    });
    assert.equal(verify.differenceCount, 0);
    assert.equal(verify.outcome, "verified");
  } finally { await f.cleanup(); }
});

test("suspended, deleting, and deleted lifecycle states fail closed with stable tenant errors", async () => {
  const f = fixture();
  try {
    const result = await provision(f.standalone);
    const suspended = await f.standalone.tenantDirectory.compareAndSwapTenant(result.tenant.tenantKey, result.tenant.recordVersion, {
      kind: "state-transition", targetState: "suspended", actorRef: "test", reason: "suspend",
    });
    await assert.rejects(f.standalone.runtime.withTenant(tid("acme"), async () => undefined), (error: unknown) => error instanceof TenantDbError && error.code === "TENANT_SUSPENDED");
    await f.standalone.tenantDirectory.compareAndSwapTenant(result.tenant.tenantKey, suspended.recordVersion, {
      kind: "state-transition", targetState: "active", actorRef: "test", reason: "resume",
    });
    const deleted = await f.standalone.runtime.deleteTenant(tid("acme"), "test deletion", "delete-acme");
    assert.equal(deleted.tenant.state, "deleted");
    assert.equal(deleted.closeVerified, true);
    await assert.rejects(f.standalone.runtime.withTenant(tid("acme"), async () => undefined), (error: unknown) => error instanceof TenantDbError && error.code === "TENANT_DELETED");
  } finally { await f.cleanup(); }
});


test("nested savepoint facades are invalidated on release, rollback, and at every depth", async () => {
  const f = fixture({ executionMode: "direct" });
  try {
    await provision(f.standalone);
    await f.standalone.runtime.withTenant(tid("acme"), async (db) => {
      await db.transaction(async (tx) => {
        let capturedNested: TenantTransaction | undefined;
        let capturedDeep: TenantTransaction | undefined;
        await tx.transaction(async (nested) => {
          await nested.execute("INSERT INTO items(name) VALUES ('inside-savepoint')");
          await nested.transaction(async (deep) => {
            capturedDeep = deep;
            await deep.execute("INSERT INTO items(name) VALUES ('inside-deep-savepoint')");
          });
          await assert.rejects(capturedDeep!.execute("INSERT INTO items(name) VALUES ('escaped-deep-write')"), (error: unknown) => error instanceof TenantDbError && error.code === "DATABASE_CLOSED");
          capturedNested = nested;
        });
        await assert.rejects(capturedNested!.execute("INSERT INTO items(name) VALUES ('escaped-write')"), (error: unknown) => error instanceof TenantDbError && error.code === "DATABASE_CLOSED");
        let rollbackCaptured: TenantTransaction | undefined;
        await assert.rejects(tx.transaction(async (nested) => {
          rollbackCaptured = nested;
          await nested.execute("INSERT INTO items(name) VALUES ('rolled-back-savepoint')");
          throw new Error("rollback savepoint");
        }), /rollback savepoint/);
        await assert.rejects(rollbackCaptured!.execute("INSERT INTO items(name) VALUES ('escaped-rollback-write')"), (error: unknown) => error instanceof TenantDbError && error.code === "DATABASE_CLOSED");
      });
      const rows = await db.query<{ name: string }>("SELECT name FROM items WHERE name LIKE '%savepoint' OR name LIKE 'escaped%' ORDER BY name");
      assert.deepEqual(rows.map((row) => row.name), ["inside-deep-savepoint", "inside-savepoint"]);
    });
  } finally { await f.cleanup(); }
});

test("transaction callback timeout invalidates root and nested facades before continuation", async () => {
  const f = fixture({ executionMode: "direct" });
  try {
    await provision(f.standalone);
    await f.standalone.runtime.withTenant(tid("acme"), async (db) => {
      let capturedRoot: TenantTransaction | undefined;
      let capturedNested: TenantTransaction | undefined;
      await assert.rejects(db.transaction(async (tx) => {
        capturedRoot = tx;
        await tx.transaction(async (nested) => {
          capturedNested = nested;
        });
        return await new Promise<void>(() => undefined);
      }, { timeoutMs: 5 }), (error: unknown) => error instanceof TenantDbError && error.code === "DEADLINE_EXCEEDED");
      await assert.rejects(capturedRoot!.execute("INSERT INTO items(name) VALUES ('timeout-root-escape')"), (error: unknown) => error instanceof TenantDbError && error.code === "DATABASE_CLOSED");
      await assert.rejects(capturedNested!.execute("INSERT INTO items(name) VALUES ('timeout-nested-escape')"), (error: unknown) => error instanceof TenantDbError && error.code === "DATABASE_CLOSED");
      const rows = await db.query("SELECT COUNT(*) AS n FROM items WHERE name LIKE 'timeout-%'");
      assert.equal((rows[0] as { n: bigint }).n, 0n);
    });
  } finally { await f.cleanup(); }
});

test("worker forced close is wall-clock bounded while a long SQLite operation is running", async () => {
  const f = fixture({ executionMode: "worker" });
  try {
    const result = await provision(f.standalone);
    let operationError: unknown;
    const operation = f.standalone.runtime.withTenant(tid("acme"), async (db) => {
      await db.query("WITH RECURSIVE cnt(x) AS (SELECT 0 UNION ALL SELECT x+1 FROM cnt WHERE x < 2000000000) SELECT count(*) AS c FROM cnt");
    }).catch((error) => { operationError = error; });
    await (f.standalone.runtime.backend as unknown as { waitForOperationStart(databaseId: string): Promise<void> }).waitForOperationStart(result.databaseId);
    assert.equal(f.standalone.runtime.backend.queueMetrics().running, 1);
    const started = performance.now();
    const close = await f.standalone.runtime.handles.fence(result.databaseId, "bounded-close-test", 50, true);
    const elapsed = performance.now() - started;
    await operation;
    assert.equal(close.closeVerified, true);
    assert.equal(elapsed < 1000, true, `forced close took ${elapsed}ms`);
    assert.equal(operationError instanceof TenantDbError, true);
    assert.equal(["CANCELLED", "DATABASE_CLOSED", "OWNER_FENCED"].includes((operationError as TenantDbError).code), true);
  } finally { await f.cleanup(); }
});


test("sqlite provisioning retries a failed operation idempotently and repairs schema-unit evidence", async () => {
  const f = fixture({ executionMode: "direct" });
  try {
    const request = {
      tenantId: tid("recoverable"), actorRef: "test", reason: "recovery test", targetSchemaVersion: 1n,
      desiredSchemaSql: "CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT);",
    };
    const runtime = f.standalone.runtime as unknown as {
      provisionTenant: typeof f.standalone.runtime.provisionTenant;
      reconcileDatabase: typeof f.standalone.runtime.reconcileDatabase;
    };
    const originalReconcile = f.standalone.runtime.reconcileDatabase.bind(f.standalone.runtime);
    let injectFailure = true;
    runtime.reconcileDatabase = async (databaseId, input, callOptions) => {
      if (injectFailure) {
        injectFailure = false;
        throw new TenantDbError("MIGRATION_FAILED", { op: "test.injectedReconcile", backend: "sqlite", retryable: true, message: "injected reconciliation failure" });
      }
      return originalReconcile(databaseId, input, callOptions);
    };
    await assert.rejects(f.standalone.runtime.provisionTenant(request, "recoverable-provision"), (error: unknown) => error instanceof TenantDbError && error.code === "MIGRATION_FAILED");
    const recovered = await f.standalone.runtime.provisionTenant(request, "recoverable-provision");
    assert.equal(recovered.tenant.state, "active");
    assert.equal(recovered.operation.state, "completed");
    const schemaUnit = await f.standalone.tenantDirectory.getSchemaUnit(`sqlite-db/${recovered.databaseId}`);
    assert.equal(schemaUnit.state, "current");
    assert.equal(schemaUnit.appliedSchemaVersion, 1n);
    const replay = await f.standalone.runtime.provisionTenant(request, "recoverable-provision");
    assert.equal(replay.operation.operationId, recovered.operation.operationId);
    assert.equal(replay.databaseId, recovered.databaseId);
  } finally { await f.cleanup(); }
});

test("standalone embedded registry durably replays idempotency entries across restart", async () => {
  const f = fixture({ executionMode: "direct" });
  try {
    const first = await provision(f.standalone);
    await f.standalone.runtime.close();

    const DatabaseSync = (await import("node:sqlite")).DatabaseSync;
    const registry = new DatabaseSync(path.join(f.storageRoot, "controlplane", "registry.db"));
    try {
      const row = registry.prepare("SELECT count(*) AS n FROM _tenant_registry_idempotency").get() as {n:bigint|number};
      assert.equal(Number(row.n) >= 3, true);
      const tenantRow = registry.prepare("SELECT scope,record_table FROM _tenant_registry_idempotency WHERE record_table='tenant_records'").get() as {scope:string;record_table:string};
      assert.equal(tenantRow.scope, "provision:acme");
    } finally { registry.close(); }

    const restarted = createStandaloneSqliteRuntime({ storageRoot: f.storageRoot, instanceId: "test-instance" as InstanceId, executionMode: "direct" });
    try {
      const replay = await provision(restarted);
      assert.equal(replay.databaseId, first.databaseId);
      assert.equal(replay.operation.operationId, first.operation.operationId);
    } finally {
      await restarted.runtime.close().catch(() => undefined);
    }
  } finally {
    rmSync(f.storageRoot, { recursive: true, force: true });
  }
});

test("standalone embedded registry is durable across restart and uses canonical cross-language schema tables", async () => {
  const f = fixture({ executionMode: "direct" });
  try {
    const first = await provision(f.standalone);
    await f.standalone.runtime.close();

    const DatabaseSync = (await import("node:sqlite")).DatabaseSync;
    const registry = new DatabaseSync(path.join(f.storageRoot, "controlplane", "registry.db"));
    try {
      const tables = registry.prepare("SELECT name FROM sqlite_master WHERE type='table' AND name IN ('_tenant_registry_metadata','_tenant_registry_idempotency','tenant_records','lifecycle_operations','placements','schema_units') ORDER BY name").all() as {name:string}[];
      assert.deepEqual(tables.map((row) => row.name), ["_tenant_registry_idempotency","_tenant_registry_metadata","lifecycle_operations","placements","schema_units","tenant_records"]);
      const metadata = registry.prepare("SELECT registry_schema_version FROM _tenant_registry_metadata WHERE singleton=1").get() as {registry_schema_version:bigint|number};
      assert.equal(Number(metadata.registry_schema_version), 1);
    } finally { registry.close(); }

    const restarted = createStandaloneSqliteRuntime({ storageRoot: f.storageRoot, instanceId: "test-instance" as InstanceId, executionMode: "direct" });
    try {
      const tenant = await restarted.tenantDirectory.getTenantById(tid("acme"));
      assert.equal(tenant.state, "active");
      assert.equal(tenant.databaseId, first.databaseId);
      const placement = await restarted.ownershipStore.getPlacement(first.databaseId);
      assert.equal(placement.state, "active");
      await restarted.runtime.withTenant(tid("acme"), async (db) => {
        const rows = await db.query("SELECT count(*) AS n FROM items");
        assert.equal(typeof (rows[0] as {n:bigint}).n, "bigint");
      });
    } finally {
      await restarted.runtime.close().catch(() => undefined);
    }
  } finally {
    rmSync(f.storageRoot, { recursive: true, force: true });
  }
});

test("two independent standalone runtimes share registry.db without losing concurrent tenant rows", async () => {
  const storageRoot = mkdtempSync(path.join(tmpdir(), "tenant-db-shared-registry-test-"));
  const first = createStandaloneSqliteRuntime({ storageRoot, instanceId: "test-instance" as InstanceId, executionMode: "direct" });
  const second = createStandaloneSqliteRuntime({ storageRoot, instanceId: "test-instance" as InstanceId, executionMode: "direct" });
  let provisionedA: Awaited<ReturnType<typeof first.runtime.provisionTenant>> | undefined;
  let provisionedB: Awaited<ReturnType<typeof second.runtime.provisionTenant>> | undefined;
  try {
    const schema = "CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT);";
    [provisionedA, provisionedB] = await Promise.all([
      first.runtime.provisionTenant({ tenantId: tid("tenant-a"), actorRef: "test", reason: "shared registry", targetSchemaVersion: 1n, desiredSchemaSql: schema }, "shared-provision-a"),
      second.runtime.provisionTenant({ tenantId: tid("tenant-b"), actorRef: "test", reason: "shared registry", targetSchemaVersion: 1n, desiredSchemaSql: schema }, "shared-provision-b"),
    ]);
    assert.notEqual(provisionedA.databaseId, provisionedB.databaseId);
    await first.runtime.close();
    await second.runtime.close();

    const reloaded = createStandaloneSqliteRuntime({ storageRoot, instanceId: "test-instance" as InstanceId, executionMode: "direct" });
    try {
      const tenantA = await reloaded.tenantDirectory.getTenantById(tid("tenant-a"));
      const tenantB = await reloaded.tenantDirectory.getTenantById(tid("tenant-b"));
      assert.equal(tenantA.state, "active");
      assert.equal(tenantB.state, "active");
      assert.equal(tenantA.databaseId, provisionedA.databaseId);
      assert.equal(tenantB.databaseId, provisionedB.databaseId);
      const operationA = await reloaded.tenantDirectory.getLifecycleOperation(provisionedA.operation.operationId);
      const operationB = await reloaded.tenantDirectory.getLifecycleOperation(provisionedB.operation.operationId);
      assert.equal(operationA.state, "completed");
      assert.equal(operationB.state, "completed");
      const placementA = await reloaded.ownershipStore.getPlacement(provisionedA.databaseId);
      const placementB = await reloaded.ownershipStore.getPlacement(provisionedB.databaseId);
      assert.equal(placementA.state, "active");
      assert.equal(placementB.state, "active");
    } finally {
      await reloaded.runtime.close().catch(() => undefined);
    }

    const DatabaseSync = (await import("node:sqlite")).DatabaseSync;
    const registry = new DatabaseSync(path.join(storageRoot, "controlplane", "registry.db"));
    try {
      const rows = registry.prepare("SELECT scope,idempotency_key,record_table,record_key FROM _tenant_registry_idempotency ORDER BY scope,idempotency_key,record_table").all() as { scope: string; idempotency_key: string; record_table: string; record_key: string }[];
      const keys = new Set(rows.map((row) => `${row.scope}\0${row.idempotency_key}\0${row.record_table}`));
      assert.equal(keys.has("provision:tenant-a\0shared-provision-a\0tenant_records"), true);
      assert.equal(keys.has("provision:tenant-b\0shared-provision-b\0tenant_records"), true);
      assert.equal(rows.filter((row) => row.idempotency_key === "shared-provision-a").length >= 3, true);
      assert.equal(rows.filter((row) => row.idempotency_key === "shared-provision-b").length >= 3, true);
    } finally {
      registry.close();
    }
  } finally {
    await first.runtime.close().catch(() => undefined);
    await second.runtime.close().catch(() => undefined);
    rmSync(storageRoot, { recursive: true, force: true });
  }
});

test("two independent runtimes sharing registry.db reject duplicate active incarnations for one tenantId", async () => {
  const storageRoot = mkdtempSync(path.join(tmpdir(), "tenant-db-shared-registry-collision-"));
  const first = createStandaloneSqliteRuntime({ storageRoot, instanceId: "test-instance" as InstanceId, executionMode: "direct" });
  const second = createStandaloneSqliteRuntime({ storageRoot, instanceId: "test-instance" as InstanceId, executionMode: "direct" });
  try {
    const schema = "CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT);";
    const provisioned = await first.runtime.provisionTenant({ tenantId: tid("same-tenant"), actorRef: "test", reason: "shared registry collision", targetSchemaVersion: 1n, desiredSchemaSql: schema }, "shared-collision-first");
    await assert.rejects(
      second.runtime.provisionTenant({ tenantId: tid("same-tenant"), actorRef: "test", reason: "shared registry collision", targetSchemaVersion: 1n, desiredSchemaSql: schema }, "shared-collision-second"),
      (error: unknown) => error instanceof TenantDbError && error.code === "REGISTRY_CONFLICT",
    );
    const visible = await first.tenantDirectory.listTenants({ tenantId: "same-tenant" }, { limit: 10 });
    assert.equal(visible.items.length, 1);
    assert.equal(visible.items[0]!.tenantKey, provisioned.tenant.tenantKey);
    assert.equal(visible.items[0]!.state, "active");
  } finally {
    await first.runtime.close().catch(() => undefined);
    await second.runtime.close().catch(() => undefined);
    rmSync(storageRoot, { recursive: true, force: true });
  }
});
