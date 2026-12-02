import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { createStandaloneSqliteRuntime, type StandaloneSqliteRuntime } from "../../src/controlplane/index.js";
import { parseTenantId, TenantDbError, type InstanceId, type TenantId } from "../../src/core/index.js";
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
