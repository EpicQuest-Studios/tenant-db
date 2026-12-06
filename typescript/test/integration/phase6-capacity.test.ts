import assert from "node:assert/strict";
import { readdirSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { createStandaloneSqliteRuntime } from "../../src/controlplane/standalone-sqlite.js";
import { TenantDbError } from "../../src/core/errors.js";
import { assertPostgresConnectionBudget, evaluatePostgresConnectionBudget, observePostgresConnectionUtilization } from "../../src/postgres/budget.js";
import { bootstrapPostgresControlPlane } from "../../src/postgres/control.js";
import { createPostgresJsPool } from "../../src/postgres/driver.js";
import type { InstanceId, TenantId } from "../../src/core/ids.js";

function fdCount(): number | undefined {
  for (const candidate of ["/proc/self/fd", "/dev/fd"]) {
    try { return readdirSync(candidate).length; } catch { /* try next platform path */ }
  }
  return undefined;
}
async function provision(runtime: ReturnType<typeof createStandaloneSqliteRuntime>["runtime"], tenantId: string): Promise<void> {
  await runtime.provisionTenant({
    tenantId: tenantId as TenantId,
    actorRef: "phase6-capacity-test",
    reason: "capacity validation fixture",
    targetSchemaVersion: 1n,
    desiredSchemaSql: "CREATE TABLE items(id INTEGER PRIMARY KEY, payload TEXT NOT NULL);",
  }, `capacity-${tenantId}`);
}

test("phase6 sqlite open-handle budget is enforced and repeated open/close does not leak descriptors or unbounded memory", async () => {
  const root = mkdtempSync(path.join(tmpdir(), "tenantdb-p6-capacity-sqlite-"));
  const standalone = createStandaloneSqliteRuntime({ storageRoot: root, instanceId: "capacity-sqlite" as InstanceId, executionMode: "direct", maxOpenDatabases: 1, idleCloseMs: 60_000 });
  try {
    await provision(standalone.runtime, "capacity-a");
    await provision(standalone.runtime, "capacity-b");

    let releaseFirst!: () => void;
    let firstEnteredResolve!: () => void;
    const firstEntered = new Promise<void>((resolve) => { firstEnteredResolve = resolve; });
    const firstOperation = standalone.runtime.withTenant("capacity-a" as TenantId, async (db) => db.transaction(async (tx) => {
      firstEnteredResolve();
      await new Promise<void>((release) => { releaseFirst = release; });
      return tx.query("SELECT count(*) AS count FROM items");
    }));
    await firstEntered;
    await assert.rejects(
      standalone.runtime.withTenant("capacity-b" as TenantId, (db) => db.query("SELECT 1")),
      (error) => error instanceof TenantDbError && error.code === "HANDLE_EXHAUSTED",
    );
    releaseFirst();
    await firstOperation;

    const baselineFds = fdCount();
    const baselineMemory = process.memoryUsage();
    for (let iteration = 0; iteration < 100; iteration += 1) {
      await standalone.runtime.withTenant("capacity-a" as TenantId, (db) => db.transaction(async (tx) => {
        await tx.execute("INSERT INTO items(id,payload) VALUES(?,?)", [iteration + 1, "x".repeat(128)]);
        await tx.execute("DELETE FROM items WHERE id=?", [iteration + 1]);
      }));
    }
    const afterFds = fdCount();
    const afterMemory = process.memoryUsage();
    if (baselineFds !== undefined && afterFds !== undefined) {
      assert.ok(afterFds <= baselineFds + 1, `SQLite descriptor count grew beyond close noise: ${baselineFds} -> ${afterFds}`);
    }
    assert.ok(afterMemory.heapUsed - baselineMemory.heapUsed < 16 * 1024 * 1024, `heap growth was not bounded for repeated tiny operations: ${baselineMemory.heapUsed} -> ${afterMemory.heapUsed}`);
  } finally {
    await standalone.runtime.close().catch(() => undefined);
    rmSync(root, { recursive: true, force: true });
  }
});

test("phase6 PostgreSQL fleet connection budgeting accounts for pools, migrators, background jobs, backups, and observed utilization", async (t) => {
  const declaration = {
    budgetVersion: "phase6-test-v1",
    maxConnections: 100,
    superuserReservedConnections: 3,
    headroom: 10,
    reconciliationWorkers: 2,
    connectionsPerReconcile: 2,
    backgroundJobs: 2,
    migrations: 1,
    backupOperatorConnections: 2,
    otherApplications: 5,
    applications: [
      { name: "api", instances: 2, autoscalingMaximumInstances: 4, pools: [{ name: "runtime", maxServerConnections: 4 }] },
      { name: "worker", instances: 1, pools: [{ name: "runtime", maxServerConnections: 2 }] },
    ],
  };
  const valid = assertPostgresConnectionBudget(declaration);
  assert.equal(valid.valid, true);
  assert.equal(valid.serverConnectionsRequired, 4 * 4 + 1 * 2 + 4 + 2 + 1 + 2 + 5);
  const invalid = evaluatePostgresConnectionBudget({ ...declaration, applications: [{ name: "api", instances: 10, pools: [{ name: "runtime", maxServerConnections: 10 }] }] });
  assert.equal(invalid.valid, false);
  assert.ok(invalid.findings.some((finding) => finding.includes("exceeds the server connection budget")));

  const negativePool = evaluatePostgresConnectionBudget({ ...declaration, applications: [{ name: "api", instances: 1, pools: [{ name: "runtime", maxServerConnections: -1 }] }] });
  assert.equal(negativePool.valid, false);
  assert.ok(negativePool.findings.some((finding) => finding.includes("maxServerConnections")));
  const negativeReconcile = evaluatePostgresConnectionBudget({ ...declaration, connectionsPerReconcile: -1 });
  assert.equal(negativeReconcile.valid, false);
  assert.ok(negativeReconcile.findings.some((finding) => finding.includes("connectionsPerReconcile")));
  for (const badNumber of [Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY, 1.5]) {
    const invalidPoolNumber = evaluatePostgresConnectionBudget({ ...declaration, applications: [{ name: "api", instances: 1, pools: [{ name: "runtime", maxServerConnections: badNumber }] }] });
    assert.equal(invalidPoolNumber.valid, false);
    assert.ok(invalidPoolNumber.findings.some((finding) => finding.includes("maxServerConnections")));
  }
  assert.throws(
    () => assertPostgresConnectionBudget({ ...declaration, connectionsPerReconcile: -1 }),
    (error) => error instanceof TenantDbError && error.code === "RESOURCE_EXHAUSTED",
  );

  const databaseUrl = process.env.TENANTDB_PG_URL;
  if (databaseUrl === undefined) {
    t.skip("TENANTDB_PG_URL is unset");
    return;
  }
  const pool = createPostgresJsPool({ url: databaseUrl, applicationName: "tenantdb-p6-capacity", maxConnections: 1 });
  const connection = await pool.reserve();
  try {
    await bootstrapPostgresControlPlane(connection, { tenantdbRuntime: "runtimepass", tenantdbControl: "controlpass", tenantdbMigrator: "migratorpass", tenantdbAuditor: "auditorpass" });
    const observed = await observePostgresConnectionUtilization(connection);
    assert.ok(observed.total >= 1);
    assert.ok((observed.byUser.postgres ?? 0) >= 1);
    const evaluated = evaluatePostgresConnectionBudget({ ...declaration, maxConnections: Math.max(declaration.maxConnections, observed.total + 30) }, observed);
    assert.equal(evaluated.valid, true);
  } finally {
    connection.release();
    await pool.end();
  }
});
