import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { cpus, totalmem, tmpdir, hostname, arch, platform, release } from "node:os";
import path from "node:path";
import { monitorEventLoopDelay, performance } from "node:perf_hooks";
import { randomBytes } from "node:crypto";
import { createStandaloneSqliteRuntime } from "../dist/controlplane/index.js";
import { createPhase4RealTestContext } from "../dist/testing/index.js";
import { createPostgresJsPool } from "../dist/postgres/driver.js";
import { bootstrapPostgresControlPlane, provisionPostgresTenant, activatePostgresTenant } from "../dist/postgres/control.js";
import { applyPostgresRlsPolicy } from "../dist/postgres/rls.js";
import { applyPostgresTenantTableGrants } from "../dist/postgres/roles.js";
import { PostgresTenantRuntime } from "../dist/postgres/runtime.js";

const integerEnv = (name, fallback) => {
  const value = process.env[name];
  if (value === undefined || value === "") return fallback;
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 1) throw new Error(`${name} must be a positive integer`);
  return parsed;
};
const config = {
  sqliteInstances: integerEnv("TENANTDB_BENCH_SQLITE_INSTANCES", 3),
  sqliteOpsPerInstance: integerEnv("TENANTDB_BENCH_SQLITE_OPS_PER_INSTANCE", 40),
  victimOps: integerEnv("TENANTDB_BENCH_VICTIM_OPS", 60),
  neighborWriteTransactions: integerEnv("TENANTDB_BENCH_NEIGHBOR_TX", 16),
  exportIterations: integerEnv("TENANTDB_BENCH_EXPORT_ITERATIONS", 3),
  pgReadIterations: integerEnv("TENANTDB_BENCH_PG_READ_ITERATIONS", 40),
  pgWriteIterations: integerEnv("TENANTDB_BENCH_PG_WRITE_ITERATIONS", 24),
};

function percentile(values, p) {
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1))];
}
function stats(samples) {
  return {
    iterations: samples.length,
    p50Ms: percentile(samples, 50),
    p95Ms: percentile(samples, 95),
    p99Ms: percentile(samples, 99),
    minMs: Math.min(...samples),
    maxMs: Math.max(...samples),
  };
}
async function measure(fn, iterations, warmup = 2) {
  for (let index = 0; index < warmup; index += 1) await fn(index);
  const samples = [];
  for (let index = 0; index < iterations; index += 1) {
    const started = performance.now();
    await fn(index);
    samples.push(performance.now() - started);
  }
  return stats(samples);
}
async function closeAll(closeables) {
  for (const close of closeables.reverse()) await close().catch(() => undefined);
}
async function provisionSqlite(root, name, rows = 32) {
  const storageRoot = path.join(root, name);
  mkdirSync(storageRoot, { recursive: true });
  const standalone = createStandaloneSqliteRuntime({ storageRoot, instanceId: `bench-${name}`, executionMode: "direct", idleCloseMs: 60_000 });
  const tenantId = `bench-${name}`;
  const values = Array.from({ length: rows }, (_, index) => `(${index + 1},'payload-${index}')`).join(",");
  const provisioned = await standalone.runtime.provisionTenant({
    tenantId,
    actorRef: "phase6-benchmark",
    reason: "phase6 benchmark fixture",
    targetSchemaVersion: 1n,
    desiredSchemaSql: `CREATE TABLE items(id INTEGER PRIMARY KEY, payload TEXT NOT NULL); INSERT INTO items(id,payload) VALUES${values};`,
  }, `bench-provision-${name}`);
  return { standalone, storageRoot, tenantId, databaseId: provisioned.databaseId, tenantKey: provisioned.tenant.tenantKey };
}

async function sqliteMultiInstance(root) {
  const fixtures = [];
  for (let index = 0; index < config.sqliteInstances; index += 1) fixtures.push(await provisionSqlite(root, `multi-${index}`, 16));
  try {
    const started = performance.now();
    await Promise.all(fixtures.map(async (fixture, instanceIndex) => {
      for (let operation = 0; operation < config.sqliteOpsPerInstance; operation += 1) {
        await fixture.standalone.runtime.withTenant(fixture.tenantId, (db) => db.transaction(async (tx) => {
          await tx.execute("UPDATE items SET payload=? WHERE id=?", [`op-${operation}`, (operation % 16) + 1]);
          return tx.query("SELECT payload FROM items WHERE id=?", [(operation % 16) + 1]);
        }));
      }
      return instanceIndex;
    }));
    const durationMs = performance.now() - started;
    const operations = config.sqliteInstances * config.sqliteOpsPerInstance;
    return {
      instances: config.sqliteInstances,
      operations,
      durationMs,
      throughputOperationsPerSecond: operations / (durationMs / 1000),
      topology: "multiple independent SqliteTenantRuntime instances in one benchmark process; direct execution; disjoint storage roots",
    };
  } finally {
    await closeAll(fixtures.map((fixture) => () => fixture.standalone.runtime.close()));
  }
}

async function sqliteNoisyNeighbor(root) {
  const victim = await provisionSqlite(root, "victim", 16);
  const neighbor = await provisionSqlite(root, "neighbor", 128);
  async function victimLatencies() {
    const samples = [];
    for (let index = 0; index < config.victimOps; index += 1) {
      const started = performance.now();
      await victim.standalone.runtime.withTenant(victim.tenantId, (db) => db.query("SELECT count(*) AS count FROM items"));
      samples.push(performance.now() - started);
    }
    return stats(samples);
  }
  try {
    for (let warmup = 0; warmup < 5; warmup += 1) await victim.standalone.runtime.withTenant(victim.tenantId, (db) => db.query("SELECT count(*) AS count FROM items"));
    const isolated = await victimLatencies();
    const neighborWork = (async () => {
      for (let txIndex = 0; txIndex < config.neighborWriteTransactions; txIndex += 1) {
        await neighbor.standalone.runtime.withTenant(neighbor.tenantId, (db) => db.transaction(async (tx) => {
          for (let row = 0; row < 32; row += 1) await tx.execute("UPDATE items SET payload=? WHERE id=?", [`noise-${txIndex}-${row}`, (row % 128) + 1]);
        }));
      }
    })();
    const interfered = await victimLatencies();
    await neighborWork;
    return {
      isolatedVictimQueryLatency: isolated,
      interferedVictimQueryLatency: interfered,
      interferenceRatioP95: interfered.p95Ms / isolated.p95Ms,
      workload: `victim count query x ${config.victimOps}; neighbor ${config.neighborWriteTransactions} write transactions x 32 updates; same benchmark process/direct execution`,
      limitation: "measures in-process direct-mode interference and event-loop/queue contention, not a multi-OS-process cgroup or IO-isolation claim",
    };
  } finally {
    await closeAll([() => victim.standalone.runtime.close(), () => neighbor.standalone.runtime.close()]);
  }
}

async function sqliteBackupLatency(root) {
  const fixture = await provisionSqlite(root, "backup", 128);
  try {
    if (fixture.standalone.runtime.lifecycle === undefined) throw new Error("lifecycle service unavailable");
    return await measure(async (index) => {
      await fixture.standalone.runtime.lifecycle.exportTenant(fixture.tenantId, {
        actorRef: "phase6-benchmark",
        reason: "measured online backup/export latency",
        method: "online-backup",
        compression: "none",
        integrityLevel: "quick",
      }, `bench-export-${index}-${randomBytes(4).toString("hex")}`);
    }, config.exportIterations, 0);
  } finally {
    await fixture.standalone.runtime.close().catch(() => undefined);
  }
}

async function sqliteMovementLatency(root) {
  const movementRoot = path.join(root, "movement");
  mkdirSync(movementRoot, { recursive: true });
  const context = await createPhase4RealTestContext(movementRoot, false);
  try {
    const startedMovement = await context.movements.startMovement({
      databaseId: context.databaseId,
      tenantKey: "018cc251-f400-7000-8000-000000000001",
      targetInstanceId: "instance-b",
      kind: "operator-move",
      reason: "phase6 measured movement latency",
    }, "bench-movement");
    const started = performance.now();
    const completed = await context.movements.runMovement(startedMovement.movementId);
    const durationMs = performance.now() - started;
    if (completed.state !== "completed") throw new Error(`movement benchmark did not complete: ${completed.state}`);
    return {
      durationMs,
      state: completed.state,
      artifactBytes: completed.bytesCopied?.toString(),
      topology: "real SQLite online-backup copy movement through local filesystem staging in one benchmark process",
    };
  } finally {
    await context.runtime.close().catch(() => undefined);
    context.registry.close();
  }
}

function runtimeUrl(url) {
  const parsed = new URL(url);
  parsed.username = "tenantdb_runtime";
  parsed.password = "runtimepass";
  return parsed.toString();
}

async function postgresBenchmark() {
  const databaseUrl = process.env.TENANTDB_PG_URL;
  if (!databaseUrl) return { skipped: true, reason: "TENANTDB_PG_URL is unset" };
  const suffix = randomBytes(5).toString("hex");
  const table = `p6_bench_${suffix}`;
  const tenantId = `pg-bench-${suffix}`;
  const operatorPool = createPostgresJsPool({ url: databaseUrl, applicationName: "tenantdb-p6-bench-operator", maxConnections: 1 });
  const connection = await operatorPool.reserve();
  let runtime;
  try {
    await bootstrapPostgresControlPlane(connection, { tenantdbRuntime: "runtimepass", tenantdbControl: "controlpass", tenantdbMigrator: "migratorpass", tenantdbAuditor: "auditorpass" });
    await connection.execute(`DROP TABLE IF EXISTS public."${table}"`);
    await connection.execute("SET ROLE tenantdb_owner");
    await connection.execute(`CREATE TABLE public."${table}"(id integer NOT NULL, tenant_id uuid NOT NULL, payload text NOT NULL)`);
    await connection.execute(`CREATE INDEX "${table}_tenant_idx" ON public."${table}"(tenant_id)`);
    await connection.execute("RESET ROLE");
    await applyPostgresTenantTableGrants(connection, "public", table);
    await applyPostgresRlsPolicy(connection, "public", table);
    const provisioned = await provisionPostgresTenant(connection, { tenantId, isolation: "postgres-query", activate: false, targetSchemaVersion: 1n });
    await activatePostgresTenant(connection, { tenantKey: provisioned.tenantKey, inventory: { tables: [{ table: `public.${table}`, tenantKeyColumn: "tenant_id", ownership: "tenant", includeInTenantExport: true }] }, actorRef: "phase6-benchmark", reason: "benchmark activation" });
    const versionRows = await connection.query("SELECT version() AS version");
    runtime = new PostgresTenantRuntime({ connection: { url: runtimeUrl(databaseUrl), applicationName: "tenantdb-p6-bench-runtime", maxConnections: 2 }, isolation: "postgres-query" });
    const context = { tenantId, tenantKey: provisioned.tenantKey, authenticatedPrincipalRef: "phase6-benchmark" };
    await runtime.withTenant(context, (db) => db.execute(`INSERT INTO ${table}(id,tenant_id,payload) VALUES($1,$2,$3)`, [0, provisioned.tenantKey, "seed"]));
    const read = await measure(async () => {
      await runtime.withTenant(context, (db) => db.transaction((tx) => tx.query(`SELECT payload FROM ${table} WHERE id=$1`, [0]), { readOnly: true }));
    }, config.pgReadIterations, 3);
    let writeId = 1;
    const write = await measure(async () => {
      writeId += 1;
      await runtime.withTenant(context, (db) => db.execute(`INSERT INTO ${table}(id,tenant_id,payload) VALUES($1,$2,$3)`, [writeId, provisioned.tenantKey, `write-${writeId}`]));
    }, config.pgWriteIterations, 1);
    return {
      skipped: false,
      serverVersion: String(versionRows[0]?.version ?? "unknown"),
      strictReadTransactionLatency: read,
      strictInsertTransactionLatency: write,
      workload: `${config.pgReadIterations} measured READ ONLY strict-admission point-select transactions and ${config.pgWriteIterations} measured strict-admission single-row INSERT transactions; postgres.js pool maxConnections=2`,
    };
  } finally {
    if (runtime !== undefined) await runtime.close().catch(() => undefined);
    await connection.execute(`DROP TABLE IF EXISTS public."${table}"`).catch(() => 0n);
    await connection.execute(`DELETE FROM tenantdb_control.tenant_identity WHERE tenant_id=$1`, [tenantId]).catch(() => 0n);
    connection.release();
    await operatorPool.end().catch(() => undefined);
  }
}

const eventLoopHistogram = monitorEventLoopDelay();
eventLoopHistogram.enable();
const startedAt = new Date().toISOString();
const started = performance.now();
const root = mkdtempSync(path.join(tmpdir(), "tenant-db-p6-bench-"));
let report;
try {
  const sqliteMulti = await sqliteMultiInstance(root);
  const noisyNeighbor = await sqliteNoisyNeighbor(root);
  const backup = await sqliteBackupLatency(root);
  const movement = await sqliteMovementLatency(root);
  const pg = await postgresBenchmark();
  eventLoopHistogram.disable();
  report = {
    benchmark: "tenant-db-phase6-typescript",
    schemaVersion: 1,
    measuredAtUtc: startedAt,
    measurementStatus: "measured-results-not-targets",
    hardware: {
      hostname: hostname().replace(/[^\w.-]/g, "-"),
      platform: platform(),
      osRelease: release(),
      arch: arch(),
      cpuCount: cpus().length,
      cpuModel: cpus()[0]?.model ?? "unknown",
      totalMemoryBytes: totalmem(),
    },
    runtime: {
      node: process.version,
      typescriptPackage: "@epicquest-studios/tenant-db",
      sqliteExecutionMode: "direct",
      postgresEnabled: process.env.TENANTDB_PG_URL !== undefined,
    },
    workload: config,
    measured: {
      sqliteMultiInstanceThroughput: sqliteMulti,
      sqliteNoisyNeighborInterference: noisyNeighbor,
      sqliteOnlineBackupExportLatency: backup,
      sqliteCopyMovementLatency: movement,
      postgresOperations: pg,
      eventLoopDelayMs: {
        meanMs: eventLoopHistogram.mean / 1e6,
        p50Ms: eventLoopHistogram.percentile(50) / 1e6,
        p95Ms: eventLoopHistogram.percentile(95) / 1e6,
        p99Ms: eventLoopHistogram.percentile(99) / 1e6,
        maxMs: eventLoopHistogram.max / 1e6,
      },
    },
    futureTargets: [
      "No numeric Draft 0.2.0 throughput/latency target is asserted by this report; capacity targets must be set from repeated production-like measurements.",
      "Worker/OS-process lane versus direct latency remains measured in typescript/benchmarks/sqlite-phase1-bench.ts and is not converted into the obsolete worker-thread subtraction hypothesis.",
    ],
    durationMs: performance.now() - started,
  };
} finally {
  rmSync(root, { recursive: true, force: true });
}
const encoded = `${JSON.stringify(report, (key, value) => typeof value === "bigint" ? value.toString() : value, 2)}\n`;
const out = process.env.TENANTDB_PHASE6_BENCHMARK_JSON_OUT ?? process.env.TENANTDB_BENCHMARK_JSON_OUT;
if (out !== undefined && out !== "") {
  mkdirSync(path.dirname(out), { recursive: true });
  writeFileSync(out, encoded);
}
process.stdout.write(encoded);
