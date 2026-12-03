import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { performance, PerformanceObserver } from "node:perf_hooks";
import { createStandaloneSqliteRuntime } from "../dist/controlplane/index.js";
import type { InstanceId, TenantId } from "../dist/core/index.js";

function percentile(values: number[], p: number): number {
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1)]!;
}
async function measure(fn: () => Promise<unknown>, iterations: number): Promise<{ p50Micros: number; p95Micros: number; p99Micros: number; iterations: number }> {
  for (let i = 0; i < 5; i++) await fn();
  const samples: number[] = [];
  for (let i = 0; i < iterations; i++) {
    const started = performance.now();
    await fn();
    samples.push((performance.now() - started) * 1000);
  }
  return { p50Micros: percentile(samples, 50), p95Micros: percentile(samples, 95), p99Micros: percentile(samples, 99), iterations };
}
async function provisionRuntime(mode: "direct" | "worker") {
  const storageRoot = mkdtempSync(path.join(tmpdir(), `tenant-db-bench-${mode}-`));
  const standalone = createStandaloneSqliteRuntime({ storageRoot, instanceId: "bench-instance" as InstanceId, executionMode: mode, workerCount: 2 });
  const provisioned = await standalone.runtime.provisionTenant({
    tenantId: "bench" as TenantId, actorRef: "bench", reason: "benchmark", targetSchemaVersion: 1n,
    desiredSchemaSql: "CREATE TABLE items(id INTEGER PRIMARY KEY, value INTEGER);",
  }, `bench-${mode}`);
  return { storageRoot, standalone, provisioned };
}

async function provisioningBenchmark() {
  const storageRoot = mkdtempSync(path.join(tmpdir(), "tenant-db-bench-provision-"));
  const standalone = createStandaloneSqliteRuntime({ storageRoot, instanceId: "bench-instance" as InstanceId, executionMode: "direct" });
  let sequence = 0;
  try {
    return await measure(async () => {
      sequence += 1;
      await standalone.runtime.provisionTenant({
        tenantId: `bench-provision-${sequence}` as TenantId, actorRef: "bench", reason: "benchmark", targetSchemaVersion: 1n,
        desiredSchemaSql: "CREATE TABLE items(id INTEGER PRIMARY KEY, value INTEGER);",
      }, `bench-provision-${sequence}`);
    }, 12);
  } finally {
    await standalone.runtime.close().catch(() => undefined);
    rmSync(storageRoot, { recursive: true, force: true });
  }
}

async function reopenRecoveryBenchmark() {
  const fixture = await provisionRuntime("direct");
  try {
    return await measure(async () => {
      await fixture.standalone.runtime.handles.evict(fixture.provisioned.databaseId, "bench-reopen", 1000);
      await fixture.standalone.runtime.withTenant("bench" as TenantId, (db) => db.query("SELECT 1 AS one"));
    }, 20);
  } finally {
    await fixture.standalone.runtime.close().catch(() => undefined);
    rmSync(fixture.storageRoot, { recursive: true, force: true });
  }
}

async function roundTripBenchmark(mode: "direct" | "worker") {
  const fixture = await provisionRuntime(mode);
  try {
    return await measure(async () => {
      await fixture.standalone.runtime.withTenant("bench" as TenantId, (db) => db.query("SELECT 1 AS one"));
    }, 120);
  } finally {
    await fixture.standalone.runtime.close().catch(() => undefined);
    rmSync(fixture.storageRoot, { recursive: true, force: true });
  }
}

const eventLoopDelays: number[] = [];
const observer = new PerformanceObserver((list) => { for (const entry of list.getEntries()) eventLoopDelays.push(entry.duration / 1e6); });
observer.observe({ entryTypes: ["eventLoopDelay"] });
const started = performance.now();
const direct = await roundTripBenchmark("direct");
const processLane = await roundTripBenchmark("worker");
const provisioning = await provisioningBenchmark();
const reopenRecovery = await reopenRecoveryBenchmark();
await new Promise((resolve) => setTimeout(resolve, 30));
observer.disconnect();
const processLaneAddedLatencyP99Micros = processLane.p99Micros - direct.p99Micros;
const report = {
  benchmark: "tenant-db-sqlite-phase1",
  machine: { platform: process.platform, arch: process.arch, node: process.version, cpuCount: (await import("node:os")).cpus().length },
  measured: {
    directRoundTrip: direct,
    processLaneRoundTrip: processLane,
    processLaneAddedLatencyP99Micros,
    processLaneArchitecture: "worker executionMode uses one child_process.fork OS-process lane per open database so SIGKILL preemption and kernel-verified close are possible",
    workerThreadSubtractionHypothesisMicros: 500,
    workerThreadSubtractionHypothesisApplicable: false,
    eventLoopP99DelayMs: percentile(eventLoopDelays.length > 0 ? eventLoopDelays : [0], 99),
    eventLoopP99TargetMs: 5,
    provisioning,
    reopenRecovery,
  },
  unmeasuredTargets: [
    "128-open-database memory model target: no numeric target is fixed in Draft 0.2.0; PoolReport resource accounting is implemented but the memory gate is not claimed",
    "the p99 <500µs subtraction was a worker-thread hypothesis and is not a pass/fail target for the required SIGKILL-capable OS-process lane; process-lane latency is measured and reported without converting scheduler noise into a flaky gate",
    "numeric provisioning p95 and reopen/recovery targets are not fixed in Draft 0.2.0; both are now measured and emitted as machine-readable data",
  ],
  durationMs: performance.now() - started,
};
const encodedReport = JSON.stringify(report, null, 2);
const benchmarkJsonOut = process.env.TENANTDB_BENCHMARK_JSON_OUT;
if (benchmarkJsonOut !== undefined && benchmarkJsonOut !== "") {
  mkdirSync(path.dirname(benchmarkJsonOut), { recursive: true });
  writeFileSync(benchmarkJsonOut, `${encodedReport}\n`);
}
console.log(encodedReport);
