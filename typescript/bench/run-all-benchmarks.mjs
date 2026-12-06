import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { spawnSync } from "node:child_process";

const phase1Out = process.env.TENANTDB_BENCHMARK_JSON_OUT || "benchmark-artifacts/typescript-sqlite-phase1-benchmark.json";
const phase6Out = process.env.TENANTDB_PHASE6_BENCHMARK_JSON_OUT || "benchmark-artifacts/typescript-phase6-benchmark.json";
if (path.resolve(phase1Out) === path.resolve(phase6Out)) {
  throw new Error(`Phase 1 and Phase 6 benchmark output paths must be distinct: ${phase1Out}`);
}

function run(script, benchmarkOut) {
  const result = spawnSync(process.execPath, [script], {
    stdio: "inherit",
    env: {
      ...process.env,
      TENANTDB_BENCHMARK_JSON_OUT: benchmarkOut,
      TENANTDB_PHASE6_BENCHMARK_JSON_OUT: phase6Out,
    },
  });
  if (result.status !== 0) process.exit(result.status ?? 1);
}

run("benchmarks/sqlite-phase1-bench.ts", phase1Out);
run("bench/run-benchmarks.mjs", phase6Out);
for (const [label, file] of [["phase1", phase1Out], ["phase6", phase6Out]]) {
  if (!existsSync(file)) throw new Error(`${label} benchmark JSON was not written to ${file}`);
  JSON.parse(readFileSync(file, "utf8"));
}
console.log(`benchmark outputs verified: phase1=${phase1Out} phase6=${phase6Out}`);
