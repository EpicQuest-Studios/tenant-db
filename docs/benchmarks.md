# Phase 6 benchmark evidence

This page records measurements produced by `typescript/bench/run-benchmarks.mjs` (Phase 6). Phase 1 SQLite evidence is written separately through `TENANTDB_BENCHMARK_JSON_OUT`; Phase 6 evidence uses `TENANTDB_PHASE6_BENCHMARK_JSON_OUT`, so one run never overwrites the other. They are observations from one benchmark execution, not service-level objectives and not cross-machine claims.

## Method

Run:

```bash
cd typescript
npm run build
TENANTDB_PG_URL=postgres://postgres:postgres@127.0.0.1:55432/tenantdb \
  TENANTDB_BENCHMARK_JSON_OUT=/tmp/tenantdb-sqlite-phase1-benchmark.json \
  TENANTDB_PHASE6_BENCHMARK_JSON_OUT=/tmp/tenantdb-phase6-benchmark.json \
  npm run bench
```

The suite uses real SQLite databases, the real movement state machine and data plane, real local artifact publication, and a real PostgreSQL 18 server when `TENANTDB_PG_URL` is set. SQLite uses direct execution and multiple independent runtime instances with disjoint storage roots in one benchmark process. The noisy-neighbor case therefore measures in-process queue/event-loop/IO interference, not cgroup or multi-host isolation. Output JSON contains workload, hardware, runtime, and limitation metadata.

## Measured Results

Execution date: 2026-12-06. Hardware: macOS 23.6.0, x64, Intel Core i5-8259U 2.30 GHz, 8 logical CPUs, 16 GiB RAM. Runtime: Node.js v26.4.0. PostgreSQL: 18.7 on x86_64 Debian.

| Measurement | Workload | Result |
|---|---|---|
| SQLite multi-instance throughput | 3 independent runtimes, 40 sequential write+read transactions each, 120 operations total | 498.668 ms wall time; **240.64 operations/s** |
| SQLite victim latency isolated | count query, 60 iterations | p50 3.038 ms; p95 8.981 ms; p99 18.600 ms |
| SQLite victim latency interfered | same victim while neighbor ran 16 write transactions x 32 updates | p50 3.649 ms; p95 14.818 ms; p99 20.668 ms |
| Noisy-neighbor ratio | interfered p95 / isolated p95 | **1.650x** |
| SQLite online-backup export | small tenant database, uncompressed online backup artifact, 3 iterations | p50 160.072 ms; min 154.654 ms; max 162.006 ms |
| SQLite copy movement | real prefetch/final-copy movement through local filesystem staging, 16 KiB artifact | **674.797 ms**, completed with target activation |
| PostgreSQL strict read | strict-admission READ ONLY point-select transaction, 40 iterations, pool max 2 | p50 31.652 ms; p95 57.912 ms; p99 62.188 ms |
| PostgreSQL strict insert | strict-admission single-row INSERT transaction, 24 iterations, pool max 2 | p50 33.396 ms; p95 122.224 ms; p99 138.208 ms |
| Event-loop delay | whole benchmark process | mean 14.634 ms; p50 10.543 ms; p95 31.212 ms; p99 83.755 ms; max 273.678 ms |

The high PostgreSQL tail latency is local Docker/host scheduling noise plus strict transaction-admission work; it must not be generalized. The direct SQLite measurements include synchronous engine work on the benchmark process event loop. Worker/process-lane overhead is separately measured by `typescript/benchmarks/sqlite-phase1-bench.ts`.

## Future Targets

No numeric Draft 0.2.0 throughput or latency target is asserted here. Future targets should be chosen only after repeated measurements on production-like hardware, topology, data sizes, PostgreSQL distance/configuration, and isolation controls. In particular, do not revive the obsolete worker-thread `<500us` subtraction hypothesis: the current worker implementation is a terminable OS-process lane per open SQLite database and is measured directly.
