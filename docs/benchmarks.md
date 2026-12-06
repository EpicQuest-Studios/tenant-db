# Benchmark evidence

This page consolidates the current TypeScript and Go benchmark evidence. These are observations from specific local executions, not service-level objectives, universal throughput claims, or cross-machine promises. Measured results and future targets are deliberately separated.

## TypeScript measurements

### Method and environment

Commands:

```bash
cd typescript
npm run build
TENANTDB_PG_URL=postgres://postgres:postgres@127.0.0.1:55432/tenantdb \
  TENANTDB_BENCHMARK_JSON_OUT=/tmp/tenantdb-sqlite-phase1-benchmark.json \
  TENANTDB_PHASE6_BENCHMARK_JSON_OUT=/tmp/tenantdb-phase6-benchmark.json \
  npm run bench
```

`npm run bench` runs `benchmarks/sqlite-phase1-bench.ts` and `bench/run-benchmarks.mjs` through `bench/run-all-benchmarks.mjs`. The Phase 1 and Phase 6 output paths must be distinct so one report cannot overwrite the other.

The suite uses real SQLite databases, the real movement state machine and data plane, real local artifact publication, and a real PostgreSQL 18 server when `TENANTDB_PG_URL` is set. SQLite uses direct execution and multiple independent runtime instances with disjoint storage roots in one benchmark process. The noisy-neighbor case therefore measures in-process queue/event-loop/IO interference, not cgroup or multi-host isolation. Output JSON contains workload, hardware, runtime, and limitation metadata.

Execution date: 2026-12-06. Hardware: macOS 23.6.0, x64, Intel Core i5-8259U 2.30 GHz, 8 logical CPUs, 16 GiB RAM. Runtime: Node.js v26.4.0. PostgreSQL: 18.7 on x86_64 Debian.

### Measured results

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

## Go measurements

### Method and environment

Commands run from `go/`:

```bash
go test -bench=. -benchmem -benchtime=500ms ./sqlite ./controlplane ./routing
TENANTDB_PG_URL=postgres://postgres:postgres@127.0.0.1:55433/tenantdb \
  go test -bench=. -benchmem -benchtime=500ms ./postgres
```

Both commands exited successfully. Because `-run` was not used in the recorded execution, each package's normal tests ran before its benchmarks; package wall-clock lines below therefore include tests as well as benchmarks. The commands above are the measurement commands; CI uses `-run '^$'` when it wants benchmark-only execution.

Execution date: 2026-12-06. Host: macOS Darwin 23.6.0 (`Darwin Kernel Version 23.6.0: Thu Dec 19 20:44:50 PST 2024; root:xnu-10063.141.1.703.2~1/RELEASE_X86_64`), x86_64. Hardware: Intel Core i5-8259U 2.30 GHz, 8 logical CPUs, 16 GiB RAM (17,179,869,184 bytes). Runtime: `go version go1.27.3 darwin/amd64`; benchmark output reported `goos: darwin`, `goarch: amd64`, and suffix `-8`. PostgreSQL measurements used the loopback Docker container `tenantdb-pg-go` published as `127.0.0.1:55433`; Docker server 29.1.3; server version `PostgreSQL 18.7 (Debian 18.7-1.pgdg13+5) on x86_64-pc-linux-gnu, compiled by gcc (Debian 14.2.0-19) 14.2.0, 64-bit`.

### SQLite package

| Benchmark | Workload | Iterations | Exact measured result |
|---|---|---:|---|
| `BenchmarkSQLiteMultiInstanceThroughput-8` | Four independent embedded SQLite owners with separate managers and storage roots; parallel one-row `INSERT` write transactions | 7644 | `76719 ns/op`, `1940 B/op`, `39 allocs/op` |
| `BenchmarkSQLiteNoisyNeighborVictimLatency/isolated-8` | Victim read-only transaction executing `SELECT count(*)` without the noisy writer | 10000 | `56689 ns/op`, `3233 B/op`, `64 allocs/op` |
| `BenchmarkSQLiteNoisyNeighborVictimLatency/interfered-8` | Same victim read-only count transaction while a separate tenant database continuously wrote batches of 32 inserts | 10000 | `50306 ns/op`, `3945 B/op`, `86 allocs/op` |
| `BenchmarkSQLiteOpenDatabaseChurn-8` | Rotation across eight tenant files under an open-database budget of eight; open, close, and evict per operation | 336 | `1900624 ns/op`, `27298 B/op`, `464 allocs/op` |

The isolated victim mean was higher than the interfered victim mean in this single execution. No noisy-neighbor ratio or isolation effectiveness claim is derived from that ordering.

`go test` package result: `ok github.com/EpicQuest-Studios/tenant-db/go/sqlite 8.570s`.

### Control-plane package

| Benchmark | Workload | Iterations | Exact measured result |
|---|---|---:|---|
| `BenchmarkBackupTenantLatency-8` | Complete production backup path for a standalone tenant table containing 128 rows: owner-scoped maintenance lease, SQLite online backup, uncompressed `tdba1` envelope publication, transport verification, and artifact catalog write; setup/provisioning excluded | 4 | `138955052 ns/op`, `25447 stored-bytes`, `388886 B/op`, `3043 allocs/op` |
| `BenchmarkMovementCopyLatency-8` | Complete real participating-source copy movement for a fresh one-row database: freeze/drain/checkpoint, post-freeze online backup, immutable `tdba1` artifact publication, target restore/validation, ownership compare-and-swap, target publication, and source quarantine; fresh provisioning/setup excluded | 1 | `608746191 ns/op`, `1845440 B/op`, `16597 allocs/op` |

`go test` package result: `ok github.com/EpicQuest-Studios/tenant-db/go/controlplane 17.888s`.

### Routing package

| Benchmark | Workload | Iterations | Exact measured result |
|---|---|---:|---|
| `BenchmarkForwardingOverhead/direct-handler-8` | Direct in-process endpoint handler invocation baseline | 8045368 | `83.32 ns/op`, `192 B/op`, `2 allocs/op` |
| `BenchmarkForwardingOverhead/authenticated-forward-once-8` | Authenticated forwarding boundary with a unique request id per operation, tenant/endpoint-bound HMAC proof validation, trust-domain-wide replay consumption, internal authentication hook, cancellation propagation, and streamed-body handoff | 124034 | `5950 ns/op`, `1871 B/op`, `42 allocs/op` |
| `BenchmarkRouteDecision-8` | Placement resolution and fail-closed local-owner route decision construction for an active locally owned tenant | 14131741 | `63.55 ns/op`, `48 B/op`, `1 allocs/op` |

`go test` package result: `ok github.com/EpicQuest-Studios/tenant-db/go/routing 2.864s`.

### PostgreSQL package

| Benchmark | Workload | Iterations | Exact measured result |
|---|---|---:|---|
| `BenchmarkPostgresStrictTenantWrite-8` | Production tenant-scoped strict write path against the loopback PostgreSQL container: pool acquisition, transaction-scoped lifecycle advisory lock, tenant GUC installation, SQL validation, RLS enforcement, single-row `INSERT`, commit, and connection return; runtime pool maximum 2 connections | 81 | `8680849 ns/op`, `16073 B/op`, `284 allocs/op` |
| `BenchmarkPostgresPooledTenantInterleaving-8` | Parallel read-only `SELECT count(*)` transactions for two tenants sharing the strict runtime pool, maximum 2 connections | 141 | `3906915 ns/op`, `12445 B/op`, `220 allocs/op` |

`go test` package result: `ok github.com/EpicQuest-Studios/tenant-db/go/postgres 14.100s`.

## Future targets

No numeric Draft 0.2.0 throughput, latency, allocation, movement, backup, or noisy-neighbor target is asserted here. Future targets should be chosen only after repeated measurements on production-like hardware, topology, data sizes, PostgreSQL distance/configuration, kernel scheduling, and tenant isolation controls.

In particular:

- do not convert these single-host observations into service-level objectives or cross-machine claims;
- do not revive the obsolete worker-thread `<500us` subtraction hypothesis: the current TypeScript worker implementation is a terminable OS-process lane per open SQLite database and is measured directly;
- redistribution throughput, drain time, copy time, restore time, reopen time, movement amplification, failover RTO/RPO, and unrelated-tenant impact require production-like repeated measurement before any target is credible.
