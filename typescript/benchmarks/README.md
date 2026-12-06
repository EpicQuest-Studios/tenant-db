# TypeScript benchmark harness

Run the full TypeScript benchmark entry point from `typescript/`:

```bash
npm run bench
```

`npm run bench` builds the package, then runs:

1. `benchmarks/sqlite-phase1-bench.ts`, controlled by `TENANTDB_BENCHMARK_JSON_OUT`;
2. `bench/run-benchmarks.mjs`, controlled by `TENANTDB_PHASE6_BENCHMARK_JSON_OUT`.

The two output paths must be distinct. `bench/run-all-benchmarks.mjs` verifies that both JSON reports exist and parse. PostgreSQL portions require `TENANTDB_PG_URL` to reference a disposable PostgreSQL 18 database.

Current measured results, environment metadata, and limitations are consolidated in [`../../docs/benchmarks.md`](../../docs/benchmarks.md). Do not treat the harness output as a service-level objective without repeated production-like measurements.
