# tenant-db

Tenant isolation, lifecycle, ownership, placement, movement, artifacts, and conformance infrastructure with TypeScript and Go implementations. The normative contracts are `SPEC.md`, `SPEC-SQLITE.md`, `SPEC-PG.md`, and binding documents.

## Repository layout

- `typescript/` — TypeScript implementation; package entry points are documented in `typescript/BINDING.md`.
- `go/` — Go implementation.
- `spec/conformance/` — shared executable vectors, schemas, and normative traceability.
- `scripts/check-module-dag.mjs` — module dependency/boundary checker.
- `docs/` — Phase 6 operations, capacity, benchmark, versioning, privacy, risk, and traceability documentation.
- `examples/multi-vm-compose/` — local orchestrated example assets.

## TypeScript verification

```bash
cd typescript
npm ci
npm run typecheck
npm run build
TENANTDB_PG_URL=postgres://postgres:postgres@127.0.0.1:55432/tenantdb npm test
npm run check:boundaries
cd ..
node scripts/check-module-dag.mjs
```

`TENANTDB_PG_URL` must reference a disposable PostgreSQL 18 database. Do not run tests against production data. The Node baseline is `>=24.15.0`; current local verification used Node `v26.4.0`.

## Benchmarks

```bash
cd typescript
npm run build
TENANTDB_PG_URL=postgres://postgres:postgres@127.0.0.1:55432/tenantdb \
  TENANTDB_BENCHMARK_JSON_OUT=/tmp/tenantdb-phase6-benchmark.json \
  node bench/run-benchmarks.mjs
```

Measured results and limitations are in `docs/benchmarks.md`. They are not universal performance targets.

## Operations documentation

Start with `docs/capacity-guidance.md`, the appropriate runbook in `docs/runbooks/`, `docs/gdpr-operations.md`, `docs/versioning-policy.md`, `docs/residual-risks.md`, and `docs/traceability-matrix.md`.

## Release-candidate status

This is Draft/alpha software (`0.2.0-alpha.0` in TypeScript). Kubernetes is optional and is not required by core or embedded artifacts. All deployment, compatibility, capacity, privacy, and failover claims require the executable evidence cited in the docs; do not treat examples as production certification.
