# Requirement-to-code-to-conformance traceability matrix

This is the release-candidate summary. The normative vector-level matrix is `spec/conformance/traceability.md`; every vector file contains stable IDs and `specRef` metadata. The table intentionally names both reference implementations and the machine-readable evidence produced by both. Implementation references are primary evidence locations, not exclusive locations.

| Phase / requirement area | TypeScript implementation | Go implementation | TypeScript executable evidence | Go executable evidence / machine-readable report |
|---|---|---|---|---|
| Phase 0 canonical JSON, IDs, records, typed errors, cancellation | `typescript/src/core/*` | `go/core/*` | 91 core vectors (`TDB-CORE0-*`) via `npm test` / `test/conformance/core0.test.ts` | `go test ./core ./conformance`; normalized report with `go run ./tck/cmd/core0report -out <report.json> <vector-dir>` |
| Module boundary / no cloud-Kubernetes leakage | `scripts/check-module-dag.mjs`, `typescript/test/package-boundaries/dag.test.ts` | `go` package layout plus boundary-conscious imports | `TDB-CORE0-BOUNDARY-001/002`; `node scripts/check-module-dag.mjs` | `go test ./...`; CI cross-language report comparison |
| Artifact envelopes `tdba1` / `tdbtar1` | `typescript/src/core/tdba1.ts`, `typescript/src/core/tdbtar1.ts` | `go/core/tdba1.go`, `go/core/tdbtar1*.go` | core artifact/tar vectors plus streaming/tamper unit tests | `go test ./core`; artifact exchange harnesses under `go/tck/cmd/sqliteartifactexchange` and `postgresartifactexchange` |
| SQLite provisioning, canonical paths, transactions, handles | `typescript/src/sqlite/*` | `go/sqlite/*` | 24 sqlite-1 vectors (`TDB-SQL1-*`) and integration tests | `go test ./sqlite`; `go run ./tck/cmd/sqlite1report -out <report.json> <vector-dir>` |
| SQLite lifecycle/archive/export/delete/restore/erasure recovery | `typescript/src/sqlite/lifecycle.ts`, `artifact-factory.ts`, `embedded-registry.ts` | `go/controlplane/{backup,export_download,delete_purge,restore,registry_recovery}.go`, `go/sqlite/*` | 38 sqlite-2 vectors (`TDB-SQLITE2-*`) | `go test ./controlplane ./sqlite`; `go run ./tck/cmd/sqlite2report -out <report.json> <vector-dir>` |
| PostgreSQL strict SQL admission, roles, RLS, lifecycle, connection budget | `typescript/src/postgres/*` | `go/postgres/*` | 32 executable postgres vectors (`TDB-PG3-MAND-*`) and real PostgreSQL 18 integration tests | `go test ./postgres` with a disposable database; `go run ./tck/cmd/postgresreport -out <report.json> <vector-dir>` |
| Ownership, fencing, drain, movement state machine | `typescript/src/ownership/*`, `typescript/src/controlplane/movement*.ts` | `go/ownership/*`, `go/controlplane/movement*.go`, `distributed_movement.go` | 9 phase4 vectors (`TDB-PHASE4-*`) and movement integration tests | `go test ./ownership ./controlplane`; `go run ./tck/cmd/phase4report -out <report.json> <vector-dir>` |
| Redistribution, failover, object lifecycle, registry recovery | `typescript/src/controlplane/*`, `typescript/src/transfer/*` | `go/controlplane/redistribution.go`, `registry_rebuild.go`, `instance_lifecycle.go`, `go/transfer/*` | 8 phase5 vectors (`TDB-PHASE5-*`) and phase5 integration tests | `go test ./controlplane ./transfer`; `go run ./tck/cmd/phase5report -out <report.json> <vector-dir>` |
| Routing and internal forwarding | `typescript/src/routing/index.ts` | `go/routing/*` | forwarding tenant/endpoint-binding, replay, mutation, and cache-exhaustion tests in `test/unit/phase6-security.test.ts` | `go test ./routing`; phase4/phase5 machine-readable parity reports |
| Placement resolution and namespace geometry | `typescript/src/placement/index.ts` | `go/placement/*` | phase4/5 integration tests and unit geometry tests | `go test ./placement`; `go run ./tck/cmd/phase4report -out <report.json> <vector-dir>` |
| Schema reconciliation | `typescript/src/reconciler/*` | `go/reconciler/*` | reconciler unit/TCK integration coverage | `go test ./reconciler` |
| Capacity budgets and bounded handles | `typescript/src/sqlite/handle-manager.ts`, `typescript/src/postgres/budget.ts` | `go/controlplane/capacity.go`, `go/postgres/budget.go` | `test/integration/phase6-capacity.test.ts` | `go test ./controlplane ./postgres` |
| Chaos/recovery drills and deterministic fault injection | `typescript/src/testing/failure-injection.ts`, lifecycle recovery methods | `go/core/crash_fault.go`, `go/controlplane/phase6_chaos_test.go` | `test/integration/phase6-chaos-recovery.test.ts` plus lifecycle crash vectors | `go test ./controlplane` |
| Privacy/redaction/key custody/path traversal | `typescript/src/core/privacy.ts`, `typescript/src/transfer/key-provider.ts`, `typescript/src/sqlite/path-safety.ts` | `go/core/privacy*.go`, `keyprovider.go`, transfer/postgres privacy files | `test/unit/phase6-security.test.ts`, privacy/artifact unit tests | `go test ./core ./controlplane ./postgres` |
| Performance evidence | `typescript/bench/run-benchmarks.mjs`, `typescript/benchmarks/sqlite-phase1-bench.ts` | `go/*/phase6_benchmark_test.go`, `go/benchmarks/*` | distinct `TENANTDB_BENCHMARK_JSON_OUT` (Phase 1) and `TENANTDB_PHASE6_BENCHMARK_JSON_OUT` (Phase 6) JSON files; `docs/benchmarks.md` | `go test ./benchmarks -run '^$' -bench . -benchtime=20x` plus `go test ./sqlite ./controlplane ./routing -run '^$' -bench . -benchmem`; CI uploads separate artifacts |

## Machine-readable Phase 4 and Phase 5 parity evidence

CI generates normalized language reports governed by `spec/conformance/report-schema.json` and diffs TypeScript against Go. The canonical local commands are:

```bash
# TypeScript reports are emitted by the TCK runners during npm test/CI;
# see .github/workflows/ci.yml for the exact output environment variables.

# Go reports
cd go
go run ./tck/cmd/phase4report -out /tmp/go-phase4-report.json ../spec/conformance/vectors/phase4
go run ./tck/cmd/phase5report -out /tmp/go-phase5-report.json ../spec/conformance/vectors/phase5
```

A passing parity claim requires both reports to exist, validate against the report schema, contain the same required vector IDs, and have no silently missing vectors. Counting skips is required; absence is failure.

## TCK report summary

Current TypeScript conformance selection contains 202 executable vector documents: 91 core, 24 sqlite-1, 38 sqlite-2, 32 postgres, 9 phase4, and 8 phase5. CI emits normalized language reports and diffs TypeScript against Go for core, sqlite-1, sqlite-2, postgres, phase4, and phase5. PostgreSQL vectors execute only when a PostgreSQL 18 test database URL is supplied.

Phase 6 adds implementation-level hardening/capacity/chaos tests but intentionally does not fabricate new conformance IDs without a specification/vector change.
