# Requirement-to-code-to-conformance traceability matrix

This is the release-candidate summary. The normative vector-level matrix is `spec/conformance/traceability.md`; every vector file contains stable IDs and `specRef` metadata. TypeScript implementation references below are primary evidence locations, not exclusive locations.

| Phase/requirement area | TypeScript implementation | Executable evidence |
|---|---|---|
| Phase 0 canonical JSON, IDs, records, typed errors, cancellation | `src/core/*` | 91 core vectors (`TDB-CORE0-*`) in `test/conformance/core0.test.ts` |
| Module boundary / no cloud-Kubernetes leakage | `scripts/check-module-dag.mjs`, `test/package-boundaries/dag.test.ts` | `TDB-CORE0-BOUNDARY-001/002`, positive and negative checker tests |
| Artifact envelope `tdba1`/`tdbtar1` | `src/core/tdba1.ts`, streaming codec tests | core artifact/tar vectors plus unit streaming/tamper tests |
| SQLite provisioning, canonical paths, transactions, handles | `src/sqlite/*` | 24 sqlite-1 vectors (`TDB-SQL1-*`) and unit/integration tests |
| SQLite lifecycle/archive/export/delete/restore/erasure recovery | `src/sqlite/lifecycle.ts`, `artifact-factory.ts`, `embedded-registry.ts` | 38 sqlite-2 vectors (`TDB-SQLITE2-*`) |
| PostgreSQL strict SQL admission, roles, RLS, lifecycle | `src/postgres/*` | 32 executable postgres vectors (`TDB-PG3-MAND-*`), real PG 18 integration tests |
| Ownership, fencing, drain, movement state machine | `src/ownership/*`, `src/controlplane/movement-controller.ts` | 9 phase4 vectors (`TDB-PHASE4-*`) and movement integration tests |
| Redistribution, failover, object lifecycle, registry recovery | `src/controlplane/*`, `src/transfer/*` | 8 phase5 vectors (`TDB-PHASE5-*`) and phase5 integration tests |
| Routing/internal forwarding | `src/routing/index.ts` | phase4/5 integration plus `test/unit/phase6-security.test.ts` tenant/endpoint binding/replay tests |
| Capacity budgets | `src/sqlite/handle-manager.ts`, `src/postgres/budget.ts` | `test/integration/phase6-capacity.test.ts` |
| Chaos/recovery drills | deterministic `FailureInjector`, barriers/gates, recovery methods | `test/integration/phase6-chaos-recovery.test.ts` plus lifecycle crash vectors |
| Privacy/redaction/key custody/path traversal | `src/core/privacy.ts`, `src/transfer/key-provider.ts`, `src/sqlite/path-safety.ts`, object transport | `test/unit/phase6-security.test.ts` and privacy/artifact unit tests |
| Performance evidence | `bench/run-benchmarks.mjs`, `benchmarks/sqlite-phase1-bench.ts` | measured results in `docs/benchmarks.md` |

## TCK report summary

Current TypeScript conformance selection contains 202 executable vector documents: 91 core, 24 sqlite-1, 38 sqlite-2, 32 postgres, 9 phase4, and 8 phase5. The local full `npm test` baseline before Phase 6 passed 104/104 test files/cases including these vector suites. CI additionally emits normalized language reports and diffs TypeScript against Go for core, sqlite-1, sqlite-2, postgres, phase4, and phase5; report shape is governed by `spec/conformance/report-schema.json`. Skips are counted and silent absence is a failure. PostgreSQL vectors execute only when a PostgreSQL 18 test database URL is supplied.

Phase 6 adds implementation-level hardening/capacity/chaos tests but intentionally does not fabricate new conformance IDs without a specification/vector change.
