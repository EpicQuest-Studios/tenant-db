# tenant-db TypeScript-First Implementation Plan

Status: **Draft 0.2.0**  
Date: 2026-12-02  
Normative inputs: `SPEC.md`, `SPEC-SQLITE.md`, `SPEC-PG.md` Draft 0.2.0

This plan sequences implementation. It does not relax or replace normative behavior. TypeScript is implemented first for integration speed, but **Go parity is a same-phase release gate**, not a later informal port. A phase is incomplete if an advertised feature passes in TypeScript but not Go.

---

## 1. Repository layout

The repository is one implementation workspace containing both languages and shared conformance assets:

```text
tenant-db/
  SPEC.md
  SPEC-SQLITE.md
  SPEC-PG.md
  PLAN.md

  spec/
    conformance/
      README.md
      vector-schema.json
      vectors/
        core/
        sqlite/
        postgres/
        ownership/
        movement/
        lifecycle/
        privacy/
    compatibility/
      sqlite/
      artifacts/
      registry/

  typescript/
    package.json
    BINDING.md
    src/
      core/
      sqlite/
      postgres/
      ownership/
      placement/
      transfer/
      routing/
      reconciler/
      controlplane/
      adapters/
        embedded-static/
        local-sqlite-registry/
        postgres-registry/
        local-fs-transfer/
        object-storage-transfer/
        litestream/
        docker-compose/
        kubernetes/
      testing/
    test/
      unit/
      conformance/
      integration/
      benchmarks/
      package-boundaries/

  go/
    go.mod
    BINDING.md
    core/
    sqlite/
    postgres/
    ownership/
    placement/
    transfer/
    routing/
    reconciler/
    controlplane/
    adapters/
      embeddedstatic/
      localsqliteregistry/
      postgresregistry/
      localfstransfer/
      objectstoragetransfer/
      litestream/
      dockercompose/
      kubernetes/
    testing/
    testdata/
    conformance/
    integration/
    benchmarks/

  examples/
    standalone-node/
    embedded-go/
    docker-compose/
    kubernetes/

  scripts/
    check-module-dag.*
    check-boundaries.*
    check-sqlite-compat.*
    conformance-report.*
```

### 1.1 Packaging policy

1. TypeScript publishes one npm package `@epicquest-studios/tenant-db` with canonical subpath exports: `@epicquest-studios/tenant-db` (core + runtime composition), `@epicquest-studios/tenant-db/sqlite`, `@epicquest-studios/tenant-db/postgres`, `@epicquest-studios/tenant-db/testing`, and optional `@epicquest-studios/tenant-db/adapters/*` (matching `src/postgres` and `go/postgres`). Do not fragment into a premature npm workspace merely to mimic modules.
2. Heavy optional integrations are optional peer dependencies and/or separately published optional packages only when dependency weight requires it. Kubernetes/cloud SDKs must never be transitive dependencies of core or embedded usage.
3. Go publishes module `github.com/EpicQuest-Studios/tenant-db/go`. Optional adapters live in subpackages so importing core does not compile optional integrations; separate nested modules may be introduced only when their dependency weight justifies the complexity.
4. Internal module boundaries follow `SPEC.md` §4. Package-boundary tests are mandatory CI gates, not documentation aspirations.
5. Shared conformance vectors are language-neutral JSON/JSONL and are versioned independently of release tags.

---

## 2. Language binding deliverables

`typescript/BINDING.md` must define at minimum:

- supported Node versions (`>=24.15.0`, Node 26 LTS preferred), TypeScript versions, module formats, build outputs, subpath exports;
- exact class/interface/type names and public package structure;
- exact `AbortSignal`, async iterator/stream, worker lifecycle, callback scoping, timeout, and close semantics;
- error classes/codes/serialization, bigint/int64 representation, result types;
- transaction/nesting/read-only/raw-SQL options;
- worker/direct mode selection and resource configuration;
- artifact streams and observability hooks;
- compile-time/package-boundary verification.

`go/BINDING.md` must define at minimum:

- module path, Go minimum `1.26`, supported stable versions, supported drivers;
- package names and public API shape;
- `context.Context` requirements, `database/sql` integration, connection pinning, rows/iterator scoping;
- sentinel errors, `%w` unwrapping, typed error details, cancellation/deadline mapping;
- integer/time/duration representation;
- transaction/nesting/read-only/raw-SQL options;
- artifact readers/writers and observability hooks;
- package-boundary verification.

Both bindings must consume identical stable error codes, state strings, canonical record field names, hash artifacts, and conformance vector outcomes.

---

## 3. Phase overview

| Phase | TypeScript focus | Go parity gate | Primary release meaning |
|---|---|---|---|
| 0 | Binding/skeleton/conformance harness | Same | Contracts executable, DAG enforced |
| 1 | Embedded SQLite foundation | Same | Single-process DATABASE-mode CRUD/provisioning |
| 2 | SQLite lifecycle/artifact/privacy | Same | Archive/export/download/restore/delete/erase locally |
| 3 | PostgreSQL tenant runtime | Same | Strong QUERY RLS and honest SCHEMA namespace mode |
| 4 | Local SQLite distribution | Same | Same-machine ownership/movement/redistribution |
| 5 | Multi-machine distribution/DR integrations | Same | PostgreSQL registry, object artifacts, restore failover, optional Litestream/Kubernetes |
| 6 | Hardening and production evidence | Same | Load, failure drills, documentation, release candidate |

No phase may advertise conformance for a feature whose specification/TCK row is not implemented in both languages.

---

## 4. Phase 0 — Contracts, workspace, and executable conformance skeleton

### Entry

- `SPEC.md`, `SPEC-SQLITE.md`, `SPEC-PG.md`, and this plan are accepted.
- No production API compatibility promise exists yet.

### TypeScript deliverables

1. npm package skeleton with subpath exports and strict build/lint/typecheck.
2. `typescript/BINDING.md` first complete draft.
3. Core records/enums/canonical JSON/int64 timestamp implementation.
4. Typed errors and serialization.
5. Module-boundary checker proving core/adapters dependency direction.
6. TCK runner reading shared vectors, deterministic barriers, fake clocks, and failure-injection hooks.
7. CI jobs for supported Node minimum and preferred LTS.

### Go parity deliverables

1. Go module/package skeleton following the same DAG.
2. `go/BINDING.md` first complete draft.
3. Equivalent canonical serialization/errors/types.
4. TCK runner and deterministic barrier/failure-injection hooks.
5. CI jobs for Go minimum 1.26 and current stable.

### Shared conformance deliverables

1. Vector schema with applicability matrix: capability, mode, backend, deployment profile, language.
2. Core serialization/error/cancellation vectors.
3. Package-boundary vectors/checks.
4. Artifact-envelope golden bytes and rejection vectors.
5. Initial traceability matrix from specification section to stable test IDs.

### Verification gate

- Both runners produce identical machine-readable outcomes for vectors marked `core-0`.
- Package DAG checks fail intentionally when a deliberate test import violates direction.
- Benchmark scaffolding exists but reports **no measured performance claims yet**.

---

## 5. Phase 1 — Embedded SQLite foundation

### Entry

Phase 0 gates pass. The verified `schema-reconciler` baseline (`@epicquest-studios/schema-reconciler-{core,sqlite,postgresql}` in TypeScript and `github.com/EpicQuest-Studios/schema-reconciler/go` in Go, providing `ObjectFilter`, PG `relrowsecurity` + `relforcerowsecurity`, engine-evaluated `desiredFingerprint`, and the SQLite dialect) is wired, and the common-denominator SQLite version feature set supported by both selected drivers (`node:sqlite` and `modernc.org/sqlite`) is confirmed. TypeScript consumes the versioned local release tarballs under `typescript/vendor/`. Go must build without a sibling checkout: because upstream has the repository-root tag `v0.11.0` rather than a nested-module `go/v...` tag, Go pins the reviewed upstream SQLite-capable commit as immutable pseudo-version `v0.0.0-20261201183637-a04155fae900` in `go.mod`/`go.sum` until upstream publishes a proper nested-module semver tag. No external `replace`, `go.work`, or sibling source tree is part of the Go build contract.

### TypeScript deliverables

1. `node:sqlite` adapter with feature detection for `Database`/`DatabaseSync` and `sqlite.backup`.
2. `direct` and `worker` execution modes, deterministic worker affinity, bounded queues, cancellation, close lifecycle.
3. Handle manager: singleflight, typed leases, statement-cache ownership, eviction/drain/close, close verification, resource accounting.
4. Pragmas, WAL, path safety, internal `_tenant_db_*` metadata version 1.
5. Tenant provisioning and activation for `sqlite-database` in `standalone-single-process`.
6. Scoped transaction API, `BEGIN IMMEDIATE`, nested savepoints, explicit read-only option.
7. Minimal embedded `TenantDirectory` and embedded/static ownership records sufficient to enforce lifecycle state, epochs, deletion fencing, and reactivation validation. This is intentionally earlier than full distribution because provisioning/deletion already depend on it.
8. schema-reconciler SQLite executor for one database, version state, ignored `_tenant_db_*` objects, and schema-freeze validation hooks that become externally visible when movement is enabled.
9. Basic `sqlite-query` constrained query-builder/data-access profile only if vector applicability is ready; arbitrary raw SQL is explicitly privileged.

### Go parity deliverables

1. `modernc.org/sqlite` adapter and `database/sql`-aligned integration.
2. `MaxOpenConns(1)`/`MaxIdleConns(1)` correctness profile and pinned connection executor.
3. Same handle/provisioning/transaction/reconciler behavior.
4. Same embedded registry schema bytes/compatibility behavior as TypeScript.

### Conformance

- Open/close/eviction/cancellation/singleflight/deletion races.
- Transaction rollback/savepoint/foreign keys/int64/blob/Unicode.
- Metadata and cross-language SQLite compatibility.
- schema-reconciler unit convergence, rollback-on-close, ignored objects.
- Lifecycle admission for provisioning/active/deleting/deleted.

### Benchmark evidence

Benchmarks must report measured results and machine/runtime configuration. Initial **targets, not claims**:

| Target hypothesis | Target | Measurement status initially |
|---|---:|---|
| Worker round-trip added latency, small transaction | p99 < 500 µs vs direct | worker-thread hypothesis only; not applied as a process-lane gate |
| OS-process lane round-trip latency, small transaction | measured baseline, no fixed Draft 0.2.0 target | measured with machine/runtime metadata |
| Event-loop p99 delay under declared workload | < 5 ms | unmeasured target |
| 128 open databases memory/page-cache arithmetic | within model + measured overhead | unmeasured target |
| Tenant provisioning p95 for simple schema | target to be set after first measurement | unmeasured |
| 500 reopen/recovery benchmark | target to be set after first measurement | unmeasured |

TypeScript `worker` execution mode is implemented with a dedicated terminable OS-process lane per open database because `node:sqlite` is synchronous and worker-thread termination cannot preempt native SQLite work. Benchmarks therefore report measured direct versus process-lane latency plus machine/runtime JSON honestly. They must not subtract independently noisy direct and lane percentiles and then fail on the legacy `<500µs` worker-thread hypothesis; that hypothesis is evidence input for future optimization, not a Phase 1 pass/fail gate.

### Exit gate

Single-process embedded SQLite DATABASE mode is usable in both languages with lifecycle fencing and conformance evidence. QUERY mode may be explicitly marked partial or deferred, but no false isolation claim.

---

## 6. Phase 2 — SQLite artifacts, lifecycle, and privacy

### Entry

Phase 1 exits. Archive-first lifecycle and artifact format are stable enough to implement without redesign.

### TypeScript deliverables

1. Online Backup API and `VACUUM INTO` staging/validation/publication pipeline.
2. Canonical `tdba1` streaming envelope, compression (`zstd` or `none`), optional AES-256-GCM encryption, `KeyProvider` port.
3. `ArtifactRecord`/catalog and local filesystem transport.
4. `LifecycleOperationRecord`, idempotent lifecycle operations, cancellation/crash recovery.
5. SQLite DATABASE archive/export/download-grant/restore/unarchive workflows.
6. Operational deletion with fence/drain/verified close/file-set quarantine and retention purge.
7. Tenant-level erasure for DATABASE mode, including WAL/SHM file-set treatment and artifact/quarantine propagation.
8. SQLite QUERY logical export and inventory-driven tenant erasure/delete support.
9. Restore kind matrix, erasure suppression, integrity validation, schema reconciliation before activation.
10. Evidence/audit hooks and privacy redaction.

### Go parity deliverables

Exactly the same lifecycle/artifact/privacy semantics using Go streams/readers/writers and the same artifact bytes.

### Conformance

- Artifact golden round-trips TypeScript→Go and Go→TypeScript.
- Corruption/format/ordering/digest rejection vectors.
- Export excludes other tenants in shared shards.
- Archive/restore identity and schema compatibility matrix.
- Crash recovery rows for provisioning/delete/archive/restore/erasure.
- Tombstone suppression and immutable retention evidence.
- Audit/log/metric PII scan tests.

### Exit gate

A standalone deployment can archive, export, download through grants, restore, operationally delete, purge, and erase SQLite tenants with honest evidence in both languages.

---

## 7. Phase 3 — PostgreSQL runtime and fleet schema control

### Entry

Phase 2 exits. PostgreSQL 18 test infrastructure exists in CI/integration environments.

### TypeScript deliverables

1. PostgreSQL driver adapter and runtime configuration.
2. `TenantKey` UUID mapping, database-local `tenantdb_control` enforcement schema (separate from the optional separate canonical `TenantDirectory` DB), and `pg_advisory_xact_lock_shared` strict transaction admission supporting both `READ WRITE` and `READ ONLY` with zero `UPDATE` privilege for `tenantdb_runtime`.
3. QUERY mode: RLS policy creation/verification, `FORCE ROW LEVEL SECURITY`, runtime role isolation, transaction-local context, canonical indexes/inventory hooks.
4. SCHEMA mode: provisioned `t_<hex>` schema names, transaction-local hardened `search_path`, honest isolation documentation.
5. Pool lifecycle and `strict` release mode; `controlled` only behind closed-profile proof.
6. Role/grant migration templates and verification.
7. Shared-schema QUERY migration worker state and cluster-level SCHEMA fleet scheduler using the unified `tenantdb_control.tenant_schema_state` keyed by `schema_unit_id`, enforcing direct or session-pooled connections (never PgBouncer transaction pooling) for `tenantdb_migrator`.
8. Connection-budget declaration/startup validation/telemetry.
9. PostgreSQL export/archive/restore and privacy-erasure lifecycle basics.

### Go parity deliverables

Same behavior with the selected Go PostgreSQL driver/pool integration; parity includes reset/transaction/pooler semantics and fleet scheduler behavior.

### Conformance

Every PostgreSQL mandatory case in `SPEC-PG.md` §11 that is applicable to phase scope, including RLS absence/rollback/interleaving, force verification, contamination/pooler matrix, lifecycle guard quiescence, claim leases, connection budget, export/restore, and erasure suppression.

### Exit gate

PostgreSQL can be used independently of all SQLite ownership/routing machinery. Strong QUERY isolation is database-enforced by default. SCHEMA mode is clearly documented as namespace/lifecycle isolation rather than a hard privilege boundary.

---

## 8. Phase 4 — Local SQLite ownership, movement, and redistribution

### Entry

Phases 1–3 exit. Placement/ownership records and post-freeze artifact machinery already exist locally. A concrete consumer or deployment need for distributed placement has been identified; distribution machinery is not built speculatively ahead of measured need.

### TypeScript deliverables

1. Durable local SQLite control-plane registry implementing `OwnershipStore` and `TenantDirectory` atomically.
2. `PlacementResolver`, cache invalidation, local route decision types, owner validation.
3. Full movement state machine for same-machine copy and same-storage handoff.
4. Write fence/drain/final backup/verify/commit/abort recovery.
5. Redistribution planner/batches/direct-provision activation barriers for `local-multi-process`.
6. Physical shard records/provisioning for SQLite QUERY shard-group ownership.
7. Instance drain lifecycle and recovery scanners.
8. Optional narrow `ForwardingAdapter` reference implementation for applications choosing in-process composition.

### Go parity deliverables

Same registry byte/schema compatibility, movement/redistribution outcomes, and cross-language mixed-process tests where the reference deployment permits them.

### Conformance

- Epoch fencing/stale handles/registry races.
- Source unavailable blocks; operator attestation required for restore failover.
- Prefetch cannot activate; final post-freeze artifact required.
- Abort/unfreeze only after no-commit proof.
- Redistribution batch commit/abort/barrier race matrix.
- Same-storage handoff and verified-close requirements.
- Mixed TypeScript/Go registry/artifact compatibility where supported.

### Exit gate

Planned scale-out/scale-in/drain on one machine works without Kubernetes and without copy-machine ambiguity.

---

## 9. Phase 5 — Multi-machine distribution and optional integrations

### Entry

Phase 4 exits. Deployment has an approved threat/availability model and explicit RPO posture.

### TypeScript deliverables

1. PostgreSQL implementation of `OwnershipStore`/`TenantDirectory` with atomic multi-row commit.
2. Object-storage transfer adapter with staging/publication/version/incomplete-multipart lifecycle rules.
3. Multi-machine copy movement and restore-failover workflows.
4. Instance membership/attestation evidence and operator failover policy.
5. Registry rebuild/scanner/recovery workflows.
6. Optional Litestream adapter implementing the replication boundary or explicitly remaining uncertified out-of-band DR.
7. Optional Kubernetes adapter implementing identity/storage affinity/termination/RWOP contracts in a separate dependency boundary.
8. Docker Compose example using stable named services/volumes.

### Go parity deliverables

Same adapters/state machines/conformance outcomes. Optional integrations may ship adapter-by-adapter only when both languages pass their advertised conformance rows.

### Conformance

- Partition/unreachable-source no-activation vectors.
- Idempotent ambiguous commit retry.
- Object artifact lifecycle/erasure/version cleanup.
- Restore failover epoch/data readiness/RPO evidence.
- Registry rebuild epoch advancement and ambiguity quarantine.
- Litestream barrier/checkpoint/replication-owned-object matrix if certified.
- Kubernetes local-path termination and RWOP hardening scenarios if the adapter is advertised.

### Exit gate

`multi-vm-portable` is operationally demonstrable. Kubernetes remains optional and is not required by core.

---

## 10. Phase 6 — Hardening, performance evidence, and release candidate

### Deliverables

1. Multi-instance and interference benchmarks with explicit workload/hardware/runtime metadata.
2. Long-running chaos/recovery drills for lifecycle and movement operations.
3. Memory/file-descriptor/connection-budget validation and production capacity guidance.
4. Security review of role/grant templates, artifact encryption/key custody, forwarding adapters, path/object-key handling, and audit redaction.
5. Deployment runbooks: standalone, local multi-process, multi-VM, Docker Compose, optional Kubernetes.
6. GDPR/privacy operations guide distinguishing controller responsibilities from tenant-db primitives.
7. Upgrade/downgrade and metadata/registry/artifact format-version policy.
8. Documentation audit that removes any claim contradicted by measured evidence.
9. Full TypeScript/Go TCK report and traceability matrix.

### Release-candidate acceptance

A release candidate requires:

- every advertised conformance row green in both languages;
- no known violation of one-active-owner, no-network-filesystem, fail-closed placement, post-freeze activation, or erasure suppression invariants;
- benchmark tables clearly separated into measured results and future targets;
- documented residual risks: false death attestation, duplicate logical instance identity, best-effort physical erasure, partition/copy divergence, shared-file forensic remnants, immutable backup/PITR windows, delivered export copies;
- no Kubernetes dependency in core/embedded artifacts;
- reproducible examples for each advertised deployment profile.

---

## 11. Dependency/verification commands

Concrete commands are binding-specific and must be recorded in `BINDING.md` once package managers/toolchains are finalized. Mandatory CI checks include:

1. typecheck/build/lint in both languages;
2. package/module DAG checks;
3. unit tests;
4. shared conformance vectors with applicability matrix;
5. SQLite compatibility matrix across TypeScript-created and Go-created files/artifacts;
6. artifact encryption/decryption/compression/digest cross-language vectors;
7. PostgreSQL integration matrix against PostgreSQL 18;
8. pooler matrix tests where external pooler support is claimed;
9. local-multi-process and multi-machine integration tests;
10. dependency audit/license scan and secret scan;
11. benchmark execution/report upload, with measured/target labels.

---

## 12. Explicit non-linear risk controls

1. **Do not postpone ownership fencing to multi-instance phases.** Phase 1 already implements minimal embedded ownership/lifecycle fencing because deletion/provisioning depend on it.
2. **Do not implement Litestream as a movement dependency early.** Phase 5 either implements the full replication boundary or documents uncertified out-of-band DR.
3. **Do not implement PostgreSQL application-enforced isolation first.** Strong QUERY mode must be database-enforced RLS from the first PostgreSQL release.
4. **Do not implement arbitrary raw SQL in shared-row modes as safe.** Constrained access is the supported default.
5. **Do not treat archive retention as erasure compliance.** Privacy erasure is a separate propagation/suppression workflow.
6. **Do not use sleeps as concurrency proof.** All distributed/concurrency tests use deterministic hooks/barriers.
7. **Do not declare measured performance until measured.** Benchmark targets remain hypotheses until run and archived.
