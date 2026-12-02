# Review Disposition — tenant-db

Date: 2026-12-02  
Status: Final. Supersedes the nine raw review artifacts previously in this directory.

This document records which review passes ran, how each critical/blocking finding was resolved in the normative spec family, and what was intentionally deferred. Sources of truth: `SPEC.md` (cross-cutting core contract), `SPEC-SQLITE.md`, `SPEC-PG.md`, `PLAN.md`. `PROPOSAL.md` has been reconciled to Draft 0.2.0 and remains informative architectural context, not the normative contract.

## 1. Review passes

### v1 pass (against `PROPOSAL.md` + early spec draft)

| File | Scope |
|---|---|
| `architecture.md` | Distributed-systems architecture vs the actual k0s/node-local-storage cluster; coordination and failover model |
| `go.md` | Go driver, API shape, handle lifecycle, module path |
| `postgres.md` | RLS, tenant context, pooling/reset, roles, fleet reconciliation, version floor |
| `sqlite.md` | Handle/eviction, durability, backup, deletion, cross-language file format |
| `typescript.md` | `node:sqlite`, event-loop/worker topology, PostgreSQL driver, packaging |

### v2 pass (against the revised spec draft; verified v1 disposition and deepened lifecycle/GDPR review)

| File | Scope |
|---|---|
| `v2-architecture-distribution.md` | Placement authority, redistribution, transfer lineage, Kubernetes compromise, GDPR architecture |
| `v2-typescript-go.md` | SPI portability (cancellation/streaming/errors/pagination), module DAG, binding readiness, conformance |
| `v2-sqlite-lifecycle-gdpr.md` | Final-copy correctness, replication cutover, schema freeze, archive/export/erasure, recovery matrices |
| `v2-postgres-ops-gdpr.md` | Tenant key type, role/grant matrix, pooler composition, fleet scheduler, export/restore/PITR privacy |

## 2. Disposition of critical/blocking findings

### v1 critical issues — all resolved

| Finding | Resolution |
|---|---|
| Cloud-volume failover assumptions (arch 1) | Node-local storage compromise: `SPEC.md` §1.1–1.2 non-goals + accepted constraints; §13.5 Kubernetes profile |
| etcd/Kubernetes coordination mismatch (arch 2) | `OwnershipStore` SPI with embedded/local-SQLite/PostgreSQL reference implementations; etcd/K8s optional only — §4.3, §8.2 |
| TTL-lease ambiguity (arch 3) | Long-lived epoch-versioned ownership; registry loss never rescinds — §10.1.2 |
| Stale-owner write path (arch 4) | Single-copy theorem honored: no per-write registry calls; fencing at copy-creation boundaries — §10.1–10.4, §11.2 |
| Unsafe automatic failover (arch 5) | Typed `AttestationEvidence`; unreachable-unproven-dead blocks; `automatic-with-rpo-ack` never default — §8.3, §10.1.8, §11.6.7 |
| Virtual shards unspecified (arch 6) | `PlacementNamespace`/`PhysicalShardRecord`, V/G bounds, hash rule — §5.8 |
| Routing boundary dishonesty (arch 7) | Library provides primitives only; at-most-once forward; non-HTTP owner affinity; cross-tenant = control-plane — §8.4–8.5 |
| Phasing risk inversion + consumer gate (arch 8) | Embedded SQLite → PG → local → multi-machine sequencing; explicit consumer gate at Phase 4 entry — `PLAN.md` §§3, 8 |
| `database/sql` active-transaction tracking (go 2) | Typed leases/pins, handle state machine, verified close — `SPEC-SQLITE.md` §5 |
| SQLite pool model (go 3) | `MaxOpenConns(1)`/`MaxIdleConns(1)` initial profile + global budgets — §4.3, §5.3 |
| Go API/module path (go 4, 6) | Closure-scoped contract §9; `github.com/EpicQuest-Studios/tenant-db/go` — `PLAN.md` §1.1.3, §2 |
| PG driver open (go 5) | `pgx/v5` + `pgxpool` pinned — `SPEC-PG.md` §1 driver posture |
| RLS effectively optional (pg 1) | Mandatory ENABLE+FORCE RLS with `USING`+`WITH CHECK`, fail-closed, catalog verification — `SPEC-PG.md` §3 |
| Transaction-scoped tenant context (pg 2) | Strict admission on pinned connection via `pg_advisory_xact_lock_shared` + `tenantdb_control.tenant_lifecycle` (supporting both `READ WRITE` and `READ ONLY` with zero `UPDATE` privilege for runtime) — `SPEC-PG.md` §2.3 |
| Pool leakage / external poolers (pg 3–4) | Contamination inventory; `strict`/`controlled`/`unsafe-no-reset`; pooler support matrix — §6 |
| SCHEMA false boundary (pg 5–6) | Honest namespace/lifecycle isolation, `t_<hex>` names, hardened `search_path` — §5 |
| No connection budget (pg 7) | Required versioned `ConnectionBudget` formula + startup validation — §7 |
| Fleet reconciliation (pg 8) | `tenant_schema_state`, SKIP LOCKED claims, lock ordering, cluster-wide bound — §8.3–8.4 |
| Version floor (pg 9) | PostgreSQL 18 reference/conformance target — §1 |
| Eviction correctness (sqlite 1) | Leased handle state machine, singleflight, drain/cancel, `verified-closed` — §5 |
| No resource arithmetic (sqlite 2) | Mandatory starting bounds + memory/FD derivation — §5.3 |
| No durability baseline (sqlite 3) | `synchronous=FULL`; `NORMAL` only as labelled reduced-durability profile — §6.1 |
| Backup not architected (sqlite 4) | Online Backup API / `VACUUM INTO` / artifact / Litestream separated — §6.3–6.4, §7, §9 |
| Multi-pod same-volume safety (sqlite 6) | Ownership prohibition, not merely network-FS rule — `SPEC.md` §1.1, §10.1 |
| Cross-language file format (sqlite 7) | `_tenant_db_*` metadata schema v1, `application_id`, pinned pragmas — `SPEC-SQLITE.md` §3, §6.1 |
| Naïve provisioning (sqlite 8) | Async/idempotent/bounded provisioning lane + optional golden template — §9.1 |
| Unsafe deletion (sqlite 9) | Fence/drain/verified-close/file-set quarantine/tombstone/purge — §9.5 |
| TypeScript sync-driver event loop (ts 1) | Worker mode default, deterministic affinity, bounded queues — §4.2 |
| Async interleaving contract (ts 2) | Revalidation after every suspension; singleflight before first await — §5.1 |
| Raw SQL as tenant boundary (ts 3) | Constrained access default; arbitrary raw SQL privileged, writer-routed — `SPEC.md` §3.2, §9.11 |
| PG driver framed around `pg` (ts 4) | `postgres.js` pinned as initial certified TS driver — `SPEC-PG.md` §1 |
| `node:sqlite` left as research (ts 5) | Pinned default driver, Node `>=24.15.0`/26 LTS, feature detection — `SPEC-SQLITE.md` §4.2 |
| Worker reconciler placement (ts 7) | In-worker or worker-remoted `ReconciliationExecutor` preserving affinity — §8, `SPEC.md` §12.1 |
| Transaction callback lifetimes (ts 8) | Declarative batches preferred; callback timeout; max tx/snapshot 30 s — §4.2.6, §5.3 |

### v2 blocking (P0) findings — all resolved

| Finding | Resolution |
|---|---|
| Effective-placement precedence/epoch authority (arch P0.1) | `ShardAssignment` demoted to intent/barrier metadata; `PlacementRecord` is sole serving authority, one epoch namespace — `SPEC.md` §5.9, §10 |
| SQLite QUERY physical layout (arch P0.2) | `physicalShardIndex=floor(shardId/G)`, `sq-<n>` file, `PhysicalShardRecord` — §5.8; layout `SPEC-SQLITE.md` §2.2 |
| Redistribution/provisioning race (arch P0.3) | `RedistributionPlan`/`ShardMovementBatch`, `activationBarrierBatchId`, direct-provision rule — §5.10 |
| Transfer lineage/final delta undefined (arch P0.4, sqlite P0.1) | Post-freeze complete final copy is the sole activation artifact; prefetch non-authoritative — §11.2 |
| Restore kinds ambiguous (arch P0.5, sqlite P0.6) | `RestoreKind` enum + per-kind epoch/`DatabaseId`/schema rules — §6.5 |
| Schema freeze missing from movement (arch P0.6, sqlite P0.2, ts-go) | Durable schema/DDL freeze before first snapshot through commit/abort — §12.4, §11.3 |
| Lifecycle/privacy model absent (arch P0.7, sqlite/ts-go/pg P0) | Full model: 12-state `TenantLifecycleState`, `LifecycleOperationRecord`, archive/export/erasure/retention/legal-hold records — §5, §6 |
| `ForwardingAdapter` SPI missing (arch P1.8, ts-go) | Narrow `forwardOnce` transport SPI + conformance notes — §8.5 |
| `ReplicationAdapter` missing (arch P1.9, sqlite P0.3) | Enroll/position/barrier/pause/detach/purge/owned-objects/checkpoint SPI — §8.8 |
| Storage-fence unoperationalized (arch P1.10) | `acquireFence`/`validateFence`/`releaseFence`; `required`-but-unsupported fails `STORAGE_FENCE_UNAVAILABLE` — §8.7 |
| Attestation evidence untyped (arch P1.11) | `AttestationEvidence` kinds; heartbeat never proves death — §8.3 |
| Registry rebuild unspecified (arch P1.12) | Scanner protocol + epoch-floor advancement — §11.7, `scanFileSets` §8.7 |
| Object-store atomicity (arch P1.13) | Conditional/atomic publication or unique names + independent verification — §8.6.1–2 |
| Artifact failure-domain/RPO (arch P1.14) | Independent-failure-domain requirement + key custody for DR — §8.6.5–6 |
| Reconciler SPI/version model/fan-out (arch P2.15, sqlite, ts-go, pg) | `ReconcilerAdapter`, `ReconciliationExecutor`, `SchemaUnitRecord`, fan-out/version-skip state machine — §12 |
| Replication-owned objects (arch P2.16, sqlite) | `ownedObjects()` inventory; `_litestream_*` adapter-owned — §12.3.4, `SPEC-SQLITE.md` §7.2 |
| Canonical fingerprint (arch P2.17) | schema-reconciler is authoritative producer; cross-language match required — §12.3 |
| Kubernetes adapter contract (arch P2.18) | Normative §13.5: identity, storage affinity, termination drain, RWOP, non-guarantees |
| Checkpoint ownership under replication (sqlite P0.4) | Replication-aware checkpoint ownership matrix — `SPEC-SQLITE.md` §6.2 |
| Report/token types (sqlite P0.5) | `WriteFence`, `DrainReport`, `CheckpointReport`, `CloseReport` fielded — `SPEC.md` §10.3, `SPEC-SQLITE.md` §5.2 |
| Crash-recovery matrices (sqlite P1.14) | Per-state recovery table — `SPEC-SQLITE.md` §10; `SPEC.md` §11.5 |
| Canonical artifact envelope (sqlite P1.15, ts-go P0.9) | `tdba1` envelope + `ArtifactEncryption`; ordered compress→encrypt→digest — `SPEC.md` §5.5 |
| Internal object namespaces (sqlite P1.16) | `_tenant_db_*` schema v1 reserved — `SPEC-SQLITE.md` §3 |
| Integrity levels undefined (sqlite P1.17) | `open`/`quick`/`full` levels defined — `SPEC-SQLITE.md` §9.6 *(fixed this pass)* |
| Tenant key type mismatch (pg P0.2, ts-go P0.11) | Internal `TenantKey` UUIDv7; PG `tenant_id uuid`; GUC text — `SPEC.md` §2.1/§2.4, `SPEC-PG.md` §2.1 |
| Lifecycle vs ownership SPI split (pg P0.3) | `TenantDirectory` separate from `OwnershipStore` — `SPEC.md` §8.1 |
| `schemaName` identity (pg P0.4) | `t_<hex>` provisioned name in `TenantRecord`/`tenant_lifecycle` — `SPEC-PG.md` §5.1 |
| Raw SQL vs `controlled` reset/pooler (pg P0.5) | `strict` default for arbitrary SQL; pooler matrix — `SPEC-PG.md` §6.2–6.3 |
| Control-role access model (pg P0.6) | Role/grant matrix; `tenantdb_control` tightly-controlled `BYPASSRLS` — `SPEC-PG.md` §4 |
| Cancellation/streaming/errors/pagination (ts-go P0.2–5) | `CallOptions`, portable streams, `TenantDbError` wire shape, `PageRequest` — `SPEC.md` §7.1–7.2 |
| Transaction-mode matrix (ts-go P0.6) | §9.1 |
| Runtime lifecycle (ts-go P0.7) | §7.3 |
| `node:sqlite` backup availability (ts-go P0.8) | `sqlite.backup` confirmed; `Database`/`DatabaseSync` feature detection — `SPEC-SQLITE.md` §4.2.1 |
| tenant-db SQLite metadata schema (ts-go P0.10) | §3 |
| Phase 1 ownership dependency inversion (ts-go P0.12) | Minimal embedded ownership/lifecycle fencing moved into Phase 1 — `PLAN.md` §5.7, §12.1 |
| Module dependency direction (ts-go P0.13) | Enforceable acyclic direction + port injection — `SPEC.md` §4.2 |
| `commitMovement` evidence/idempotent retry (ts-go P1.1) | Evidence input + atomic steps + terminal-result lookup — §8.2 |
| Resolution read consistency (ts-go P1.2) | `resolvePlacement` single consistent read — §8.2 |
| CRD multi-object atomicity (ts-go P1.3) | Single-object/document atomicity required or out of conformance — §8.2 |
| Local registry physical contract (ts-go P1.4) | §12 |
| `QuarantineRecord` (ts-go P1.7) | §8.7 |
| BINDING.md absent from roadmap (ts-go P0.1) | Phase 0 deliverables in both languages — `PLAN.md` §4 |

## 3. Intentionally deferred / out of v1 scope

| Item | Where recorded |
|---|---|
| Litestream as a *certified* correctness mechanism (movement catch-up, checkpoint ownership, cutover) | Phase 5 only, gated on `ReplicationAdapter` conformance; until then documented as out-of-band async DR — `SPEC.md` §8.8, `SPEC-SQLITE.md` §7.2, `PLAN.md` §9, §12.2 |
| Cryptographic (key-destruction) erasure | Out of v1; honest posture is best-effort physical erasure — `SPEC.md` §6.6.5 |
| PostgreSQL database-per-tenant | Initial non-goal — `SPEC.md` §1.1 |
| Hot-tenant extraction QUERY→DATABASE | Outside v1 movement conformance — §11.1 |
| Re-sharding / changing V or G | Out of v1; new namespace/migration design required — §5.8 |
| Pluggable `PlacementPolicy` SPI | Out of v1; reference minimal-movement policy only — §11.6 |
| Multi-object CRD movement commits | Only conformant if atomic in one object/document — §8.2 |
| Alternative drivers (`mattn/go-sqlite3`, `pg`, better-sqlite3) | Certification-gated, never default — `SPEC-SQLITE.md` §4.3, `SPEC-PG.md` §1 |
| postgres-registry physical DDL | Canonical shared contract required (`SPEC.md` §8.2); concrete DDL is binding/adapter work — `PLAN.md` §9 |
| Large-BLOB streaming API | Not in v1 (no driver support); use artifact/object storage |
| Litestream per-process ceiling, benchmark targets | Operational/certification and Phase 6 measurement items — `PLAN.md` §5, §10 |
| `PROPOSAL.md` §6.2 earlier "GDPR deletion = delete file" oversimplification | Reconciled in `PROPOSAL.md` §6.2; normative lifecycle/erasure contract in `SPEC.md` §6 |

## 4. Audit-time fixes applied in this pass

1. `SPEC.md` §8.2 — postgres-registry schema must be one canonical shared contract across languages.
2. `SPEC.md` §11.6 — stated reference placement policy is the only v1 conformance policy.
3. `SPEC.md` §12 — added schema-reconciler dependency/version boundary rule.
4. `SPEC.md` §13.6 — removed dangling `DeploymentAdapter` reference (SPI was retired).
5. `SPEC-SQLITE.md` §2.2 — deduplicated physical-shard derivation; now cites `SPEC.md` §5.8.
6. `SPEC-SQLITE.md` §9.3/§9.4 — named `tdbtar1`; removed restated restore-kind rules (§6.5 is canonical).
7. `SPEC-SQLITE.md` §9.6 — **new**: `open`/`quick`/`full` integrity-validation levels (v1 + v2 P1 finding).
8. `SPEC-PG.md` §1 — pinned reference drivers (`postgres.js`, `pgx/v5`+`pgxpool`), matching SQLite driver pinning.
9. `SPEC-PG.md` §6.3 — `plan_cache_mode=force_custom_plan` as optional skew tuning.
10. `SPEC-PG.md` §9.1 — terminology deduplicated to a `SPEC.md` §6.1 reference.
11. `SPEC-PG.md` §9.3 — named `tdbtar1` as the canonical bundle profile.
12. `PLAN.md` Phase 1 entry — added common-denominator SQLite feature-set gate across drivers.
13. `PLAN.md` Phase 4 entry — added explicit consumer-need gate for distribution work.

## 5. Deep technical audit fixes (2026-12-02 pass 2)

1. `SPEC-PG.md` §1, §2.3, §4, §9.2 — fixed four PostgreSQL strict-admission bugs by separating canonical external `TenantDirectory` DB from database-local `tenantdb_control` schema and replacing `SELECT ... FOR KEY SHARE` (which did not conflict with `FOR NO KEY UPDATE`, required `UPDATE` privilege on `tenantdb_control.tenant_lifecycle`, and failed inside `BEGIN READ ONLY`) with deterministic `pg_advisory_xact_lock_shared` / exclusive `pg_advisory_xact_lock` quiescence; tightened `tenantdb_control` grants and `schema_name` regex constraint.
2. `SPEC-PG.md` §3.2, §6.3, §8.1–8.3, §10.2, §11 — verified `schema-reconciler` `v0.11.0` support for `relrowsecurity`+`relforcerowsecurity`, prohibited PgBouncer transaction pooling for `tenantdb_migrator` (session-level `pg_advisory_lock`), unified `tenantdb_control.tenant_schema_state` keyed by `schema_unit_id` across `QUERY` and `SCHEMA` modes, mandated parameterized predicates + count verification for `BYPASSRLS` erasure, and expanded conformance tests.
3. `SPEC.md` §5.1–5.10, §8.1–8.3, §10.2, §11, §12 — fixed critical `activate(databaseId)` fence-bypass bug (`quiesced` and active `writeFenceId` now fail closed); fixed `sqlite-query` atomic `G`-shard-group modeling (`ShardMovementBatch.firstShardId`/`shardCount`, `PlacementRecord.shardId = firstShardId`); completed `TenantRecord.namespaceId`, lifecycle transitions (`provisioning -> deleting`, `export-import`), provisioning idempotency scope, `tdba1` (32 GiB GCM cap, tag-verified staging, `manifestSha256`) and `tdbtar1` (`ustar\0`, `< 8 GiB` member cap) specs, `DownloadGrant` error mapping, missing `TenantDirectory`/`OwnershipStore`/`InstanceDirectory` SPI methods, and `schema-reconciler` `v0.11.0` `ObjectFilter` + `fingerprintDesiredSchema(desiredSchemaRef, scratchTargetRef, options)` integration.
4. `SPEC-SQLITE.md` §2, §3, §5.2, §8 — fixed `sqlite-query` storage root path resolution (`{shardId-decimal} = firstShardId`), hardened `_tenant_db_identity` with `namespace_id`/`shard_id` and mode `CHECK` constraints, typed all report fields in §5.2, and documented `schema-reconciler` `v0.11.0` `ObjectFilter` + non-closing connection wrapper semantics.
5. `PLAN.md` §1.1, §5, §7 — pinned `/postgres` subpath exports consistently and aligned Phase 1 (`schema-reconciler` `v0.11.0` baseline) and Phase 3 (`pg_advisory_xact_lock_shared` admission + unified `tenant_schema_state`).
6. `PROPOSAL.md` — reconciled status banner, Litestream role + `_litestream_seq`/`_litestream_lock`, `schema-reconciler` `v0.11.0` facts, GDPR scope, canonical error codes (`OWNER_FENCED`/`STALE_EPOCH`/`OWNER_MOVED`), safe IDs, single `PlacementRecord` serving authority, post-freeze complete copy, SPI table, non-pinning statement cache, PostgreSQL `tenantdb.tenant_key` + strict admission, and aligned roadmap Phases 0–6.

## 6. What remains open by design

Residual risks the spec family documents rather than eliminates: false death attestation, duplicate logical instance identity, best-effort physical erasure, partition/copy divergence, shared-file forensic remnants, immutable backup/PITR windows, and delivered export copies. These are listed in `PLAN.md` §10 release-candidate acceptance and are operational/legal responsibilities, not spec defects.
