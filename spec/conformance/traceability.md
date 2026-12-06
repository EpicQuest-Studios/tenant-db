# tenant-db conformance traceability matrix

This matrix maps normative specification sections to stable test IDs. IDs are never reused. Core rows cover the cross-language contract skeleton; engine and distribution rows list the currently implemented SQLite, PostgreSQL, ownership/movement, lifecycle/privacy, and multi-machine conformance evidence.

## Core-0 rows

| Specification section | Requirement | Stable test ID(s) | Vector/check location |
|---|---|---|---|
| SPEC.md §2.1 | Identifier shape validation, UUIDv7 canonical text, fingerprint shape | `TDB-CORE0-SER-006`; record cases in `TDB-CORE0-SER-002`, `TDB-CORE0-SER-010` | `vectors/core/core-0-serialization.json` |
| SPEC.md §2.2 | Canonical key ordering, no whitespace, Unicode scalar handling | `TDB-CORE0-SER-001`, `TDB-CORE0-SER-011` | `vectors/core/core-0-serialization.json` |
| SPEC.md §2.2 | Signed int64 decimal-string serialization and boundary rejection | `TDB-CORE0-SER-002` | `vectors/core/core-0-serialization.json` |
| SPEC.md §2.2 | Exact UTC timestamp validation with three fractional digits | `TDB-CORE0-SER-003`, `TDB-CORE0-SER-004` | `vectors/core/core-0-serialization.json` |
| SPEC.md §2.2 | Duplicate-key rejection | `TDB-CORE0-SER-008` | `vectors/core/core-0-serialization.json` |
| SPEC.md §2.2 | Unknown-field rejection for version-1 control-plane records | `TDB-CORE0-SER-009` | `vectors/core/core-0-serialization.json` |
| SPEC.md §§2.2,5.3 | Canonical signed int64 nanosecond durations, including 24h/zero/int64 boundaries | `TDB-CORE0-SER-012` | `vectors/core/core-0-serialization.json` |
| SPEC.md §2.2 | Finite high-precision binary64 generic JSON number round-trips | `TDB-CORE0-SER-013` | `vectors/core/core-0-serialization.json` |
| SPEC.md §§2.2,5.1 | `TenantRecord` mode-specific cross-field required/forbidden validation | `TDB-CORE0-SER-014` | `vectors/core/core-0-serialization.json` |
| SPEC.md §§2.1,5.1 | `TenantRecord` required-`tenantId`, maximum virtual-shard wire bound, and SQLite DATABASE `dbt-` lexical parity | `TDB-CORE0-SER-016` | `vectors/core/core-0-serialization.json` |
| SPEC.md §§2.2,5.8 | `PlacementNamespace` power-of-two dimension validation | `TDB-CORE0-SER-015` | `vectors/core/core-0-serialization.json` |
| SPEC.md §§2.1,2.2,5.11 | `schemaUnitId` rejects Unicode whitespace, control, and format characters identically in both bindings | `TDB-CORE0-SER-020` | `vectors/core/core-0-serialization.json` |
| SPEC.md §§2.2,5.7 | `TenantDataInventory` nested table shape, required members, enum values, and scalar types | `TDB-CORE0-SER-021` | `vectors/core/core-0-serialization.json` |
| SPEC.md §§2.2,5.7 | Erasure `copyPropagation` stable copy classes, entry object shape/types, and retention-exception evidence/expiry requirements | `TDB-CORE0-SER-022` | `vectors/core/core-0-serialization.json` |
| SPEC.md §§2.2,5.2,5.4,5.7,5.9 | Explicitly present empty optional arrays/objects round-trip as present rather than being omitted | `TDB-CORE0-SER-023` | `vectors/core/core-0-serialization.json` |
| SPEC.md §§2.2,5.1 | `TenantRecord` canonical round-trip and exact field names | `TDB-CORE0-SER-010` | `vectors/core/core-0-serialization.json` |
| SPEC.md §§2.1,5.8 | `sha256-first8be-mod-v` tenant placement hash goldens | `TDB-CORE0-SER-005` | `vectors/core/core-0-serialization.json` |
| SPEC.md §§2.1,5.8 | Canonical UTF-8 hash input/digest arithmetic for identifier representations | `TDB-CORE0-SER-006` | `vectors/core/core-0-serialization.json` |
| SPEC.md §5.8 | SQLite QUERY physical shard derivation and `sq-N` naming | `TDB-CORE0-SER-007` | `vectors/core/core-0-serialization.json` |
| SPEC.md §7.2 | Typed-error serialization/deserialization for all 48 stable codes | `TDB-CORE0-ERR-001` through `TDB-CORE0-ERR-048` | `vectors/core/core-0-errors-and-cancellation.json` |
| SPEC.md §7.2 | Unknown error code/field and malformed int64 rejection | `TDB-CORE0-ERR-049` | `vectors/core/core-0-errors-and-cancellation.json` |
| SPEC.md §7.2 | Legacy array-form typed-error `cause` rejection | `TDB-CORE0-ERR-050` | `vectors/core/core-0-errors-and-cancellation.json` |
| SPEC.md §§7.1,7.2 | Pre-start cancellation prevents side effects and returns `CANCELLED` | `TDB-CORE0-CANCEL-001` | `vectors/core/core-0-errors-and-cancellation.json` |
| SPEC.md §§7.1,7.2 | Operation-enforced deadline maps to `DEADLINE_EXCEEDED`; cancellation precedence is explicit | `TDB-CORE0-CANCEL-002` | `vectors/core/core-0-errors-and-cancellation.json` |
| SPEC.md §7.1 | Deterministic deadline boundary without sleeps | `TDB-CORE0-CANCEL-003` | `vectors/core/core-0-errors-and-cancellation.json` |
| SPEC.md §5.5 | `tdba1` unencrypted canonical framing golden bytes and digest round-trip | `TDB-CORE0-ART-001` | `vectors/core/core-0-artifact-envelope.json` |
| SPEC.md §5.5 | `tdba1` AES-256-GCM golden bytes, exact AAD, trailing tag round-trip | `TDB-CORE0-ART-002` | `vectors/core/core-0-artifact-envelope.json` |
| SPEC.md §5.5 | `tdba1` compression envelope decode/validation round-trip | `TDB-CORE0-ART-003` | `vectors/core/core-0-artifact-envelope.json` |
| SPEC.md §5.5 | Bad magic and truncated header rejection | `TDB-CORE0-ART-004` | `vectors/core/core-0-artifact-envelope.json` |
| SPEC.md §5.5 | Tampered AAD/tag rejection before plaintext trust | `TDB-CORE0-ART-005` | `vectors/core/core-0-artifact-envelope.json` |
| SPEC.md §5.5 | Payload length/digest mismatch and rejection without conflating plaintext length with the encrypted-payload cap | `TDB-CORE0-ART-006` | `vectors/core/core-0-artifact-envelope.json` |
| SPEC.md §§2.2,5.5 | Circular catalog fields and duplicate keys rejected in artifact headers | `TDB-CORE0-ART-007` | `vectors/core/core-0-artifact-envelope.json` |
| SPEC.md §5.5 | Real compressed-block zstd `tdba1` decode/round-trip | `TDB-CORE0-ART-008` | `vectors/core/core-0-artifact-envelope.json` |
| SPEC.md §5.5 | Malformed, truncated, and trailing-byte single-frame zstd rejection | `TDB-CORE0-ART-009` | `vectors/core/core-0-artifact-envelope.json` |
| SPEC.md §5.5 | Tag-inclusive AES-GCM encrypted-payload cap boundary (`cap-16` pass, `cap-15`/`cap` fail) | `TDB-CORE0-ART-010` | `vectors/core/core-0-artifact-envelope.json` |
| SPEC.md §5.5 | Normative 16 MiB `tdba1` header-size bound rejection before allocation | `TDB-CORE0-ART-011` | `vectors/core/core-0-artifact-envelope.json` |
| SPEC.md §5.5 | Normative 16 MiB `tdba1` header-size bound rejection by artifact producers | `TDB-CORE0-ART-012` | `vectors/core/core-0-artifact-envelope.json` |
| SPEC.md §5.5 | Valid deterministic `tdbtar1` profile goldens | `TDB-CORE0-TAR-001` | `vectors/core/core-0-artifact-envelope.json` |
| SPEC.md §5.5 | `tdbtar1` nonconforming magic/type/name/order/padding/trailer/truncation rejection | `TDB-CORE0-TAR-002` | `vectors/core/core-0-artifact-envelope.json` |
| SPEC.md §5.5 | `tdbtar1` empty-interior-path-segment and non-zero-padded octal rejection | `TDB-CORE0-TAR-003` | `vectors/core/core-0-artifact-envelope.json` |
| SPEC.md §4.2 | Acyclic module dependency direction; illegal import fails checker | `TDB-CORE0-BOUNDARY-001` | `typescript/test/package-boundaries/dag.test.ts` + `scripts/check-module-dag.mjs` |
| SPEC.md §4.4 | No Kubernetes/cloud/orchestrator/driver leakage into portable modules | `TDB-CORE0-BOUNDARY-002` | `typescript/test/package-boundaries/dag.test.ts` + `scripts/check-module-dag.mjs` |
| SPEC.md §15 | Shared-vector loading and machine-readable core-0 outcomes | `TDB-CORE0-TCK-001` | `typescript/test/conformance/core0.test.ts` |

## Current engine and distribution rows

The rows below are generated from the vector metadata. Requirement names summarize each vector file; exact language-neutral behavior is the vector JSON itself.

### SQLite engine vectors (`sqlite-1`)

| Specification section | Requirement / capability | Stable test ID(s) | Vector/check location |
|---|---|---|---|
| SPEC.md §§8,12,17.3-17.9 | sqlite-safety — lifecycle admission | `TDB-SQL1-LIFE-001`, `TDB-SQL1-LIFE-002`, `TDB-SQL1-LIFE-003`, `TDB-SQL1-LIFE-004`, `TDB-SQL1-LIFE-005` | `vectors/sqlite/sqlite-1-lifecycle-admission.json` |
| SPEC.md §§8,12,17.3-17.9 | sqlite-safety — lifecycle and handles | `TDB-SQL1-HANDLE-001`, `TDB-SQL1-HANDLE-002`, `TDB-SQL1-HANDLE-003`, `TDB-SQL1-HANDLE-004` | `vectors/sqlite/sqlite-1-lifecycle-and-handles.json` |
| SPEC.md §§8,12,17.3-17.9 | sqlite-safety — metadata v1 | `TDB-SQL1-META-001`, `TDB-SQL1-META-002`, `TDB-SQL1-META-003`, `TDB-SQL1-META-004` | `vectors/sqlite/sqlite-1-metadata-v1.json` |
| SPEC.md §§8,12,17.3-17.9 | sqlite-safety — schema reconciler | `TDB-SQL1-REC-001`, `TDB-SQL1-REC-002`, `TDB-SQL1-REC-003`, `TDB-SQL1-REC-004`, `TDB-SQL1-REC-005` | `vectors/sqlite/sqlite-1-schema-reconciler.json` |
| SPEC.md §§8,12,17.3-17.9 | sqlite-safety — transactions and values | `TDB-SQL1-TX-001`, `TDB-SQL1-TX-002`, `TDB-SQL1-TX-003`, `TDB-SQL1-TX-004`, `TDB-SQL1-VAL-001`, `TDB-SQL1-VAL-002` | `vectors/sqlite/sqlite-1-transactions-and-values.json` |

### SQLite lifecycle/privacy vectors (`sqlite-2`)

| Specification section | Requirement / capability | Stable test ID(s) | Vector/check location |
|---|---|---|---|
| SPEC.md §§5,6,17.9-17.11 | sqlite-lifecycle-crash-recovery — archive crash recovery real | `TDB-SQLITE2-CRASH-ARCHIVE-01`, `TDB-SQLITE2-CRASH-ARCHIVE-02`, `TDB-SQLITE2-CRASH-ARCHIVE-03` | `vectors/sqlite2/sqlite-2-archive-crash-recovery-real.json` |
| SPEC.md §§5,6,17.9-17.11 | sqlite-lifecycle-artifacts — archive restore | `TDB-SQLITE2-ARCHIVE-RESTORE` | `vectors/sqlite2/sqlite-2-archive-restore.json` |
| SPEC.md §§5,6,17.9-17.11 | sqlite-artifact-integrity — artifact corruption | `TDB-SQLITE2-ARTIFACT-CORRUPTION-REJECTION` | `vectors/sqlite2/sqlite-2-artifact-corruption.json` |
| SPEC.md §§5,6,17.9-17.11 | sqlite-artifact-legal-pagination — artifact legal pagination | `TDB-SQLITE2-ARTIFACT-LEGAL-HOLD-PAGINATION` | `vectors/sqlite2/sqlite-2-artifact-legal-pagination.json` |
| SPEC.md §§5,6,17.9-17.11 | sqlite-lifecycle-conformance — concurrent staging cleanup | `TDB-SQLITE2-CONCURRENT-STAGING-CLEANUP` | `vectors/sqlite2/sqlite-2-concurrent-staging-cleanup.json` |
| SPEC.md §§5,6,17.9-17.11 | sqlite-lifecycle-crash-recovery — crash recovery | `TDB-SQLITE2-CRASH-RECOVERY` | `vectors/sqlite2/sqlite-2-crash-recovery.json` |
| SPEC.md §§5,6,17.9-17.11 | sqlite-data-subject-erasure — data subject erasure | `TDB-SQLITE2-DATA-SUBJECT-ERASURE` | `vectors/sqlite2/sqlite-2-data-subject-erasure.json` |
| SPEC.md §§5,6,17.9-17.11 | sqlite-data-subject-export — data subject export | `TDB-SQLITE2-DATA-SUBJECT-EXPORT-FORENSIC` | `vectors/sqlite2/sqlite-2-data-subject-export.json` |
| SPEC.md §§5,6,17.9-17.11 | sqlite-lifecycle-crash-recovery — delete crash recovery real | `TDB-SQLITE2-CRASH-DELETE-01`, `TDB-SQLITE2-CRASH-DELETE-02`, `TDB-SQLITE2-CRASH-DELETE-03` | `vectors/sqlite2/sqlite-2-delete-crash-recovery-real.json` |
| SPEC.md §§5,6,17.9-17.11 | sqlite-delete-retention-purge — delete purge | `TDB-SQLITE2-DELETE-RETENTION-PURGE` | `vectors/sqlite2/sqlite-2-delete-purge.json` |
| SPEC.md §§5,6,17.9-17.11 | sqlite-download-crash-recovery — download crash recovery | `TDB-SQLITE2-DOWNLOAD-EOF-CRASH-RECOVERY` | `vectors/sqlite2/sqlite-2-download-crash-recovery.json` |
| SPEC.md §§5,6,17.9-17.11 | sqlite-lifecycle-crash-recovery — erasure crash recovery real | `TDB-SQLITE2-CRASH-ERASURE-01`, `TDB-SQLITE2-CRASH-ERASURE-02`, `TDB-SQLITE2-CRASH-ERASURE-03` | `vectors/sqlite2/sqlite-2-erasure-crash-recovery-real.json` |
| SPEC.md §§5,6,17.9-17.11 | sqlite-erasure-suppression — erasure tombstone | `TDB-SQLITE2-ERASURE-TOMBSTONE-SUPPRESSION` | `vectors/sqlite2/sqlite-2-erasure-tombstone.json` |
| SPEC.md §§5,6,17.9-17.11 | sqlite-export-download-restore — export download import | `TDB-SQLITE2-EXPORT-DOWNLOAD-IMPORT` | `vectors/sqlite2/sqlite-2-export-download-import.json` |
| SPEC.md §§5,6,17.9-17.11 | sqlite-lifecycle-conformance — live handle restore | `TDB-SQLITE2-LIVE-HANDLE-RESTORE` | `vectors/sqlite2/sqlite-2-live-handle-restore.json` |
| SPEC.md §§5,6,17.9-17.11 | sqlite-query-logical-export-types — logical csv types | `TDB-SQLITE2-LOGICAL-CSV-TYPES` | `vectors/sqlite2/sqlite-2-logical-csv-types.json` |
| SPEC.md §§5,6,17.9-17.11 | sqlite-lifecycle-crash-recovery — provisioning crash recovery | `TDB-SQLITE2-CRASH-PROVISION-01`, `TDB-SQLITE2-CRASH-PROVISION-02`, `TDB-SQLITE2-CRASH-PROVISION-03`, `TDB-SQLITE2-CRASH-PROVISION-04`, `TDB-SQLITE2-CRASH-PROVISION-05`, `TDB-SQLITE2-CRASH-PROVISION-06` | `vectors/sqlite2/sqlite-2-provisioning-crash-recovery.json` |
| SPEC.md §§5,6,17.9-17.11 | sqlite-query-erasure-propagation — query erasure propagation | `TDB-SQLITE2-QUERY-ERASURE-PROPAGATION-HONESTY` | `vectors/sqlite2/sqlite-2-query-erasure-propagation.json` |
| SPEC.md §§5,6,17.9-17.11 | sqlite-query-logical-export — query export isolation | `TDB-SQLITE2-QUERY-EXPORT-TENANT-ISOLATION` | `vectors/sqlite2/sqlite-2-query-export-isolation.json` |
| SPEC.md §§5,6,17.9-17.11 | sqlite-lifecycle-conformance — query multi table snapshot | `TDB-SQLITE2-QUERY-MULTI-SNAPSHOT` | `vectors/sqlite2/sqlite-2-query-multi-table-snapshot.json` |
| SPEC.md §§5,6,17.9-17.11 | sqlite-lifecycle-crash-recovery — restore crash recovery real | `TDB-SQLITE2-CRASH-RESTORE-01`, `TDB-SQLITE2-CRASH-RESTORE-02`, `TDB-SQLITE2-CRASH-RESTORE-03`, `TDB-SQLITE2-CRASH-RESTORE-04` | `vectors/sqlite2/sqlite-2-restore-crash-recovery-real.json` |
| SPEC.md §§5,6,17.9-17.11 | sqlite-restore-safety-matrix — restore negative matrix | `TDB-SQLITE2-RESTORE-PURPOSE-LINEAGE-MATRIX` | `vectors/sqlite2/sqlite-2-restore-negative-matrix.json` |
| SPEC.md §§5,6,17.9-17.11 | sqlite-lifecycle-conformance — retention exception propagation | `TDB-SQLITE2-RETENTION-OBJECT-VERSION`, `TDB-SQLITE2-OBJECT-VERSION-DELETE-PROPAGATION` | `vectors/sqlite2/sqlite-2-retention-exception-propagation.json` |

### PostgreSQL runtime/control vectors (`postgres-3`)

| Specification section | Requirement / capability | Stable test ID(s) | Vector/check location |
|---|---|---|---|
| SPEC.md §18.11 | postgres-runtime — runtime/control mandatory matrix | `TDB-PG3-MAND-001`, `TDB-PG3-MAND-002`, `TDB-PG3-MAND-003`, `TDB-PG3-MAND-004`, `TDB-PG3-MAND-005`, `TDB-PG3-MAND-006`, `TDB-PG3-MAND-007`, `TDB-PG3-MAND-008`, `TDB-PG3-MAND-009`, `TDB-PG3-MAND-010`, `TDB-PG3-MAND-011`, `TDB-PG3-MAND-012`, `TDB-PG3-MAND-013`, `TDB-PG3-MAND-014`, `TDB-PG3-MAND-015`, `TDB-PG3-MAND-016`, `TDB-PG3-MAND-017`, `TDB-PG3-MAND-018`, `TDB-PG3-MAND-019`, `TDB-PG3-MAND-020`, `TDB-PG3-MAND-021`, `TDB-PG3-MAND-022`, `TDB-PG3-MAND-023`, `TDB-PG3-MAND-024`, `TDB-PG3-MAND-025`, `TDB-PG3-MAND-026`, `TDB-PG3-MAND-027`, `TDB-PG3-MAND-028`, `TDB-PG3-MAND-029`, `TDB-PG3-MAND-030`, `TDB-PG3-MAND-031`, `TDB-PG3-MAND-032` | `vectors/postgres/postgres-3-runtime-control.json` |

### Ownership, movement, and redistribution vectors (`phase4`)

| Specification section | Requirement / capability | Stable test ID(s) | Vector/check location |
|---|---|---|---|
| SPEC.md §§5.8-5.10,8.3-8.5,10.2-10.4,11,17.10,17.12 | sqlite-ownership-movement-redistribution — abort no commit proof | `TDB-PHASE4-ABORT-NOCOMMIT-01` | `vectors/phase4/phase4-abort-no-commit-proof.json` |
| SPEC.md §§5.8-5.10,8.3-8.5,10.2-10.4,11,17.10,17.12 | sqlite-ownership-movement-redistribution — activation barrier | `TDB-PHASE4-BARRIER-RACE-01` | `vectors/phase4/phase4-activation-barrier.json` |
| SPEC.md §§5.8-5.10,8.3-8.5,10.2-10.4,11,17.10,17.12 | sqlite-ownership-movement-redistribution — copy and handoff | `TDB-PHASE4-COPY-HANDOFF-01` | `vectors/phase4/phase4-copy-and-handoff.json` |
| SPEC.md §§5.8-5.10,8.3-8.5,10.2-10.4,11,17.10,17.12 | sqlite-ownership-movement-redistribution — owner epoch fencing | `TDB-PHASE4-EPOCH-FENCING-01` | `vectors/phase4/phase4-owner-epoch-fencing.json` |
| SPEC.md §§5.8-5.10,8.3-8.5,10.2-10.4,11,17.10,17.12 | sqlite-ownership-movement-redistribution — prefetch cannot activate | `TDB-PHASE4-PREFETCH-NOACTIVATE-01` | `vectors/phase4/phase4-prefetch-cannot-activate.json` |
| SPEC.md §§5.10,11,17.10 | sqlite-ownership-movement-redistribution — redistribution abort | `TDB-PHASE4-BATCH-ABORT-01` | `vectors/phase4/phase4-redistribution-abort.json` |
| SPEC.md §§5.10,11,17.10 | sqlite-ownership-movement-redistribution — redistribution commit | `TDB-PHASE4-BATCH-COMMIT-01` | `vectors/phase4/phase4-redistribution-commit.json` |
| SPEC.md §§5.8-5.10,8.3-8.5,10.2-10.4,11,17.10,17.12 | sqlite-ownership-movement-redistribution — same storage handoff | `TDB-PHASE4-HANDOFF-CLOSE-01` | `vectors/phase4/phase4-same-storage-handoff.json` |
| SPEC.md §§5.8-5.10,8.3-8.5,10.2-10.4,11,17.10,17.12 | sqlite-ownership-movement-redistribution — source attestation | `TDB-PHASE4-SOURCE-ATTESTATION-01` | `vectors/phase4/phase4-source-attestation.json` |

### Multi-machine distribution vectors (`phase5`)

| Specification section | Requirement / capability | Stable test ID(s) | Vector/check location |
|---|---|---|---|
| SPEC.md §§8.2,8.6-8.8,10.2-10.4,11.7,13.3,17.7,18.2 | multi-vm-portable — ambiguous commit retry | `TDB-PHASE5-COMMIT-RETRY-01` | `vectors/phase5/phase5-ambiguous-commit-retry.json` |
| SPEC.md §§8.2,8.6-8.8,10.2-10.4,11.7,13.3,17.7,18.2 | multi-vm-portable — heartbeat suspect no activation | `TDB-PHASE5-HEARTBEAT-NOACTIVATE-01` | `vectors/phase5/phase5-heartbeat-suspect-no-activation.json` |
| SPEC.md §§8.2,8.6-8.8,10.2-10.4,11.7,13.3,17.7,18.2 | multi-vm-portable — object artifact lifecycle | `TDB-PHASE5-OBJECT-LIFECYCLE-01` | `vectors/phase5/phase5-object-artifact-lifecycle.json` |
| SPEC.md §§8.2,8.6-8.8,10.2-10.4,11.7,13.3,17.7,18.2 | multi-vm-portable — object legal hold | `TDB-PHASE5-OBJECT-LEGALHOLD-01` | `vectors/phase5/phase5-object-legal-hold.json` |
| SPEC.md §§8.2,8.6-8.8,10.2-10.4,11.7,13.3,17.7,18.2 | multi-vm-portable — partition no activation | `TDB-PHASE5-PARTITION-NOACTIVATE-01` | `vectors/phase5/phase5-partition-no-activation.json` |
| SPEC.md §§8.2,8.6-8.8,10.2-10.4,11.7,13.3,17.7,18.2 | multi-vm-portable — registry ambiguity quarantine | `TDB-PHASE5-REGISTRY-AMBIGUITY-01` | `vectors/phase5/phase5-registry-ambiguity-quarantine.json` |
| SPEC.md §§8.2,8.6-8.8,10.2-10.4,11.7,13.3,17.7,18.2 | multi-vm-portable — registry rebuild epoch | `TDB-PHASE5-REGISTRY-REBUILD-EPOCH-01` | `vectors/phase5/phase5-registry-rebuild-epoch.json` |
| SPEC.md §§8.2,8.6-8.8,10.2-10.4,11.7,13.3,17.7,18.2 | multi-vm-portable — restore failover | `TDB-PHASE5-RESTORE-FAILOVER-01` | `vectors/phase5/phase5-restore-failover.json` |

## Reserved future families

These families remain reserved for genuinely new conformance areas. They must not be used to duplicate IDs already assigned above.

| Specification area | Reserved ID family |
|---|---|
| Future ownership/fencing additions beyond current `TDB-PHASE4-*` coverage | `TDB-OWNERSHIP-*` |
| Future movement/commit/redistribution additions beyond current `TDB-PHASE4-*`/`TDB-PHASE5-*` coverage | `TDB-MOVEMENT-*` |
| Future lifecycle/archive/export/download additions beyond current `TDB-SQLITE2-*`/`TDB-PG3-*` coverage | `TDB-LIFECYCLE-*` |
| Future privacy/erasure additions beyond current `TDB-SQLITE2-*`/`TDB-PG3-*` coverage | `TDB-PRIVACY-*` |
