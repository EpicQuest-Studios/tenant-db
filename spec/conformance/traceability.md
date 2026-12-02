# tenant-db conformance traceability matrix

This matrix maps normative specification sections to stable test IDs. IDs are never reused. Phase 0 covers the cross-language contract skeleton only; empty later-phase rows are intentionally not claimed.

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

## Reserved later-phase families

These families are reserved so later vectors do not collide with core-0 IDs. They are not implemented or claimed in Phase 0.

| Specification area | Reserved ID family |
|---|---|
| SQLite open/provisioning/runtime | `TDB-SQLITE-*` |
| PostgreSQL RLS/SCHEMA/runtime | `TDB-PG-*` |
| Ownership/fencing/drain | `TDB-OWNERSHIP-*` |
| Movement/commit/redistribution | `TDB-MOVEMENT-*` |
| Lifecycle/archive/export/download | `TDB-LIFECYCLE-*` |
| Privacy/erasure | `TDB-PRIVACY-*` |
