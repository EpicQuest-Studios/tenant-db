# tenant-db shared conformance vectors

`spec/conformance` is the language-neutral executable contract shared by the TypeScript and Go implementations. The files are data, not implementation snapshots: once a stable vector ID is published, its meaning may be tightened only when the specification itself is tightened; it must never be silently reused for different behavior.

## File layout

```text
spec/conformance/
  README.md
  vector-schema.json
  report-schema.json
  traceability.md
  vectors/
    core/       # backend-neutral core serialization/error/cancellation/artifact vectors
    sqlite/     # sqlite-1 engine, metadata, handle, transaction, and reconciler vectors
    sqlite2/    # sqlite-2 lifecycle, artifact, restore, crash-recovery, and privacy vectors
    postgres/   # postgres-3 runtime/control/RLS/SCHEMA/lifecycle vectors
    phase4/     # ownership, movement, and redistribution vectors
    phase5/     # multi-machine registry, object-transport, failover, and recovery vectors
```

A `.json` file may contain either one vector object or an array of vector objects. Arrays are used only to keep closely related vectors in one file; every vector still has its own stable `id` and independent applicability matrix. `vector-schema.json` is a JSON Schema 2020-12 document for that file shape.

## Vector shape

Every vector has exactly these top-level fields:

| Field | Meaning |
|---|---|
| `id` | Stable test ID such as `TDB-CORE0-SER-001` |
| `specRef` | Normative reference, for example `SPEC.md §7.2` |
| `phase` | Phase/evidence gate in the schema taxonomy (`core-0`, a numbered `sqlite-N`/`postgres-N` gate, or a numbered `phaseN` gate); current vectors use `core-0`, `sqlite-1`, `sqlite-2`, `postgres-3`, `phase4`, or `phase5` |
| `capability` | Fine-grained capability name used for reporting and selection |
| `mode` | `not-applicable`, `embedded`, `sqlite-query`, `sqlite-database`, `postgres-query`, `postgres-schema`, or `all` |
| `backend` | `backend-neutral`, `sqlite`, `postgres`, `registry`, `transport`, `replication`, or `all` |
| `deploymentProfile` | `profile-neutral`, one SPEC.md §13 profile, `shared-cluster`, or `all` |
| `languages` | Languages required to execute the vector (`typescript`, `go`, or both) |
| `setup` | Deterministic language-neutral fixture state |
| `operations` | Ordered operation objects. Every object has an `op` discriminator; remaining fields are operation-specific |
| `expected` | `results`, aligned by index with `operations` |

`embedded` selects embedded SQLite execution/control-plane vectors that are not specific to one SQLite tenant isolation mode. `shared-cluster` is the PostgreSQL shared-cluster conformance topology; it is backend-specific evidence rather than one of the portable deployment profiles defined in SPEC.md §13.

Expected results use one of two forms:

```json
{"status":"ok","value":{}}
{"status":"error","error":{"code":"ARTIFACT_CORRUPT"}}
```

Typed runtime failures assert stable SPEC.md error codes in `error.code`. Local validation failures that are not specification runtime errors assert stable harness `error.kind` strings such as `duplicate-key`, `unknown-field`, `invalid-timestamp`, or `invalid-error-wire`. Messages are intentionally not part of cross-language equality because wording is not normative.

## Applicability matrix

File location is organizational only. Runners must select vectors using the explicit matrix fields:

1. `phase` decides when the vector becomes mandatory.
2. `capability` identifies the feature being certified.
3. `mode` selects embedded SQLite/control-plane behavior (`embedded`), selects a tenant isolation mode (`sqlite-query`, `sqlite-database`, `postgres-query`, `postgres-schema`), or declares mode neutrality.
4. `backend` selects the implementation backend/port domain.
5. `deploymentProfile` selects the deployment topology or PostgreSQL shared-cluster backend evidence.
6. `languages` states which language bindings must pass the vector.

A runner may skip a vector only when the matrix does not select that runner or when a backend explicitly does not implement a vector's declared optional capability. Skips must be counted and machine-reported. Silent absence is a conformance failure.

## Operation vocabulary

The core-0 portable serialization/error/cancellation/artifact vocabulary includes these language-neutral operations:

| Operation | Purpose |
|---|---|
| `canonicalize-json` | Serialize a JSON value in canonical control-plane form |
| `parse-canonical-json` | Parse and require canonical form, duplicate-key rejection, and UTF-8 validity |
| `validate-record` | Validate/round-trip a named version-1 control-plane record codec |
| `validate-timestamp` | Validate exact UTC `YYYY-MM-DDTHH:MM:SS.sssZ` shape and calendar correctness |
| `hash-virtual-shard` | Apply `sha256-first8be-mod-v` to canonical UTF-8 identifier input |
| `derive-physical-shard` | Derive SQLite QUERY `physicalShardIndex`, `sq-N` database ID, and first shard |
| `serialize-error` / `deserialize-error` | Validate typed-error wire shape and typed reconstruction |
| `simulate-prestart` | Prove pre-start cancellation/deadline behavior and zero side effects |
| `deadline-check` | Exercise operation-enforced deadline boundaries using a fake clock |
| `encode-tdba1` / `decode-tdba1` | Exercise canonical artifact-header framing, digests, compression/encryption, cap enforcement, and rejection behavior |
| `roundtrip-tdba1` | Encode then decode a payload and report whether zstd storage used a real compressed block |
| `validate-tdbtar1` | Validate the deterministic POSIX ustar `tdbtar1` table-bundle profile |

`TenantId` is the only normative input for tenant placement hashing (SPEC.md §5.8). `hash-virtual-shard` also accepts other canonical identifier strings in core-0 so both languages prove they use identical UTF-8 byte input, big-endian digest interpretation, and modulus arithmetic for identifier-related hash vectors; those additional cases do not redefine placement authority.

## Deterministic concurrency and time

Concurrency vectors must use deterministic barriers/gates and failure injection. They must not use sleeps, random scheduling, wall-clock timeouts, or hidden mutation shared between cases. Time-dependent behavior uses a fake clock with explicit advancement. Failure injection is ordered and count-based, so replaying the same vector produces exactly the same failure sequence.

The TypeScript harness exposes `DeterministicBarrier`, `DeterministicGate`, `FakeClock`, and `FailureInjector` through `@epicquest-studios/tenant-db/testing`. The Go harness provides the same semantics with language-idiomatic types. Engine-specific suites add operation discriminators for provisioning, runtime admission, backup/export/restore, erasure, ownership, movement, object storage, failover, and recovery; the vector JSON files remain the authoritative operation inputs.

## Artifact goldens

Artifact vectors store exact lowercase hexadecimal envelope bytes. The fixed nonce/key material in vectors is test-only input needed for deterministic golden bytes; production encryption always uses fresh random data keys and nonces. The vector bytes assert:

- magic `TDBA1\n`;
- unsigned big-endian uint32 header length;
- canonical header JSON;
- correct compression/encryption ordering;
- exact AES-GCM AAD (magic || length || canonical header);
- trailing 16-byte GCM authentication tag;
- payload length/digest validation;
- rejection of malformed, truncated, tampered, circular, unsupported, or over-limit artifacts.

`tdbtar1` vectors store complete small archives as base64 so mutation cases are exact bytes rather than descriptions subject to implementation drift.

Large artifact-header producer inputs must not be pasted into vectors as megabytes of repeated text. An `encode-tdba1`/`roundtrip-tdba1` operation may instead contain an `expandHeaderStrings` object. Each key is a header string field omitted from the literal `header` object; each value has exactly `prefix`, `repeat`, and integer `repeatCount` members. Before invoking the implementation, runners deterministically set that field to `prefix + repeat repeated repeatCount times`. This expansion is conformance-input generation only, not artifact wire syntax, and implementations must still validate the fully expanded header exactly as though it had been supplied literally.

## Machine-readable outcomes

Runners produce the normalized report contract defined exactly by `report-schema.json`:

```json
{
  "reportVersion": 1,
  "phase": "core-0",
  "status": "pass",
  "vectorCount": 91,
  "passed": 91,
  "failed": 0,
  "skipped": 0,
  "outcomes": []
}
```

Every outcome has exactly `vectorId`, `status`, and `operations`; every operation outcome has exactly `index`, `operation`, `status`, `actual`, and `expected`. Outcomes are sorted lexicographically by `vectorId`. Reports contain no timings, local file paths, host/environment metadata, or other nondeterministic execution diagnostics, and no optional side-channel arrays such as `skippedOutcomes` in the normalized core shape. Emitters write canonical JSON bytes.

Outcome comparison is canonical structural equality, not object key ordering. Reports must include vector IDs and operation indexes for failures so a TypeScript/Go diff can be investigated without log scraping.

## Traceability

`traceability.md` maps specification sections to stable IDs across every implemented phase. Every vector change must update that matrix in the same commit as the vector.
