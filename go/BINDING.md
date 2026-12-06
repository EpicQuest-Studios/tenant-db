# tenant-db Go binding

Status: **Draft 0.2.0 binding contract**

Module: `github.com/EpicQuest-Studios/tenant-db/go`

Minimum Go version: **Go 1.26.0** (`go.mod` uses exactly `go 1.26.0`)

This document is the Go language-binding contract for the single language-neutral specification in `../SPEC.md`. It does not relax that specification. The Go implementation is pre-1.0; conformance phase names are evidence axes, and no feature may be advertised as conformant until its shared vectors pass in both Go and TypeScript.

---

## 1. Module, versions, and dependencies

1. The Go module path is exactly:

   ```text
   github.com/EpicQuest-Studios/tenant-db/go
   ```

2. Go **1.26** is the minimum supported toolchain. CI currently tests Go 1.26 and Go 1.27. Language or standard-library features newer than the declared minimum may not be used unless the minimum is changed in the same reviewed change.
3. `core` has **zero external dependencies** and uses only the Go standard library.
4. Driver posture:
   - The certified SQLite driver is `modernc.org/sqlite`; its exact version is pinned in `go.mod`. Driver capabilities common to both language bindings are verified before dependent features are advertised.
   - The certified PostgreSQL driver is `github.com/jackc/pgx/v5` with `pgxpool`; its exact version is pinned in `go.mod`. `database/sql` bridging is used only where required by the schema-reconciler SPI or an explicitly certified adapter boundary.
   - PostgreSQL SQL admission uses `github.com/pganalyze/pg_query_go/v6` inside the PostgreSQL backend boundary; zstd streaming support uses `github.com/klauspost/compress/zstd` outside `core`.
   - Other drivers are non-conforming until separately certified against the shared vectors.
5. `schema-reconciler` integration uses `github.com/EpicQuest-Studios/schema-reconciler/go` at the immutable pseudo-version `v0.0.0-20261201183637-a04155fae900` (upstream commit `a04155fae900c3d4b7ea22ecdaf94fe0f278ee50`, the reviewed post-`v0.11.0` source containing the SQLite dialect). The upstream `v0.11.0` tag is a repository-root tag rather than the nested-module tag `go/v...` required by Go semantic import versioning, so `v0.11.0` cannot be fetched for this module through the default Go module proxy (`unknown revision go/v0.11.0`). The pseudo-version is cryptographically pinned in `go.sum`; no sibling checkout, `replace` directive, `go.work` file, or committed Go `vendor/` tree is required for the standalone repository build. Once upstream publishes a proper nested-module semantic-version tag, the dependency must move to that semver in one reviewed change.
6. Kubernetes, orchestrator, etcd/Consul, and cloud-vendor SDKs are forbidden in portable packages. Optional adapters depend inward only and may become separate packages or nested modules when dependency weight justifies it.

---

## 2. Package structure and public API shape

The package DAG is:

```text
core
  <- sqlite
  <- postgres
  <- ownership
  <- placement
  <- transfer
  <- routing (may also use placement)
  <- reconciler
  <- controlplane
  <- optional adapters
  <- tck/testing/composition roots
```

Packages currently present:

| Package | Current public content |
|---|---|
| `core` | identifiers, canonical JSON, records/enums, errors, call/page types, `tdba1`/`tdbtar1`, SPI ports |
| `sqlite` | embedded SQLite engine, handle lifecycle, transactions, backup, provisioning, metadata, logical export, local registry |
| `postgres` | PostgreSQL runtime/control/migrator adapters, RLS/SCHEMA enforcement, lifecycle/privacy/artifact operations, registry implementations |
| `ownership` | ownership access validation and failover helpers |
| `placement` | namespace geometry, hashing, and resolution |
| `transfer` | local filesystem and S3-compatible artifact transports plus movement-state helpers |
| `routing` | tenant routing and authenticated forwarding primitives |
| `reconciler` | schema-reconciler integration hooks |
| `controlplane` | standalone composition, lifecycle/archive/export/delete/restore/privacy, movement, redistribution, failover, registry recovery |
| `k8s` | optional Kubernetes adapter; portable packages compile without it |
| `tck` | shared-vector runner, fake clock, deterministic barriers, failure injection |
| `conformance` | package-boundary and security conformance tests |

Public identifiers follow normal Go initialisms (`TenantID` aliases are provided), while the normative spec spellings such as `TenantId`, `DatabaseId`, and `ParseTenantId` remain available where needed for cross-language traceability. Canonical JSON field names remain exactly the camelCase names in `SPEC.md`; Go field names never alter wire names.

---

## 3. Context, cancellation, deadlines, and lifecycle

1. Every operation that can block, perform I/O, mutate durable state, or execute backend work accepts `context.Context` as its first parameter.
2. Implementations must not ignore a non-nil context. A nil context is accepted only by convenience boundary helpers that explicitly substitute `context.Background`; library internals must not use nil context acceptance to bypass cancellation.
3. `core.CallOptions` contains:
   - `Context context.Context`;
   - `Deadline *time.Duration`, an optional **relative maximum duration** whose presence is unambiguous: nil means no operation deadline, while a non-nil zero duration means the operation is already expired;
   - `OperationID core.OperationId`;
   - `TraceID string`.
4. `CallOptions.EffectiveContext` applies every non-nil relative deadline with `context.WithTimeout`, including zero. Negative durations are rejected by validation. If the parent context already has an earlier deadline, normal context semantics make the earlier deadline win. Callers must invoke the returned cancel function. `core.NewOperationDeadline` constructs deterministic deadline helpers, `OperationDeadline.Check` treats equality with the deadline as expired, and `core.AssertOperationCanStart(ctx, options, now)` is the required pre-side-effect gate (context cancellation takes precedence over deadline expiry).
5. `context.Canceled` maps to typed `CANCELLED`; `context.DeadlineExceeded` maps to typed `DEADLINE_EXCEEDED`. The latter is used only when the operation enforced its own time bound, not merely when a caller abandoned a result channel.
6. Cancellation before start prevents side effects. Cancellation during execution is best-effort interruption; durable operation/placement/lifecycle records govern recovery. A committed control-plane CAS is never rolled back merely because the caller disappeared.
7. Streaming artifact readers/writers check cancellation at chunk boundaries. Go cannot forcibly interrupt every third-party blocking `io.Reader`/`io.Writer`; adapters must therefore use cancellation-aware transports. Chunk-boundary cancellation is still mandatory and conformance-tested.
8. Runtime lifecycle for implementations that expose managers follows `SPEC.md` §7.3: construction is side-effect-light, `Start`/`Close` are idempotent, operations after close fail with `DATABASE_CLOSED` or the documented terminal error using that stable code, and close waits for scoped callbacks subject to a close deadline.

---

## 4. Errors, sentinels, wrapping, and wire JSON

### 4.1 Typed error shape

`core.Error` implements `error` and carries the canonical fields:

```go
type Error struct {
    Code          ErrorCode
    Op            string
    Backend       *ErrorBackend
    Isolation     *IsolationMode
    Retryable     bool
    Message       string
    Details       JSONObject
    OwnerEpoch    *int64
    RecordVersion *int64
    Cause         error // internal only; serialized as a privacy-minimized chain
}
```

`Message` and `Details` must already be privacy-minimized. The binding does not promise that arbitrary backend error text is safe; adapters must classify/redact before placing it in these fields or logs.

### 4.2 Stable codes and sentinels

All 48 `ErrorCode` constants from `SPEC.md` §7.2 exist as `ErrorCode...` constants. Each has a package sentinel of the form `ErrTenantNotFound`, `ErrOwnerFenced`, `ErrStaleEpoch`, `ErrOwnerMoved`, `ErrCancelled`, `ErrDeadlineExceeded`, and so on. `SentinelForCode` performs the lookup.

Sentinels are compared by stable code, not pointer identity. `(*Error).Is` implements that comparison, so the following remains true across copied or wire-reconstructed typed errors:

```go
errors.Is(err, core.ErrOwnerFenced)
```

Internal causes are ordinary Go causes: constructors such as `WrapError` install `Cause`, `Unwrap` exposes it, and `%w` traversal with `errors.Is`/`errors.As` works. `Retryable` is advisory only and never authorizes automatic retry of a non-idempotent write.

### 4.3 Canonical wire form

`json.Marshal` on `core.Error` emits canonical JSON with sorted keys and decimal-string int64 metadata. `json.Unmarshal` rejects unknown fields and unknown codes and reconstructs typed causes by code where present.

The optional wire member `cause` is a nested typed-error object when the direct cause is itself a `*core.Error`:

```json
{"code":"STALE_EPOCH","op":"ownership.cas","retryable":true,"message":"newer epoch exists"}
```

Arbitrary untyped Go/application causes remain internal to `errors.Is`/`errors.As` traversal and are not wire-serialized, because unrestricted messages and object graphs can leak SQL, bind values, tenant data, or secrets. The original early-draft Go array-chain representation is not accepted when decoding; array-form `cause` values are rejected cleanly. Stable machine handling keys on top-level `code` and structured details.

---

## 5. Integer, time, duration, and canonical JSON representation

1. Signed 64-bit integer fields are native `int64` in Go and decimal strings in canonical JSON. This includes `ownerEpoch`, `recordVersion`, versions, generations, sequences, and byte counts. Leading zeroes are rejected in parsed canonical int64 strings.
2. Unsigned shard IDs and bounded counts use Go unsigned/int types as appropriate and JSON numbers, never exceeding `2^53-1`.
3. Timestamps are `time.Time` internally and exact UTC `YYYY-MM-DDTHH:MM:SS.sssZ` strings canonically. Encoding rejects sub-millisecond precision rather than truncating it. Parsing rejects offsets, lowercase `z`, missing fractional digits, and impossible calendar dates.
4. SPEC `duration` fields are `time.Duration` internally. Canonical JSON v1 represents them as decimal strings of signed nanoseconds. This binding choice is exact, language-neutral, and ordering-stable; for example 24 hours is `"86400000000000"`. TypeScript must use the same representation in shared vectors.
5. Canonical JSON is UTF-8, emits no insignificant whitespace, lexicographically sorts object keys by byte order, rejects duplicate keys, and rejects unknown fields in typed v1 control-plane records. Optional members are omitted rather than null; explicit null is rejected in typed record fields. Null remains representable only inside explicitly generic extension objects.
6. Generic extension objects use finite IEEE-754 binary64 numbers, matching TypeScript. Decoding validates exact binary64 round-trip, rejects NaN/infinities, negative zero, integer values outside the exact safe-integer range, and malformed number syntax. Canonical numeric output follows ECMAScript number formatting (including exponent notation where required) and removes redundant leading zeros or trailing fractional zeros.
7. Unicode is preserved as UTF-8 when valid; invalid UTF-8 input is rejected. No Unicode normalization is applied by tenant-db.
8. `MarshalCanonical`, `UnmarshalCanonical`, and `CanonicalizeJSON` are the conformance entry points. Record types also implement `json.Marshaler`/`json.Unmarshaler` using the same rules.


### Pagination

`core.PageRequest.Limit` is `*int` so omission is distinguishable from an explicit zero. Nil applies the default limit of 100. Explicit limits must be in the inclusive range 1 through 500; zero, negative, and larger values fail `VALIDATION_FAILED`.

---

## 6. `database/sql`, drivers, pinning, and row scoping

These rules are normative for the SQLite and PostgreSQL engine implementations.

1. SQLite tenant databases use one correctness profile per logical database: `MaxOpenConns(1)` and `MaxIdleConns(1)` when accessed through `database/sql`, or an equivalent single-connection pinned executor. Multi-connection accidental write serialization is not a substitute for explicit transaction ownership.
2. Operations requiring pinning use a scoped `*sql.Conn` or driver-native equivalent. A tenant operation never silently migrates between physical connections inside one transactional unit.
3. PostgreSQL QUERY uses `pgxpool` acquisition plus a pinned connection for every tenant-scoped operation, including single-statement reads. Transaction-local tenant context is set and reset exactly as specified in `SPEC.md` §18; pooled connections with dirty state are discarded rather than reused.
4. Rows/iterators are scoped values. They must be closed by the owning API before transaction completion or callback return. Close errors participate in operation outcome. No row object may escape the scoped callback unless explicitly documented as detached and fully materialized.
5. Query construction never concatenates raw `TenantId` or tenant-controlled values into SQL. Identifiers are centrally validated/quoted. Bind values are forbidden in logs/traces/audit.
6. Arbitrary raw SQL in SQLite QUERY mode is privileged trusted SQL only and must use a name that cannot be mistaken for tenant-safe scoped access. Tenant-safe access uses constrained repository/data-access methods that mechanically apply tenant predicates.
7. `database/sql` driver handles are implementation details. They never become the public tenant API and never cross package boundaries into `ownership`, `reconciler`, or `controlplane`.

---

## 7. Transactions, nesting, read-only operations, and raw SQL

The implemented SQLite and PostgreSQL engines follow these binding rules:

1. Public transaction APIs accept context and serializable options. Options are not closures and must distinguish:
   - read-write versus explicitly read-only transactions;
   - SQLite deferred versus `BEGIN IMMEDIATE` write intent;
   - ordinary tenant-scoped SQL versus privileged raw SQL.
2. Nested logical transactions use savepoints. Commit/rollback of a nested scope never commits or rolls back the outer transaction. Savepoint names are generated internally and cannot be tenant-controlled SQL fragments.
3. A callback-scoped transaction rolls back on panic, callback error, context cancellation before commit, or close-time abandonment according to engine capability. Recovery is explicit; panic is rethrown after rollback/cleanup.
4. Explicit read-only options must map to engine enforcement where available. Documentation and errors must not claim stronger isolation than the backend provides.
5. Single-statement tenant reads still obey the same transaction/pinning rules as multi-statement operations in PostgreSQL QUERY.
6. Idle-in-transaction and maximum transaction-duration enforcement are resource-safety requirements, not optional observability. Expired work is cancelled/rolled back according to engine capability and accounted as a fault.

---

## 8. Artifact readers, writers, compression, and encryption

`core` implements the `tdba1` envelope and strict `tdbtar1` validator.

### 8.1 Envelope API

```go
func WriteEnvelope(ctx context.Context, dst io.Writer,
    manifest TenantArtifactManifest, plaintext io.Reader,
    options EnvelopeWriteOptions) (*EnvelopeWriteResult, error)

func ReadEnvelope(ctx context.Context, src io.Reader, dst io.Writer,
    options EnvelopeReadOptions) (*EnvelopeReadResult, error)
```

1. Payloads are `io.Reader`/`io.Writer` streams. Whole-artifact memory materialization is forbidden.
2. `WriteEnvelope` first spools plaintext in bounded chunks to a temporary file so exact plaintext length/digest is known before the header. The spool is private to the call and removed by the call. Payload output is then streamed.
3. `storedByteLength` and `storedSha256` are catalog-only measurements of the complete envelope and are never header members.
4. `ReadEnvelope` must write only to a staging destination. Authentication is complete only when the trailing tag/digest checks succeed; callers must discard or quarantine staging output on error.
5. Compression order is compress-then-encrypt; consumption reverses this as decrypt-then-decompress. `none` is built in. `zstd` is supplied through `RegisterCompressionCodec` by an adapter so `core` remains dependency-free. The hook must implement streaming `io` interfaces. The conformance harness registers a real `github.com/klauspost/compress/zstd` streaming adapter outside `core` and verifies compressed frames emitted by TypeScript.
6. AES-256-GCM uses a 32-byte data key and 12-byte nonce. Production callers leave nonce/data-key generation to the writer. Test-provided keys/nonces are for deterministic conformance vectors only. The encrypted payload including the 16-byte tag is capped at 32 GiB.
7. AAD is exactly envelope magic, encoded header length, and canonical header bytes. Key wrapping occurs through `KeyProvider`; plaintext key material never enters audit/log/error details.
8. `ValidateTDBTAR1` strictly validates the deterministic ustar profile. It rejects extension or lenient tar interpretations rather than attempting recovery.

---

## 9. Observability, audit, and privacy hooks

1. `AuditSink` is append-oriented and receives structured `AuditEvent` values. Required event families are those in `SPEC.md` §8.10.
2. `MetricsHook` and `LogHook` are intentionally small injected ports. Implementations may adapt them to OpenTelemetry, Prometheus, structured logging, or application-specific systems outside `core`.
3. Raw `TenantId` is forbidden in metric labels, ordinary log fields, traces, object keys, exception messages, download URLs, and quarantine path segments. `TenantKey` is the preferred pseudonymous correlation key.
4. Labels/field keys must be allow-listed and bounded. SQL text, bind values, row payloads, export/backup contents, encryption keys, and secret material are forbidden in all observability paths.
5. Errors carry safe messages/details. Wrapping an unsafe backend error as a cause does not authorize printing that cause into tenant-visible or privacy-sensitive sinks.

---

## 10. SPI and package-boundary verification

1. Backend-neutral SPI interfaces live in `core/ports.go`: `TenantDirectory`, `OwnershipStore`, `InstanceDirectory`, `PlacementResolver`, `Router`, `ForwardingAdapter`, `TransferTransport`, `StorageAdapter`, `StorageFence`, `ReplicationAdapter`, `KeyProvider`, `AuditSink`, `ReconcilerAdapter`, `ReconciliationExecutor`, and the engine-injected `DatabaseLifecyclePort`.
2. Interfaces accept context first, use stream types for large payloads, use serializable filter/transition structures rather than closures, and return typed errors.
3. Engine packages implement narrow ports; composition wires them. `ownership` must not import `sqlite`; `reconciler` must not import `sqlite` or `postgres`; `sqlite` and `postgres` are siblings.
4. The mandatory compile-time boundary proof is:

   ```sh
   go test ./conformance -run TestModuleImportDAG -count=1
   ```

   The test scans Go AST imports and includes a deliberate synthetic bad-import fixture that must fail. It does not merely document the DAG.
5. Portable package tests run with:

   ```sh
   go build ./... && go vet ./... && go test -race -count=1 ./...
   ```

6. Shared vectors are consumed by `go/tck`. Vector files are language-neutral JSON/JSONL and stable outcomes must match TypeScript byte-for-byte where bytes or canonical strings are part of the outcome.
