# tenant-db — TypeScript binding

This document is the normative TypeScript binding of the single language-neutral tenant-db specification in `../SPEC.md`. The specification owns behavior; this document owns the exact TypeScript API surface and representation choices. It does not relax isolation, ownership, privacy, durability, cancellation, or conformance requirements.

| | |
|---|---|
| Specification version | Draft 0.2.0 |
| Package version | `0.2.0-alpha.0` |
| Runtime baseline | Node.js `>=24.15.0` |
| Preferred production runtime | Node.js 26 LTS |
| TypeScript baseline | TypeScript `7.0.x`; consumers use `strict` mode |
| Module format | Compiled standards ESM only (`"type": "module"`), no CommonJS build |
| Build output | `dist/**/*.js`, `dist/**/*.d.ts`, declaration maps, source maps |
| Test runner | `node:test` |
| Runtime dependencies | Backend-local only: schema-reconciler packages, `postgres`, and `@pgsql/parser` are package dependencies; the core module has no database-driver, cloud, or orchestrator imports |

The package is still pre-1.0 alpha. A feature may be advertised as conformant only when its corresponding shared vectors and integration evidence pass in both TypeScript and Go; conformance phase names are evidence axes, not permission to claim unimplemented behavior.

## 1. Package and public module structure

One npm package is published as `@epicquest-studios/tenant-db` with these canonical subpath exports:

| Subpath | Public contents |
|---|---|
| `@epicquest-studios/tenant-db` | Backend-neutral core: identifiers, canonical JSON, timestamps, records, errors, invocation options, artifact envelope utilities, SPI/ports, runtime lifecycle types |
| `@epicquest-studios/tenant-db/sqlite` | SQLite backend adapter, execution topology, lifecycle implementation, SQLite reconciliation executor |
| `@epicquest-studios/tenant-db/postgres` | PostgreSQL backend adapter, QUERY/SCHEMA execution, lifecycle guard, PostgreSQL reconciliation executor |
| `@epicquest-studios/tenant-db/ownership` | Ownership/fencing validation and embedded ownership-store implementations |
| `@epicquest-studios/tenant-db/placement` | Placement namespace geometry and resolution primitives |
| `@epicquest-studios/tenant-db/transfer` | Artifact transfer/staging implementations, key-provider utilities, local filesystem transport, and S3-compatible object transport |
| `@epicquest-studios/tenant-db/routing` | Tenant/owner routing, authenticated forwarding markers, replay protection, and forwarding adapters |
| `@epicquest-studios/tenant-db/reconciler` | `RECONCILER_MODULE`, the contracts-only schema-reconciler integration boundary marker; concrete SQLite and PostgreSQL schema reconcilers/executors live in `/sqlite` and `/postgres` |
| `@epicquest-studios/tenant-db/controlplane` | Control-plane composition roots, lifecycle/movement/redistribution/failover/registry-recovery services, and the standalone SQLite runtime |
| `@epicquest-studios/tenant-db/testing` | Shared-vector TCK runner, deterministic barriers/gates, fake clock, failure injection, fixture utilities |
| `@epicquest-studios/tenant-db/k8s` | Optional Kubernetes deployment adapter; never required by embedded use |
| `@epicquest-studios/tenant-db/adapters/litestream` | Optional Litestream replication adapter boundary; never required by embedded use |

The package uses an explicit `exports` map and `sideEffects: false`. There is no deep import outside documented subpaths. Published packages contain compiled JavaScript because Node does not type-strip TypeScript inside `node_modules`. Source uses erasable TypeScript syntax; `enum`, `namespace`, parameter properties, and other runtime TypeScript-only constructs are forbidden.

### 1.1 Core module files

The implemented core files and public names are:

| File | Principal exports |
|---|---|
| `core/canonical-json.ts` | `JsonValue`, `JsonObject`, `CanonicalJsonError`, `canonicalJson`, `canonicalJsonBytes`, `parseCanonicalJson`, `parseCanonicalJsonBytes`, `parseJsonWithDuplicateDetection`, `compareUtf8Strings` |
| `core/timestamps.ts` | `UtcTimestamp`, `TimestampValidationError`, `parseUtcTimestamp`, `formatUtcTimestamp`, `timestampToEpochMilliseconds`, `epochMillisecondsToTimestamp` |
| `core/ids.ts` | `TenantId`, `TenantKey`, `DatabaseId`, `SchemaFingerprint`, `VirtualShardId`, `PhysicalShardIndex`, `parseTenantId`, `parseTenantKey`, `parseDatabaseId`, `parseSchemaFingerprint`, `computeVirtualShard`, `sha256First8beModV`, `computePhysicalShardIndex`, `deriveSqliteQueryPhysicalShard` |
| `core/records.ts` | Every SPEC.md §5 enum and record type, plus per-record `*Codec` objects such as `tenantRecordCodec` and `tenantArtifactManifestHeaderCodec` |
| `core/errors.ts` | `ERROR_CODES`, `ErrorCode`, `TenantDbError`, `TenantDbErrorWire`, `serializeTenantDbError`, `deserializeTenantDbError`, `tenantDbErrorToWireJson` |
| `core/call-options.ts` | `CallOptions`, `OperationDeadline`, `assertOperationCanStart`, `throwIfCancelled`, `checkInvocation`, `PageRequest`, `Page`, `normalizePageRequest` |
| `core/tdba1.ts` | `encodeTdba1Envelope`, `decodeTdba1Envelope`, `encodeTdba1EnvelopeStream`, `decodeTdba1EnvelopeStreamToStaging`, `canonicalTdba1HeaderJson`, `tdba1ManifestSha256` |
| `core/tdbtar1.ts` | `buildTdbtar1Stream`, `validateTdbtar1Stream`, small-buffer conveniences `buildTdbtar1Archive`/`validateTdbtar1Archive`, `validateTdbtar1EntryName`, `TDBTAR1_*` constants |
| `core/ports.ts` | `TenantDirectory`, `OwnershipStore`, `InstanceDirectory`, `PlacementResolver`, `Router`, `ForwardingAdapter`, `TransferTransport`, `StorageAdapter`, `StorageFence`, `ReplicationAdapter`, `KeyProvider`, `AuditSink`, observability and lifecycle ports |

The core files remain backend-neutral. Engine and control-plane subpaths now contain the executable implementations described in later sections, while package-boundary checks continue to prevent database-driver, cloud, and orchestrator dependencies from leaking into portable modules.

## 2. Type representation rules

| Specification concept | TypeScript representation |
|---|---|
| Signed int64 (`ownerEpoch`, `recordVersion`, byte counts, schema versions, generations, sequences) | `bigint` internally; canonical JSON decimal string without leading zeroes |
| Duration | `bigint` signed integer nanoseconds (`DurationNanoseconds`) for canonical record fields |
| UTC timestamp | branded canonical string `UtcTimestamp` in exact `YYYY-MM-DDTHH:MM:SS.sssZ` form |
| `TenantId`, `TenantKey`, `DatabaseId`, `SchemaFingerprint` | branded strings plus runtime parsers |
| `VirtualShardId`, `PhysicalShardIndex` | branded integers (`number`; exact because bounds are below 2^53) |
| Optional field | optional property omitted when absent; `undefined` is never serialized |
| Enumerations | lowercase hyphenated string union plus a frozen-order `as const` array |
| Lists | `readonly T[]` in public records |
| JSON objects/details | immutable-shaped `JsonObject` values |
| I/O result absent vs present | `undefined`, never nullable confusion; JSON `null` is used only where a schema explicitly requires null |

Brands are compile-time documentation only. External input is valid only after the corresponding runtime parser. `TenantKey`, operation IDs, artifact IDs, movement IDs and other UUID-shaped identifiers are lowercase canonical UUIDv7 text unless a specification record explicitly says otherwise.

### 2.1 Signed int64 rules

Internal APIs use `bigint`. Wire/control-plane JSON uses decimal strings. Validators reject exponent notation, fractions, leading zeroes, values below `-9223372036854775808`, and values above `9223372036854775807`. Arithmetic that can overflow signed int64 is a bug and must be checked before serialization. Do not use JavaScript `number` for int64 values.

### 2.2 Timestamp rules

`UtcTimestamp` is a branded string rather than `Date` because the wire format is exact millisecond UTC text and must never inherit local time-zone behavior. `parseUtcTimestamp` validates both lexical shape and real calendar dates. `formatUtcTimestamp` and `epochMillisecondsToTimestamp` convert from `Date`/epoch milliseconds when application code needs interoperation. Exactly three fractional digits and terminal `Z` are mandatory.

### 2.3 Duration rules

Canonical record durations are signed integer nanosecond `bigint` values (`DurationNanoseconds`), matching Go `time.Duration` precision and the shared wire contract. For example, a 24-hour `RetentionPolicy` duration serializes as `"86400000000000"`. Public option names that are not canonical record fields may remain millisecond conveniences only when they carry the explicit unit suffix `Ms` (for example `deadlineMs`); those conveniences are never canonical record duration fields and MUST NOT alter record wire bytes. Canonical record field names remain the exact specification names.

## 3. Canonical control-plane JSON

The binding implements canonical control-plane JSON as follows:

1. UTF-8 without insignificant whitespace.
2. Object keys sorted lexicographically by their UTF-8 byte sequences. This is equivalent to Unicode scalar order for well-formed strings and is deterministic across JavaScript and Go. Strings containing lone surrogates are rejected.
3. Duplicate object keys rejected during parsing, including nested objects.
4. Optional members omitted; `undefined` is not a JSON value.
5. Signed int64 values are canonical decimal strings.
6. Generic JSON numbers are finite IEEE-754 binary64 values in both TypeScript and Go; TypeScript represents them as JavaScript `number`. Integer-valued numbers outside the exact safe-integer range are rejected because JSON parsing would silently change them. Fields whose specification type is an unsigned shard ID or bounded count must additionally satisfy their semantic integer range. Signed int64 fields never use JSON numbers; they always use decimal strings.
7. String escaping is the shortest RFC 8259 form used by ECMAScript `JSON.stringify`: quotation mark and reverse solidus are escaped; backspace, tab, line feed, form feed, and carriage return use their short escapes; other control characters use lowercase `\u00xx`; all other Unicode scalar characters are emitted directly as UTF-8. `/` is never escaped.
8. Numbers serialize using the exact decimal lexical form specified for ECMAScript `Number::toString`/`JSON.stringify`, with no `-0`. Go must implement the same shortest-round-trip digit selection and decimal/exponent presentation rules rather than its default `%g` presentation when forms differ.
9. Unknown fields in version-1 control-plane records are rejected rather than ignored.
10. Canonical equality is byte equality after serialization, independent of input object insertion order.

`parseCanonicalJson` enforces canonical byte form. `parseJsonWithDuplicateDetection` is available when a vector/document is allowed to be non-canonical JSON but duplicate keys still must not be silently ignored. Record codecs validate required/optional fields, enums, identifier shapes, timestamps, and int64 conversion before canonical serialization.

## 4. Errors

### 4.1 Class and wire shape

The typed error class is `TenantDbError extends Error`. Its stable public properties are:

```typescript
class TenantDbError extends Error {
  readonly code: ErrorCode;
  readonly op: string;
  readonly backend: ErrorBackend | undefined;
  readonly isolation: IsolationMode | undefined;
  readonly retryable: boolean;
  readonly details: JsonObject | undefined;
  readonly ownerEpoch: bigint | undefined;
  readonly recordVersion: bigint | undefined;
}
```

`ErrorCode` is exactly the 48-code union listed in SPEC.md §7.2. `ERROR_CODES` preserves the specification order and `ERROR_CODES.length === 48`. Additional private subclassing is allowed internally, but the machine contract is the stable code plus allow-listed details. No binding may invent codes for wire/control-plane behavior.

`serializeTenantDbError(error)` returns a `TenantDbErrorWire` object; `tenantDbErrorToWireJson` returns canonical JSON. `deserializeTenantDbError` validates the exact field set, code, backend/isolation enums, int64 strings, and nested typed causes.

A nested `cause` is serialized only when it is itself a `TenantDbError`. Arbitrary driver/application causes remain internal Error cause chains and are not wire-serialized, because unrestricted messages and object graphs can leak SQL, bind values, tenant data, or secrets. `retryable` is advisory only and never makes a non-idempotent write safe to retry.

### 4.2 Privacy constraints

`message` and `details` must be privacy-minimized before constructing the error. Raw `TenantId`, raw SQL, bind values, row payloads, secret material, artifact contents, and filesystem/object paths containing unsanitized tenant data are forbidden. `TenantKey` is the preferred correlation identifier.

## 5. Invocation, cancellation, deadlines, and pagination

### 5.1 `CallOptions`

Every public I/O operation accepts an optional trailing `CallOptions` even when omitted in examples:

```typescript
interface CallOptions {
  readonly signal?: AbortSignal;
  readonly deadlineMs?: number;
  readonly operationId?: string;
  readonly traceId?: string;
}
```

- `signal` is the TypeScript cancellation token.
- `deadlineMs` is an operation-enforced relative timeout in integer milliseconds. It is not merely a caller-side `Promise.race` timeout.
- `operationId` is lowercase canonical UUIDv7 text when present. `operationId` and `traceId` are correlation metadata only; they never replace idempotency keys or durable operation IDs.

Required behavior:

1. A pre-aborted `AbortSignal` prevents side effects and throws `TenantDbError` with `CANCELLED`.
2. `assertOperationCanStart(options, op)` is mandatory at side-effect boundaries.
3. Cancellation during execution is best-effort interruption; durable records decide recovery. Cancellation never rolls back an already-committed control-plane transaction merely because the caller disappeared.
4. `deadlineMs` is enforced by the operation/worker engine. Only operation-enforced expiry maps to `DEADLINE_EXCEEDED`; a caller abandoning a promise does not.
5. Cancellation and deadline state propagate through worker RPC, streaming, artifact transfer, reconciliation, registry operations, and forwarding adapters.
6. Implementations must not use real sleeps for deterministic tests; the TCK uses `FakeClock`, explicit barriers, and failure-injection hooks.

### 5.2 Async iteration and callback scoping

Streaming rows/bytes use `AsyncIterable<Uint8Array>` for bytes or scoped `AsyncIterable<T>`/batch types for rows. Stream implementations have explicit close ownership and backpressure. Early termination of `for await` must invoke the iterator's `return()` path and release the pin/lease. Whole-artifact or whole-result memory materialization is forbidden for unbounded artifacts.

Callbacks may return `void`/`T` or `Promise<void>`/`Promise<T>`, but are always awaited before the runtime continues. Callbacks run under the lexical scope that owns their handle/transaction. Throwing or rejecting rolls back the innermost transaction/savepoint according to transaction rules and then propagates the original error with typed wrapping only where the binding defines it. Fire-and-forget callbacks are not supported.

### 5.3 Pagination

`PageRequest` has optional `cursor` and optional `limit`; the normalized default is 100 and valid limits are integers in `[1,500]`. `Page<T>` contains `items` and optional opaque `nextCursor`. Cursor contents are versioned, ordered by stable keys documented per list method, and never expose raw tenant IDs.

## 6. Runtime lifecycle

Runtimes with an explicit start phase implement `TenantDbRuntime`:

```typescript
interface TenantDbRuntime {
  readonly started: boolean;
  readonly closed: boolean;
  start(options?: CallOptions): Promise<void>;
  close(options?: CallOptions): Promise<void>;
}
```

`SqliteTenantRuntime` implements this interface. It exposes public readonly `started`/`closed` accessors, and its `start()` method is idempotent and safe to race with itself. Tenant operations also invoke `start()` internally as a guard, but that convenience does not remove the explicit lifecycle contract. Construction performs validation and object wiring only; database files, workers, and storage are not opened before start/acquisition.

Normative lifecycle for `TenantDbRuntime` implementations:

1. Construction performs validation only; it does not open network sockets, database files, workers, or storage unless explicitly documented.
2. `start()` is idempotent and safe to race with itself.
3. Public objects are safe for concurrent use after start unless a narrower contract is stated (transactions and row iterators are not concurrency-safe).
4. `close()` is idempotent, stops new acquisitions, wakes queued work, applies a close deadline, drains or cancels controllers, closes engine handles outside global locks, closes workers/adapters, and waits for scoped callbacks according to their owner contracts.
5. Operations after close fail `DATABASE_CLOSED`.
6. Close failure is reported and leaves resources accounted/quarantined. Close is never silently successful when release is unverified.

`PostgresTenantRuntime` is intentionally different. `createPostgresTenantRuntime(options)` validates the runtime/pool configuration and returns a runtime that is already active for tenant operations; there is no separate `start()` method. PostgreSQL connections are still established lazily by the underlying pool rather than eagerly during construction. `PostgresTenantRuntime` does not implement `TenantDbRuntime`, does not expose public `started` or `closed` properties, and keeps its closed state private. Its only public lifecycle operation is `close()`: the first call records closure privately and ends the pool, later calls are no-ops, and subsequent tenant operations fail with `DATABASE_CLOSED`.

## 7. Tenant and transaction API contract

The exact public tenant-facing vocabulary is closure-scoped:

```typescript
const result = await tenants.withTenant(tenantId, async (db) => {
  return db.transaction(async (tx) => {
    await tx.execute(sql, params);
    return tx.query(selectSql, selectParams);
  });
});
```

The exact core names are:

- `TenantContext` — immutable validated tenant identity, exported from core ports.
- `TenantDirectory` — control-plane catalog SPI, not a tenant data-plane handle.
- `TenantDatabase` — scoped tenant database facade supplied to `withTenant` callbacks (backend packages implement it; it is not a raw driver).
- `TenantTransaction` — transaction/savepoint facade with `execute`, `query`, `stream`, and nested `transaction`.
- `ExecuteResult` — `{ rowsAffected: bigint, lastInsertId?: bigint }`.
- `TransactionOptions` — backend-neutral options described below.
- `RawSqlOptions` — explicit privilege marker for trusted raw SQL where allowed.

TypeScript uses `execute`/`query`/`stream`, not Go's `ExecContext` vocabulary. `query<T>` and `stream<T>` type parameters are compile-time assertions only and never runtime row validation.

Required semantics:

1. Closure scoping is the default. A low-level `acquire`/`release` pair may exist for integration code, but raw driver objects (`DatabaseSync`/`Database`, postgres.js objects, pool clients, or native handles) never escape as the primary tenant API.
2. Nested transactions are SAVEPOINTs on both SQLite and PostgreSQL. `ROLLBACK TO SAVEPOINT` leaves the caller inside the outer transaction.
3. SQLite write transactions use `BEGIN IMMEDIATE`; SQLite read-only transactions may use deferred begin. PostgreSQL mode selection is defined in `SPEC.md` §18.
4. `TransactionOptions` has this exact shape:

   ```typescript
   interface TransactionOptions {
     readonly mode?: "deferred" | "immediate" | "exclusive";
     readonly readOnly?: boolean;
     readonly postgresIsolation?: "read-committed" | "repeatable-read" | "serializable";
     readonly timeoutMs?: number;
   }
   ```

   Unsupported or contradictory combinations fail fast with a typed configuration/error code as specified by the backend; they are never silently downgraded.
5. Tenant-scoped SQLite QUERY access uses repository/query-builder methods that mechanically apply tenant predicates. Arbitrary raw SQL in SQLite QUERY mode is privileged trusted SQL and must be explicitly marked:

   ```typescript
   interface RawSqlOptions {
     readonly privilegedTrustedSql: true;
     readonly justification: string;
   }
   ```

   PostgreSQL QUERY raw SQL still runs inside the required pinned transaction with transaction-local RLS context. Raw SQL never relaxes authorization.
6. Transactions, statements, row iterators, and savepoints are not safe for concurrent use.
7. Rows/streams pin their generation-scoped tenant handle until exhausted or closed. Use after release, eviction, owner fencing, or runtime close fails closed with a typed error.
8. There is no public prepared-statement API in v1. Internal small per-connection statement caches are allowed and must be finalized before close.

## 8. SQLite execution modes and resource configuration

The SQLite package supports exactly two execution modes:

```typescript
type SqliteExecutionMode = "direct" | "worker";

interface SqliteEngineOptions {
  readonly executionMode?: SqliteExecutionMode;       // default "worker" for tenant serving
  readonly workerCount?: number;                      // logical affinity metric; not a shared worker pool
  readonly maxOpenDatabases?: number;                 // default 128
  readonly maxQueuedOperations?: number;
  readonly busyTimeoutMs?: number;                    // default 5000
  readonly transactionCallbackTimeoutMs?: number;
  readonly idleCloseMs?: number;                      // default 300000
  readonly statementCachePerDatabase?: number;        // default 32
  readonly processStatementCacheCap?: number;         // default 2048
  readonly maxConcurrentOperationsPerWorker?: number;
}
```

`direct` is synchronous SQLite execution on the caller thread for tests, CLIs, and explicitly low-concurrency embedding. `worker` is the production default: one dedicated, terminable OS-process lane per open tenant database, with deterministic database-to-lane affinity while open. All operations for a database execute in its owning lane. Raw `node:sqlite` objects never cross lane boundaries. The number of serving lanes is bounded by `maxOpenDatabases`; it is not a tenant-count-independent worker-thread pool. (`workerCount` remains only as legacy/compatibility configuration surface and does not create a shared preemptible `worker_threads` pool.)

Declarative transaction batches are the preferred worker-mode write path for pure SQL sequences. Callback transactions pin a worker connection for their callback lifetime, carry a timeout, and must not perform unrelated network I/O while holding the transaction.

The default SQLite driver is Node's built-in `node:sqlite`, feature-detected across Node `>=24.15.0` and Node 26 naming aliases. `better-sqlite3` may exist only as an optional peer adapter after passing conformance; it is never required by core/default installation.


### 8.1 Process-lane cancellation and SQL error mapping

`node:sqlite` is synchronous and exposes no interrupt handle. Worker mode therefore uses a dedicated terminable OS-process lane for each open tenant database rather than pretending that `worker_threads` can preempt a blocked native SQLite call. Cancellation or drain-deadline expiry SIGKILLs only the affected database lane; the parent treats observed process exit as verified connection closure because all SQLite file descriptors owned by that process are closed by the kernel. Normal close still uses the SQLite close path and verifies statement/object accounting. Direct mode cannot preempt the caller thread; it enforces per-database invocation serialization so close and suspended asynchronous reconciliation work cannot overlap.

SQLite driver errors are mapped to the narrow stable taxonomy in SPEC.md. `SQLITE_BUSY`/`LOCKED` map to retryable `DATABASE_BUSY`, interruption to `CANCELLED`, corruption/foreign-image errors to `DATABASE_CORRUPT`, full/NOMEM resource failures to `RESOURCE_EXHAUSTED`, and otherwise unclassified statement/constraint errors to `MIGRATION_FAILED` because Draft 0.2.0 intentionally has no generic SQL-statement error code. SQL text, bind values, and row payloads never enter worker error details; only privacy-safe numeric/extended driver codes are retained.

## 9. PostgreSQL driver and tenant context

The reference PostgreSQL driver adapter is `postgres` (postgres.js) pinned to the organizationally verified 4.1.x line. It remains confined to the PostgreSQL backend/adapter dependency boundary and is never a core transitive dependency. `sql.begin` connection pinning, transaction-local tenant context, savepoints, reset behavior, and cursor streaming must satisfy `SPEC.md` §18 exactly.

Tenant identity is explicit first. `AsyncLocalStorage` may provide ergonomics but never becomes the source of truth:

- every low-level operation accepts or closes over explicit immutable `TenantContext`;
- `withTenant` validates context and fails closed;
- no default tenant exists;
- nested different-tenant context is forbidden unless an explicitly privileged control-plane API is used;
- `enterWith()` is forbidden;
- pooled connection internals never infer tenant identity from reusable session state.

## 10. Artifact streams, encryption, and observability

### 10.1 Artifact streams

`TransferTransport` accepts and returns `AsyncIterable<Uint8Array>`. Implementations must stream bounded chunks and must not require whole-artifact memory materialization. Publication is atomic at the transport boundary: temporary unique staging object/stream first, independent verification second, conditional/atomic publication third, catalog transition last.

`tdba1` canonical headers are bounded at 16 MiB (`TDBA1_MAX_HEADER_BYTES`) in both one-shot and streaming producers/consumers. `encodeTdba1EnvelopeStream` assumes the manifest was constructed after plaintext staging measurement, as required by SPEC.md §5.5. Bytes yielded by an encoder stream are staging bytes until iteration completes successfully. `decodeTdba1EnvelopeStreamToStaging` writes plaintext only to a caller-supplied staging sink; `commit()` is called only after trailing GCM tag, compression stream, payload length, and cleartext digest validation all pass. On failure `abort()` is invoked and staged plaintext must be discarded.

### 10.2 Keys

Raw data keys are `Uint8Array` values confined to `KeyProvider`/artifact codec boundaries. They are never logged, included in audit details, or exposed in error details. `createTdba1EncryptionMaterial` exists only for local/test generation; production keys come from `KeyProvider` custody policy with fresh random 256-bit data keys and fresh random 96-bit nonces per artifact.

### 10.3 Observability

`AuditSink` receives structured append-oriented `AuditEvent` values. Metrics/logging ports are small injected interfaces (`MetricsSink`, `Logger`) and do not hard-wire a vendor. Raw tenant IDs are forbidden as default metric labels. Logs, metrics, traces, and audit events never include row payloads, bind values, raw SQL text, export/backup bytes, or secret key material.

### 10.4 Forwarding authentication

Phase 6 forwarding evidence is HMAC-SHA256 domain-separated as `tenant-db-forward-v1` and is bound to the tenant key, target endpoint, request ID, channel, and canonical request metadata. `InProcessForwardingAdapter` consumes a marker at most once per endpoint and rejects missing, invalid, or insufficiently bound evidence before invoking the deployment `authenticate` hook. Unbound legacy markers are rejected by default; `allowLegacyUnboundMarkers` is a compatibility-only escape hatch and must not be enabled for new deployments. Internal authentication secrets must be at least 16 bytes in this in-process reference adapter and should be much longer randomly generated values in production.

## 11. schema-reconciler integration dependency

The required integration baseline is schema-reconciler `v0.11.0` as stated in `SPEC.md` §12. The TypeScript package currently pins the organizational packages `@epicquest-studios/schema-reconciler-core`, `@epicquest-studios/schema-reconciler-sqlite`, and `@epicquest-studios/schema-reconciler-postgresql` through the reviewed local tarballs in `typescript/vendor/` and `package-lock.json`. The portable `reconciler` module may depend on schema-reconciler SPI/API packages, but never imports concrete tenant-db `sqlite` or `postgres` modules. Backend packages supply narrow `ReconciliationExecutor` implementations. Dependency-version changes require package-boundary checks and cross-language conformance evidence in the same reviewed change.

## 12. Module boundary verification

The compile-time dependency direction is enforced by `scripts/check-module-dag.mjs` and the package script `npm run check:boundaries`. The checker statically scans `typescript/src` imports (including type-only and dynamic imports), enforces the SPEC.md §4.2 direction, rejects cycles, and rejects Kubernetes/cloud/orchestrator/database-driver leakage into portable modules.

The package-boundary test deliberately constructs a temporary illegal import and proves the checker exits nonzero. This negative proof is mandatory; a checker that cannot fail is not evidence.

Required gates for TypeScript changes are:

```bash
cd typescript
npm run typecheck
npm run build
npm test
npm run check:boundaries
npm run bench # runs benchmarks/sqlite-phase1-bench.ts plus bench/run-benchmarks.mjs through bench/run-all-benchmarks.mjs
node ../scripts/check-module-dag.mjs
```

## 13. Shared conformance consumption

`@epicquest-studios/tenant-db/testing` reads vector files from `spec/conformance/vectors/**/*.json`. Vector applicability is selected only by the explicit matrix fields (`phase`, `capability`, `mode`, `backend`, `deploymentProfile`, `languages`); implementations must not infer applicability from file location alone. Outcomes are machine-readable stable objects conforming to `spec/conformance/report-schema.json`: exactly `reportVersion`, `phase`, `status`, `vectorCount`, `passed`, `failed`, `skipped`, and `outcomes`; outcome arrays are sorted lexicographically by `vectorId`; operation entries contain only `index`, `operation`, `status`, `actual`, and `expected`; no timing, local file-path, host, or environment fields are emitted. The TypeScript emitter writes canonical JSON bytes. Skips are permitted only when the vector's applicability matrix does not select the implementation or an explicitly declared backend capability is absent, and skips are represented by the aggregate `skipped` count in the normalized core report.

Conformance concurrency uses `DeterministicBarrier`, `DeterministicGate`, `FakeClock`, and `FailureInjector`. Real-time sleeps, random ordering, hidden wall-clock dependence, and uncontrolled failure injection are nonconforming test behavior.
