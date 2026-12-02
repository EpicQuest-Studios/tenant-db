# tenant-db Core Specification

Status: **Draft 0.2.0**  
Date: 2026-12-02  
Audience: implementers of the TypeScript and Go bindings, reviewers, and deployment integrators.

This document is the authoritative, language-neutral core contract for `tenant-db`. It follows the schema-reconciler contract model: this core `SPEC.md`, the engine specifications `SPEC-SQLITE.md` and `SPEC-PG.md`, one normative `BINDING.md` per language, and executable conformance suites (TCKs) consuming shared scenario identifiers and vectors.

`PROPOSAL.md` and the files under `reviews/` are historical/design inputs. They are informative, not normative. Where they conflict with this specification family, this document plus the applicable engine specification wins.

The key words **MUST**, **MUST NOT**, **SHOULD**, **SHOULD NOT**, and **MAY** are interpreted as in RFC 2119. Values shown as exact strings, integers, states, field names, or ordering rules are normative unless explicitly marked configurable. “Pod” means only the Kubernetes form of the more general **application instance**.

## 0. Specification family and precedence

1. `SPEC.md` (this document) owns cross-cutting architecture, identity, lifecycle/privacy, control-plane records, SPI semantics, distribution, artifact envelopes, schema-reconciler integration, conformance rules, and acceptance invariants.
2. `SPEC-SQLITE.md` owns SQLite storage layout, metadata schema, handles, concurrency, checkpoint/backup, Litestream, movement execution, and SQLite privacy operations. It may refine this document but must never weaken a core invariant.
3. `SPEC-PG.md` owns PostgreSQL tenant-key mapping, RLS/SCHEMA isolation, roles, pooling, fleet reconciliation, export/restore, and PostgreSQL privacy operations. It may refine this document but must never weaken a core invariant.
4. `PLAN.md` is the implementation plan. It does not override normative behavior.
5. A contradiction between core and an engine specification is a specification defect. Until corrected, implementers must choose the stricter interpretation that preserves tenant isolation, write fencing, erasure suppression, and fail-closed behavior.

---

## 1. Purpose, scope, and architectural compromise

`tenant-db` is a reusable multi-tenant database runtime with native TypeScript and Go implementations. It provides:

1. SQLite tenant data access with database-per-tenant (`DATABASE`) and shared-table (`QUERY`) isolation.
2. PostgreSQL tenant data access with shared-table row isolation (`QUERY`) and schema-per-tenant namespace isolation (`SCHEMA`).
3. Bounded tenant-database provisioning, activation, eviction, checkpointing, backup, archive, export, restore, deletion, purge, and privacy-erasure lifecycles.
4. Portable ownership and distribution for SQLite database files across one or more application instances without requiring Kubernetes.
5. Tenant-aware whole-request routing primitives. Individual SQL statements MUST NOT cross a network boundary as a remote SQL protocol.
6. schema-reconciler integration for declarative schema convergence.
7. Cross-language compatibility of SQLite artifacts, control-plane metadata, error codes, lifecycle semantics, and conformance outcomes.
8. Observability and audit hooks sufficient to operate bounded multi-tenant systems without leaking tenant data.

PostgreSQL support is independent of SQLite ownership, routing, placement, and movement. PostgreSQL remains an ordinary client/server database to which multiple application instances connect directly. PostgreSQL tenant lifecycle metadata is control-plane state in `TenantDirectory`; it is not SQLite ownership state.

### 1.1 Non-goals

`tenant-db` MUST NOT become or require:

- a general-purpose ORM;
- a SQL parser/rewriter claiming to make arbitrary shared-table SQL tenant-safe;
- a remote SQL server or per-query network proxy;
- a distributed database, consensus implementation, synchronous replication engine, or Raft/etcd dependency;
- a Kubernetes operator or a library with mandatory Kubernetes APIs/client dependencies;
- active access to SQLite WAL database files over NFS/SMB/CIFS-like network filesystems;
- concurrent active ownership of the same SQLite database file;
- PostgreSQL database-per-tenant in the initial release;
- transparent cross-machine failover for node-local SQLite files;
- a claim of full GDPR compliance by itself. tenant-db supplies lifecycle, portability, erasure, inventory, evidence, and restore-suppression primitives; controllers/applications remain responsible for legal basis, identity verification, proportionality, exceptions, downstream propagation, and data-subject discovery.

### 1.2 Architectural compromise

The SQLite architecture deliberately chooses:

- local persistent storage on the machine hosting the active owner;
- exactly one active owner per SQLite database file;
- many tenant database files per owner instance;
- independent ownership of disjoint tenant sets across instances;
- whole-request routing/forwarding instead of remote SQL;
- application-level consistent transfer/restore instead of imaginary volume mobility;
- explicit availability trade-offs rather than hidden split-brain risk.

The consequences are accepted product constraints:

1. A machine failure makes local tenant bytes unavailable until the machine returns or a validated restore-based failover is performed.
2. Automatic redistribution is safe for planned membership changes with participating sources; unverified machine death cannot be distinguished from a partition and therefore blocks unsafe copy activation.
3. Continuous replication reduces recovery-point loss but does not make failover synchronous or free.
4. Local persistent volumes are primary storage, not migration machinery.
5. PostgreSQL is unaffected by these SQLite storage constraints.

---

## 2. Identity, serialization, and privacy classification

### 2.1 Identifier types

| Concept | Type | Normative rule |
|---|---|---|
| `TenantId` | string | External opaque tenant identity, 1–64 characters matching `^[A-Za-z0-9_-]{1,64}$`. Validated at runtime in every language. It is never concatenated into a filesystem path, object key, SQL identifier, or metric label. |
| `TenantKey` | string | Internal tenant-incarnation key: lowercase canonical UUIDv7 text. Generated at provisioning. It is stable across suspend/archive/unarchive for that tenant incarnation. Recreating the same `TenantId` after purge/erasure MUST generate a new `TenantKey`. It is the PostgreSQL RLS key and the preferred pseudonymous audit/correlation key. |
| `DatabaseId` | string | Internally generated safe lowercase identifier matching `^[a-z][a-z0-9-]{2,63}$`. SQLite DATABASE mode generates `dbt-` plus 32 lowercase hex characters. SQLite QUERY physical shard files use `sq-` plus the decimal physical shard index. |
| `VirtualShardId` | unsigned integer | Stable hash bucket in `[0,V)`. JSON representation is exact because `V <= 4096`. |
| `PhysicalShardIndex` | unsigned integer | Deterministic index of a SQLite QUERY physical file in `[0,V/G)`. |
| `InstanceId` | string | Stable logical application-instance identity across process restarts. It identifies an owner plus its storage attachment, not merely an OS process. |
| `IncarnationId` | string | Unique identifier generated on each process boot. Observability/debugging only; never proof of death. |
| `OwnerEpoch` | signed int64 | Store-generated monotonically increasing fencing token for one `PlacementRecord`. It never decreases. It is never compared across different `databaseId` values. |
| `RecordVersion` | signed int64 | Store-generated monotonically increasing mutation version for CAS. Distinct conceptually from `OwnerEpoch` even if one counter is used internally. |
| `MovementId`, `OperationId`, `ArtifactId`, `BatchId`, `PlanId`, `ExportId`, `ErasureId`, `GrantId`, `FenceId` | string | Lowercase canonical UUIDv7 unless a record explicitly states otherwise. |
| `SchemaUnitId` | string | Stable schema-convergence unit identity defined in §12. |
| `SchemaFingerprint` | string | Lowercase hexadecimal SHA-256 produced or attested by schema-reconciler over its canonical desired-schema representation. tenant-db treats the input as opaque but validates lowercase hex length 64. |

### 2.2 Canonical control-plane serialization

Canonical control-plane JSON uses the exact camelCase field names in this document.

1. Signed 64-bit integer fields (`ownerEpoch`, `recordVersion`, byte counts, versions, generations, sequences, epochs) serialize as decimal strings in canonical JSON. Language bindings expose native 64-bit integer/bigint types internally.
2. Canonical duration fields are signed 64-bit integer **nanoseconds** and serialize as canonical decimal strings. For example, 24 hours is exactly `"86400000000000"`. Language bindings expose signed 64-bit integer/bigint duration values internally; operation-option conveniences that use another unit must carry an explicit unit suffix and MUST NOT change canonical record bytes.
3. Unsigned shard IDs and small bounded counts may serialize as JSON numbers when their maximum is below `2^53`.
4. Generic JSON numbers (including numbers inside extension objects such as error `details`) are finite IEEE-754 binary64 values in every language. Canonical serialization uses the shortest decimal/exponent lexical form that round-trips to the same binary64 value according to ECMAScript `Number::toString`/`JSON.stringify` rules, rejects `-0`, and rejects integer-valued numbers outside the exact safe-integer range unless a specification field explicitly defines a wider exact representation.
5. Timestamps serialize in UTC as `YYYY-MM-DDTHH:MM:SS.sssZ` with exactly three fractional digits.
6. Enumerations are case-sensitive lowercase strings; multiword enum values use hyphens.
7. Canonical JSON is UTF-8, has no insignificant whitespace, lexicographically sorts object keys, rejects duplicate keys, and does not depend on input field order for equality.
8. Unknown fields are rejected for control-plane records at version 1 rather than silently ignored.
9. Canonical serialization, hash vectors, Unicode handling, duration units, generic-number round-trips, int64 boundary values, and round-trip equality are conformance-tested.

### 2.3 Privacy classification of identifiers

1. `TenantId` MAY be personal data or commercially sensitive. “Opaque” means uninterpreted by the runtime, not pseudonymous.
2. `TenantKey` is a pseudonymous random identifier. It may appear in audit events, tenant-owned rows, internal manifests, and control-plane correlation fields.
3. Raw `TenantId` MUST NOT appear in metric labels, ordinary logs, traces, exception messages, object-storage keys, quarantine path segments, artifact IDs, or download URLs.
4. Raw `TenantId` MAY appear only in access-controlled control-plane tenant records and privileged audit records where retention policy requires it.
5. Audit, metrics, logs, and traces MUST NOT contain raw SQL text, bind values, row payloads, export contents, backup contents, or secret key material.
6. Erasure tombstones and completion evidence SHOULD retain only `TenantKey`, a keyed lookup hash where needed, evidence hashes, timestamps, and copy-propagation state.

### 2.4 Tenant-key decision for PostgreSQL

PostgreSQL tenant isolation uses `TenantKey`, not external `TenantId`, as the database row key. Canonical PostgreSQL QUERY tables carry `tenant_id uuid NOT NULL` containing `TenantKey`. The transaction-local GUC carries the canonical UUID text. This resolves the external-ID/key-type mismatch without restricting valid external tenant IDs to UUID shape. Engine details are normative in `SPEC-PG.md`.

---

## 3. Isolation modes and security boundaries

| Backend | QUERY | SCHEMA | DATABASE |
|---|---|---|---|
| SQLite | Supported | Unsupported | Supported |
| PostgreSQL | Supported | Supported initially as namespace/lifecycle isolation | Out of initial scope |

### 3.1 SQLite DATABASE

Each tenant receives an independent SQLite database file. The file is the isolation boundary. Raw SQL is permitted inside that tenant database because cross-tenant access requires addressing another file, which tenant-facing connections must not attach.

### 3.2 SQLite QUERY

Multiple tenants share tables distinguished by tenant key columns. SQLite has no row-level security. Unrestricted raw SQL MUST NOT be represented as a safe tenant boundary. Implementations MUST provide tenant-scoped repository/data-access methods or a constrained query builder that mechanically applies tenant predicates. Arbitrary raw SQL in this mode is privileged trusted SQL and MUST be named as such.

### 3.3 PostgreSQL QUERY

PostgreSQL QUERY defaults to database-enforced RLS. The required role, policy, transaction, reset, and reconciliation contracts are defined in `SPEC-PG.md`. Every tenant-scoped operation, including a single-statement read, executes inside a transaction on a pinned connection with transaction-local tenant context.

An application-enforced mode MAY exist only under a clearly weaker name/configuration. It MUST NOT be labelled strong database-enforced isolation.

### 3.4 PostgreSQL SCHEMA

Initial PostgreSQL SCHEMA mode is namespace and lifecycle isolation under a shared runtime role. It is not by itself a database-enforced privilege boundary. Schema identifiers are provisioned values, validated and centrally quoted. Tenant selection uses transaction-local `search_path` or fully qualified names. Documentation MUST NOT overstate the boundary.

---

## 4. Module architecture and dependency rules

### 4.1 Logical modules

| Module | Responsibility |
|---|---|
| `core` | Identity/context, records, lifecycle/privacy types, errors, canonical serialization, observability/audit types, backend-neutral ports. No implementation dependencies. |
| `sqlite` | SQLite driver adapter, execution topology, handle manager, transactions, checkpoint/backup/close implementation, SQLite reconciliation executor, SQLite lifecycle execution. Depends only on `core` and approved SQLite drivers. |
| `postgres` | PostgreSQL driver adapter, lifecycle guard, RLS/SCHEMA execution, pool/reset discipline, PostgreSQL reconciliation executor and lifecycle execution. Depends only on `core` and approved PostgreSQL drivers. |
| `ownership` | Owner activation, epoch validation, generation-scoped fencing, drain/freeze/close coordination. Depends only on `core`; it receives engine lifecycle ports by injection and MUST NOT import `sqlite`. |
| `placement` | Placement namespace, virtual-shard hashing, physical-shard derivation, resolution and cache invalidation. Depends only on `core`. |
| `transfer` | Artifact envelope, staging, checksum/encryption orchestration, validation, artifact transport port use. Depends only on `core`. |
| `routing` | Tenant/owner resolution primitives, route-cache contract, forwarding decision types and at-most-once marker logic. Depends on `core` and `placement`. |
| `reconciler` | Adapter boundary into schema-reconciler, version metadata helpers, fan-out scheduling logic. Depends on `core` and schema-reconciler SPI/API, never concrete `sqlite` or `postgres` packages. |
| `controlplane` | Provisioning, lifecycle operations, movement coordination, redistribution planner, recovery scanners, composition of ownership/placement/transfer/reconciler ports. May depend on all portable core modules but not deployment platforms. |
| `testing` | TCK harness hooks, deterministic barriers, failure injection, fixture utilities. May depend on everything for tests. |

### 4.2 Mandatory acyclic dependency direction

The compile-time direction MUST be enforceable by package-boundary tests:

```text
core
  <- sqlite
  <- postgres
  <- ownership
  <- placement
  <- transfer
  <- routing
  <- reconciler
  <- controlplane
  <- optional adapters
  <- testing/composition roots
```

More precisely:

1. `sqlite` and `postgres` are siblings. Neither imports the other.
2. `sqlite` MUST NOT import `ownership`, `reconciler`, `controlplane`, `routing`, Kubernetes, or deployment adapters. It implements narrow ports declared in `core` (for example `DatabaseLifecyclePort` and `ReconciliationExecutor`) that are wired by composition.
3. `ownership` MUST NOT import `sqlite`. It invokes injected backend-neutral lifecycle ports for drain/freeze/checkpoint/close.
4. `reconciler` MUST NOT import `sqlite` or `postgres`. It invokes injected `ReconciliationExecutor` implementations supplied by those backends.
5. `controlplane` composes engines, ownership, placement, transfer, and reconciler. Engine-specific provisioning details remain behind ports or in engine packages.
6. Optional deployment, registry, object-storage, forwarding, and replication integrations live outside the portable core and depend inward only.

### 4.3 Optional adapters

| Adapter | Purpose | Required/optional |
|---|---|---|
| `embedded-static` | Single-process static placement and in-process ownership/lifecycle store. | Required reference adapter. |
| `local-sqlite-registry` | Same-machine multi-process control-plane registry stored on local disk. | Required for `local-multi-process`. |
| `postgres-registry` | Multi-machine durable CAS registry using PostgreSQL. | Required reference distributed adapter. |
| `local-fs-transfer` | Local filesystem artifact transport for tests and same-machine/disjoint-root movement. | Required. |
| `object-storage-transfer` | S3-compatible/rustfs-style artifact staging. | Required for multi-machine reference deployment. |
| `litestream` | Optional continuous replication/restore integration. | Optional external binary integration, never core dependency. |
| `docker-compose` | Example/static deployment wiring. | Example adapter. |
| `kubernetes` | Pod/StatefulSet identity, node/PVC topology, lifecycle events, optional CRD ownership store. | Optional adapter package. Core MUST compile without it. |
| `nomad`/`systemd`/other | Equivalent identity/discovery/lifecycle integrations. | Community/future adapters. |

### 4.4 External dependency rules

1. `core`, `sqlite`, `postgres`, `ownership`, `placement`, `controlplane`, `transfer`, `routing`, and `reconciler` MUST NOT import Kubernetes, etcd, Consul, or cloud-vendor SDKs.
2. Object-storage SDKs MUST be isolated in transfer adapters. A presigned-URL/simple HTTP implementation is preferred.
3. PostgreSQL driver dependencies are confined to PostgreSQL backend/adapters.
4. SQLite driver dependencies are confined to SQLite backend/adapters.
5. Optional native dependencies MUST be peer/optional dependencies in TypeScript and separate backend packages/modules in Go when their dependency weight justifies it.
6. Applications choosing embedded/local modes MUST NOT receive Kubernetes or cloud dependencies transitively. Package-boundary conformance tests are mandatory.

---

## 5. Core control-plane records

The field names below are normative canonical JSON/control-plane names. Optional fields are omitted rather than serialized as null unless a schema explicitly requires null. Language bindings may use idiomatic case internally but must round-trip exactly.

### 5.1 `TenantRecord`

```text
TenantRecord {
  tenantId?: TenantId                 // required except in minimized erased tombstones
  tenantKey: TenantKey
  isolation: "sqlite-query" | "sqlite-database" | "postgres-query" | "postgres-schema"
  state: TenantLifecycleState
  namespaceId?: string                // sqlite modes with placement; default "default"
  databaseId?: DatabaseId             // required for sqlite-database; forbidden otherwise
  shardId?: VirtualShardId            // sqlite modes with distributed placement
  physicalShardIndex?: integer        // required for sqlite-query; forbidden otherwise
  schemaName?: string                 // postgres-schema only
  schemaUnitId?: SchemaUnitId
  retentionClass?: string
  retentionUntil?: timestamp
  legalHoldId?: string
  lifecycleGeneration: int64
  createdAt: timestamp
  updatedAt: timestamp
  recordVersion: int64
}
```

`TenantLifecycleState` is exactly:

```text
provisioning | active | suspended | archiving | archived | restoring |
deleting | deleted | purging | purged | erasing | erased
```

State meanings:

| State | Meaning | Data-plane admission |
|---|---|---|
| `provisioning` | Creation/reconciliation not complete. | Ordinary access fails `TENANT_PROVISIONING`; an idempotent provisioning caller may wait. |
| `active` | Normal service. | Reads/writes allowed subject to engine rules. |
| `suspended` | Intentionally inactive but retained. | Reads/writes fail `TENANT_SUSPENDED`; authorized export/archive/erase control operations may run. |
| `archiving` | Archive operation in progress; writes blocked. | Fails `TENANT_STATE_CONFLICT`. |
| `archived` | Inactive retention-managed tenant. | Reads/writes fail `TENANT_ARCHIVED`; restore/export/erase may be authorized. |
| `restoring` | Restore/unarchive in progress. | Fails `TENANT_RESTORING`. |
| `deleting` | Operational deletion in progress. | Fails `TENANT_DELETING`. |
| `deleted` | Operational tombstone after primary offlining; retained copies may exist. | Fails `TENANT_DELETED`. |
| `purging` | Retention purge in progress. | Fails `TENANT_DELETED`. |
| `purged` | Operational purge complete for cataloged primary/retained copies. Not equivalent to privacy erasure. | Fails `TENANT_DELETED`. |
| `erasing` | Privacy erasure in progress. | Fails `TENANT_ERASING`. |
| `erased` | Privacy-erasure tombstone; restoration of pre-erasure copies forbidden. | Fails `TENANT_ERASED`. |

Successful transition rules:

1. `provisioning -> active` only after engine validation, schema verification, placement/lifecycle registration, and durability publication complete.
2. `active <-> suspended` through explicit operations.
3. `active|suspended|archived -> archiving -> archived` for archive workflows.
4. `active|suspended|archived|deleted -> restoring -> active|suspended|archived` according to restore kind/options; `export-import` creating a new tenant incarnation transitions `provisioning -> restoring -> active|suspended` (or `provisioning -> active`).
5. `provisioning|active|suspended|archived -> deleting -> deleted` (including cleanup of failed/abandoned provisioning); `deleted|archived|purged -> purging -> purged` (where `purged -> purging -> purged` handles idempotent purge of newly expired retained artifacts).
6. `active|suspended|archived|deleted|purged -> erasing -> erased` for privacy erasure.
7. `erased` is terminal for that tenant incarnation. Recreation of the same external `TenantId` is a new tenant incarnation, requires explicit control-plane approval when an erasure tombstone exists, and MUST allocate a new `TenantKey`, `DatabaseId`/`schemaName`, and `lifecycleGeneration`.
8. A failed operation does not silently change tenant state. Recovery either resumes the operation, returns the tenant to the recorded prior stable state through a compensating transition, or leaves it blocked with explicit operator evidence. The exact recovery matrix is engine-specific where bytes are involved.

### 5.2 `LifecycleOperationRecord`

```text
LifecycleOperationRecord {
  operationId: OperationId
  idempotencyKey: string
  tenantKey: TenantKey
  tenantIdHash?: string              // keyed/pseudonymous lookup hash, never required raw TenantId
  kind: "provision" | "suspend" | "resume" | "archive" | "restore" |
        "export" | "delete" | "purge" | "erase"
  state: "pending" | "running" | "blocked" | "waiting-approval" |
         "completed" | "failed" | "cancelled"
  priorTenantState?: TenantLifecycleState
  targetTenantState?: TenantLifecycleState
  artifactIds?: ArtifactId[]
  checkpoint?: object                 // engine-specific but serializable and privacy-minimized
  errorCode?: string
  actorRef: string                    // pseudonymous or access-controlled actor reference
  reason: string
  approvalRef?: string
  createdAt: timestamp
  updatedAt: timestamp
  completedAt?: timestamp
  recordVersion: int64
}
```

Every lifecycle operation is durable before side effects, idempotent by `(kind, tenantId, idempotencyKey)` for `provision` (returning the same generated `TenantKey` and `operationId` on retry before `TenantKey` is known to the caller) and by `(kind, tenantKey, idempotencyKey)` for all post-creation operations, cancellable where feasible, and crash-recoverable. Cancellation never means that already-committed control-plane transactions are rolled back; recovery uses the durable state.

### 5.3 Retention and legal-hold records

```text
RetentionPolicy {
  retentionClass: string
  movementArtifactRetention: duration
  quarantineRetention: duration
  backupRetention: duration
  archiveRetention: duration
  exportRetention: duration
  downloadGrantTtl: duration
  privacyTombstoneRetention: duration
  requireExplicitProductionReview: boolean
  recordVersion: int64
}

LegalHold {
  legalHoldId: string
  tenantKey?: TenantKey
  scope: string
  authorityRef: string
  reason: string
  createdAt: timestamp
  expiresAt: timestamp               // indefinite holds are forbidden
  state: "active" | "expired" | "released"
  recordVersion: int64
}
```

Reference development defaults are: movement artifacts 24 hours, quarantine 7 days, archives 400 days, exports 24 hours, download grants 1 hour, privacy tombstones for the longest configured backup/PITR retention plus 30 days. Production deployments MUST choose explicit values; these defaults are implementation starting points, not legal advice.

### 5.4 `ArtifactRecord` and `TenantArtifactManifest`

`ArtifactRecord` is catalog metadata; `TenantArtifactManifest` is the immutable artifact description. Artifact object keys MUST use random artifact/database IDs, never raw tenant IDs.

```text
ArtifactRecord {
  artifactId: ArtifactId
  tenantKey?: TenantKey
  databaseId?: DatabaseId
  purpose: "movement-prefetch" | "movement-final" | "backup" | "archive" |
           "export" | "restore-test"
  state: "staging" | "published" | "available" | "expired" |
         "purge-pending" | "purged" | "failed"
  locator: ArtifactLocator
  manifestSha256: string              // lowercase hex SHA-256 of canonicalJson(header) bytes authenticated in AAD
  retentionClass: string
  retainUntil?: timestamp
  legalHoldId?: string
  createdAt: timestamp
  validatedAt?: timestamp
  purgedAt?: timestamp
  recordVersion: int64
}
```

```text
TenantArtifactManifest {
  formatVersion: 1
  envelope: "tdba1"
  artifactId: ArtifactId
  purpose: ArtifactPurpose
  artifactKind: "sqlite-database-image" | "sqlite-logical-export" |
                "postgres-copy-bundle" | "postgres-schema-dump" |
                "jsonl-table-bundle"
  engine: "sqlite" | "postgres"
  isolation: IsolationMode
  tenantKey?: TenantKey               // no raw TenantId in artifacts
  databaseId?: DatabaseId
  schemaName?: string
  shardId?: VirtualShardId
  sourceInstanceId?: InstanceId
  sourceOwnerEpoch?: int64
  movementId?: MovementId
  writeFenceId?: FenceId
  writeFenceSequence?: int64
  backupSequence?: int64
  coverage: "prefetch-nonauthoritative" | "consistent-snapshot" |
            "complete-post-freeze" | "archive-point" | "export-snapshot"
  schemaUnitId?: SchemaUnitId
  targetSchemaVersion?: int64
  appliedSchemaVersion?: int64
  schemaFingerprint?: SchemaFingerprint
  sqliteApplicationId?: int32
  tenantDbMetadataVersion?: int64
  tableManifest?: TableArtifactEntry[]
  sharedDependencyManifest?: SharedDependencyEntry[]
  payloadMediaType: string
  compression: "none" | "zstd"
  encryption?: ArtifactEncryption
  payloadByteLength: int64
  payloadSha256?: string              // cleartext only when encryption is absent
  storedByteLength: int64
  storedSha256: string
  createdAt: timestamp
}
```

`TableArtifactEntry` records table name, tenant key column, export/erase ordering, row count, byte length, checksum, foreign-key dependencies, and inclusion/exclusion reason. `SharedDependencyEntry` records extensions, types, functions, sequences, shared reference tables, ownership, version, and whether the dependency is required for restore.

### 5.5 Canonical artifact envelope `tdba1`

Every cross-language artifact is a single immutable byte stream:

```text
"TDBA1\n" || uint32be(headerByteLength) || canonicalJson(header) || payloadBytes
```

`headerByteLength` MUST be nonzero and MUST NOT exceed `16 MiB` (`16777216` bytes). This is a normative parser/producer bound, not merely an implementation heuristic; oversized headers fail `ARTIFACT_FORMAT_UNSUPPORTED` before implementations allocate or spool the declared header bytes.

Processing order is mandatory:

1. Serialize engine payload bytes (`sqlite` database image, deterministic POSIX ustar export bundle, PostgreSQL COPY bundle, or `pg_dump` custom bytes) into a staging file/stream first so exact `payloadByteLength` (and `payloadSha256` when unencrypted) is measured before emitting the header, then stream in bounded chunks without whole-artifact RAM materialization.
2. If compression is `zstd`, compress the plaintext payload as exactly one complete zstd data frame with no bytes before or after that frame. Consumers MUST reject malformed, truncated, concatenated/skippable-frame, or trailing-byte zstd payloads before trusting decompressed output. `none` is the only other v1 value.
3. If encryption is present, encrypt the compressed/plain payload with AES-256-GCM using a fresh random 256-bit data key and a fresh random 96-bit nonce. The encrypted payload bytes are exactly `ciphertext || tag`, where `tag` is the 16-byte GCM authentication tag. Single-pass AES-256-GCM encrypted payload length in `tdba1` v1 MUST NOT exceed `32 GiB` (`34359738368` bytes); the capped quantity is exactly `byteLength(ciphertext) + 16`, not the plaintext `payloadByteLength` and not ciphertext length alone. Larger encrypted payloads fail `ARTIFACT_FORMAT_UNSUPPORTED`.
4. The authenticated additional data is exactly the envelope magic, encoded header length, and canonical header bytes.
5. The header is the canonical JSON projection of `TenantArtifactManifest` **excluding** `storedByteLength` and `storedSha256`. Those two values are catalog-only post-publication measurements of the complete envelope and MUST NOT be header members; embedding them would be circular.
6. Publish the complete envelope atomically, then compute catalog `storedByteLength` as total envelope length and catalog `storedSha256` as SHA-256 over the exact complete envelope bytes.
7. `payloadSha256` is omitted from cleartext artifact headers for encrypted artifacts. When needed for validation, it is held in access-controlled catalog metadata. Unencrypted artifacts include it in the header/manifest.
8. Consumers MUST stream decrypted output only to a staging destination and MUST NOT activate, publish, or trust any plaintext bytes until the trailing 16-byte GCM authentication tag and header digests verify; authentication failure discards the staging target and fails `ARTIFACT_CORRUPT`.

```text
ArtifactEncryption {
  algorithm: "AES-256-GCM"
  keyId: string                       // key-encryption-key/custody reference
  wrappedDataKey: string              // base64url, no padding
  nonce: string                       // base64url, no padding, 12 bytes decoded
  aadProfile: "tdba1-v1"
}
```

Deterministic table bundles use the portable POSIX.1-1988 `ustar` tar profile `tdbtar1`: regular files only; `magic = "ustar\0"`, `version = "00"`, `devmajor = 0`, `devminor = 0`; no PAX/GNU extensions, sparse entries, device nodes, links, sockets, or directories as semantic payload entries; relative member names matching `^[A-Za-z0-9._/-]{1,100}$` with no leading `/` or `.`, no empty interior path segment (`//` is forbidden), and no `..` segment; single-member size strictly below `8 GiB` (`8589934592` bytes, failing larger members with `ARTIFACT_FORMAT_UNSUPPORTED`); members sorted bytewise by UTF-8 path; mode `0644`; uid/gid zero; uname/gname empty; mtime zero; typeflag `0`; standard zero end blocks. Numeric tar fields use fixed-width zero-padded octal digits terminated by NUL; in particular the standard ustar checksum field is exactly six octal digits followed by NUL and one space. Leading-space, base-256, unpadded, empty, or otherwise lenient numeric forms are nonconforming. Table member filenames are deterministic ordinal names such as `tables/000001.csv`; logical table names live only in `manifest.json`. Producers and consumers MUST reject nonconforming profile entries rather than interpreting them leniently.

Format-version rejection, trailing corruption, compression/encryption ordering, digest validation, streaming verification, and cross-language decrypt/decompress/validate round-trips are conformance-tested.

### 5.6 `DownloadGrant`

```text
DownloadGrant {
  grantId: GrantId
  exportId: ArtifactId
  tenantKey: TenantKey
  state: "active" | "expired" | "revoked" | "exhausted" | "purged"
  requesterRef: string
  delivery: "application-mediated" | "signed-url"
  expiresAt: timestamp
  maxDownloads?: integer
  downloadCount: integer
  createdAt: timestamp
  lastDownloadedAt?: timestamp
  revokedAt?: timestamp
  recordVersion: int64
}
```

tenant-db owns grant creation, expiry, revocation, audit metadata, and artifact deletion eligibility. Non-active grant access fails closed with stable codes: `expired` → `DOWNLOAD_GRANT_EXPIRED`; `revoked` or `exhausted` → `ARTIFACT_ACCESS_DENIED` (with `details.grantState`); `purged` → `EXPORT_NOT_FOUND` (or `ARTIFACT_ACCESS_DENIED` when policy hides existence). Actual HTTP serving or signed-url issuance is adapter/application responsibility. Every grant creation, successful download, denied download, revocation, expiry, and purge produces an audit event. Downloaded recipient copies are outside tenant-db control and MUST be documented as such.

### 5.7 Privacy inventory and erasure records

Applications using shared-row modes or data-subject-scoped privacy operations MUST supply a versioned tenant-data inventory. Without it, tenant-db MUST fail shared-mode tenant export/erasure with `PRIVACY_INVENTORY_MISSING` rather than guessing.

```text
TenantDataInventory {
  inventoryVersion: string
  tables: [{
    table: string
    tenantKeyColumn: string
    ownership: "tenant" | "shared-reference" | "internal" | "derived"
    includeInTenantExport: boolean
    exportOrder: integer
    eraseOrder: integer
    foreignKeys: object[]
    piiColumns?: string[]
    exclusionReason?: string
  }]
  externalObjectRefs?: object[]
}
```

```text
ErasureRecord {
  erasureId: ErasureId
  tenantKey?: TenantKey
  dataSubjectRef?: string              // application-pseudonymized subject reference
  scope: "tenant" | "data-subject"
  state: "pending" | "approved" | "quiescing" | "deleting" |
         "propagating" | "completed" | "blocked" | "failed" | "cancelled"
  legalException?: { type: string, authorityRef: string, expiresAt: timestamp }
  requestedAt: timestamp
  dueAt: timestamp
  copyPropagation: object              // copy class -> propagation entry
  suppressionRequiredUntil: timestamp
  evidenceHash?: string
  completedAt?: timestamp
  recordVersion: int64
}
```

Copy classes are: `primary`, `quarantine`, `transfer-artifact`, `backup-artifact`, `archive-artifact`, `export-artifact`, `download-cache`, `replica`, `object-version`, `control-plane`, `control-plane-backup`, `log-trace`, `delivered-copy`. Propagation entry states are `pending`, `in-progress`, `completed`, `blocked`, `not-applicable`, and `retention-exception`. Every `retention-exception` requires explicit legal/retention evidence and an absolute expiry.

### 5.8 Placement namespace and physical shard records

```text
PlacementNamespace {
  namespaceId: string                  // default "default"
  virtualShardCount: integer           // V, default 1024, power of two 256..4096
  queryPhysicalShardGroupSize: integer // G, power of two 1..64, default 16
  hashAlgorithm: "sha256-first8be-mod-v"
  hashVersion: 1
  state: "active" | "frozen" | "retired"
  createdAt: timestamp
  recordVersion: int64
}
```

The tenant hash is SHA-256 over UTF-8 `TenantId`; interpret the first 8 digest bytes as unsigned big-endian and compute `shardId = value mod V`. `V` and `G` are immutable after namespace creation. Re-sharding/changing `V` or `G` is out of scope for v1 and requires a new namespace/migration design.

For SQLite QUERY:

```text
physicalShardIndex = floor(shardId / G)
databaseId = "sq-" + decimal(physicalShardIndex)
```

```text
PhysicalShardRecord {
  namespaceId: string
  physicalShardIndex: integer
  databaseId: DatabaseId
  firstShardId: VirtualShardId
  shardCount: integer
  state: "planned" | "provisioning" | "active" | "deleting" | "retired"
  schemaUnitId: SchemaUnitId
  createdAt: timestamp
  updatedAt: timestamp
  recordVersion: int64
}
```

In `sqlite-query` mode, all `G` virtual shards `[firstShardId, firstShardId + G - 1]` map to one physical file `sq-{physicalShardIndex}`. Those `G` virtual-shard assignments MUST always share one `ownerInstanceId` and move together as one atomic `G`-shard group.

### 5.9 Instance, shard assignment, placement, and movement records

```text
InstanceRecord {
  instanceId: InstanceId
  incarnationId: IncarnationId
  state: "joining" | "active" | "draining" | "offline" | "decommissioned"
  storageAffinity: string
  capacityWeight?: number
  endpoint?: string
  startedAt: timestamp
  lastHeartbeatAt?: timestamp
  metadata?: object                    // privacy-classified; no tenant data
  recordVersion: int64
}
```

Heartbeats are liveness hints only and never rescind ownership.

```text
ShardAssignment {
  namespaceId: string
  shardId: VirtualShardId
  ownerInstanceId: InstanceId          // default/provisioning intent, not serving proof
  state: "active" | "redistributing" | "draining" | "inactive"
  generation: int64
  targetInstanceId?: InstanceId
  activeBatchId?: BatchId
  updatedAt: timestamp
  recordVersion: int64
}
```

**Critical authority rule:** `ShardAssignment` is not the serving authority for an existing database. It is the deterministic default for provisioning, redistribution intent, and activation-barrier metadata. Every SQLite movement unit MUST have a `PlacementRecord` before activation. This eliminates competing override/shard epoch namespaces.

```text
PlacementRecord {
  databaseId: DatabaseId
  tenantKey?: TenantKey                 // sqlite-database units
  shardId: VirtualShardId               // tenant's shardId for sqlite-database; firstShardId (physicalShardIndex * G) for sqlite-query
  physicalShardIndex?: integer
  ownerInstanceId: InstanceId
  ownerEpoch: int64
  state: "inactive" | "provisioning" | "activating" | "active" |
         "moving-out" | "moving-in" | "quiesced" | "restoring" |
         "fenced" | "deleting" | "quarantined" | "failed"
  dataReadiness: "unknown" | "local-ready" | "copy-verified" |
                 "restore-verified" | "handoff-closed"
  targetInstanceId?: InstanceId
  activeMovementId?: MovementId
  activationBarrierBatchId?: BatchId
  writeFenceId?: FenceId
  writeFenceSequence?: int64
  schemaFreezeId?: FenceId
  storageUri: string
  schemaFingerprint?: SchemaFingerprint
  recordVersion: int64
  updatedAt: timestamp
}
```

`ownerEpoch` belongs only to this `PlacementRecord`. Authority never switches between record types. Therefore handle invalidation is simple: any change in `(databaseId, ownerEpoch)` or placement state requiring fencing invalidates prior generations.

```text
MovementRecord {
  movementId: MovementId
  idempotencyKey: string
  databaseId: DatabaseId
  shardId: VirtualShardId
  batchId?: BatchId
  kind: "rebalance" | "scale-in" | "scale-out" | "operator-move" |
        "restore-failover" | "hot-tenant-move" | "same-storage-handoff"
  sourceInstanceId: InstanceId
  targetInstanceId: InstanceId
  sourceOwnerEpoch: int64
  sourceParticipation: "participating-source" | "attested-source-death"
  state: "planned" | "initiated" | "prefetching" | "quiescing" |
         "final-copying" | "handoff-closing" | "verifying" |
         "switching" | "completed" | "aborting" | "aborted" |
         "blocked" | "failed"
  schemaFreezeId?: FenceId
  writeFenceId?: FenceId
  prefetchArtifactId?: ArtifactId
  finalArtifactId?: ArtifactId
  bytesCopied?: int64
  errorCode?: string
  evidence?: object                     // typed per transition; privacy-minimized
  createdAt: timestamp
  updatedAt: timestamp
  recordVersion: int64
}
```

A movement whose source is unreachable and not verified dead MUST enter or remain `blocked`; it MUST NOT proceed to target activation.

### 5.10 Redistribution records

```text
RedistributionPlan {
  planId: PlanId
  namespaceId: string
  state: "planned" | "executing" | "completed" | "aborted" | "failed"
  membershipSnapshot: object
  batchIds: BatchId[]
  reason: string
  createdAt: timestamp
  updatedAt: timestamp
  recordVersion: int64
}

ShardMovementBatch {
  batchId: BatchId
  planId: PlanId
  firstShardId: VirtualShardId
  shardCount: integer                   // 1 for sqlite-database; G for sqlite-query
  sourceInstanceId: InstanceId
  targetInstanceId: InstanceId
  assignmentGeneration: int64
  state: "planned" | "executing" | "completing" | "committed" |
         "aborting" | "aborted" | "failed"
  items: [{ databaseId: DatabaseId, movementId?: MovementId,
            state: string, directProvisioned: boolean }]
  createdAt: timestamp
  updatedAt: timestamp
  recordVersion: int64
}
```

(`shardCount = 1` represents one virtual shard `[firstShardId]` in `sqlite-database`, whereas `shardCount = G` represents the entire physical shard group `[firstShardId, firstShardId + G - 1]` moving atomically in `sqlite-query`.)

When a shard enters `redistributing`, new tenants hashing to it are direct-provisioned onto the target under the new assignment generation. Their `PlacementRecord` carries `activationBarrierBatchId`; they cannot activate until the batch commit clears the barrier. No bytes exist at the old owner for these new tenants. If the batch aborts, their unactivated file sets are discarded/quarantined and provisioning retries under the current assignment. This closes the redistribution/provisioning race without allowing implicit ownership of bytes that were never copied.

### 5.11 Schema records

```text
SchemaUnitRecord {
  schemaUnitId: SchemaUnitId
  engine: "sqlite" | "postgres"
  scope: "sqlite-database" | "sqlite-physical-shard" |
         "postgres-query-shared" | "postgres-schema"
  databaseId?: DatabaseId
  tenantKey?: TenantKey
  schemaName?: string
  targetSchemaVersion: int64
  appliedSchemaVersion?: int64
  minimumToleratedSchemaVersion: int64
  schemaFingerprint?: SchemaFingerprint
  state: "pending" | "claimed" | "reconciling" | "verifying" |
         "current" | "failed-retryable" | "failed-final" | "blocked"
  claimedBy?: string
  claimToken?: string
  claimExpiresAt?: timestamp
  attempts: integer
  lastError?: string
  updatedAt: timestamp
  recordVersion: int64
}
```

`schemaUnitId` forms are stable:

- `sqlite-db/<databaseId>` for SQLite DATABASE;
- `sqlite-shard/<databaseId>` for SQLite QUERY physical shards;
- `postgres-query/<clusterDatabaseRef>` for PostgreSQL QUERY shared schema;
- `postgres-schema/<schemaName>` for PostgreSQL SCHEMA.

---

## 6. Tenant lifecycle, archive/export/download, retention, and GDPR

### 6.1 Separation of concepts

The following are distinct and MUST NOT be conflated:

1. **Suspension** — primary data remains but tenant access is disabled.
2. **Operational archive** — an inactive tenant has a retention-managed archive artifact for business/operational recovery.
3. **Operational deletion/quarantine** — accidental-deletion and movement rollback protection. Quarantine is not automatically an archive.
4. **Portability export/download** — controlled disclosure of a consistent tenant- or data-subject-scoped artifact.
5. **Retention purge** — irreversible destruction of retained operational copies after policy expiry.
6. **Privacy erasure** — a validated Article 17-style workflow across primary and secondary copies, with anti-resurrection evidence.
7. **Backup/DR** — operator-controlled disaster recovery copies; not exports and not proof of erasure.

### 6.2 `TenantLifecycle` control-plane API

The exact language syntax belongs in bindings, but the language-neutral operations are:

```text
provisionTenant(request, idempotencyKey) -> LifecycleOperation
suspendTenant(tenantId, reason, idempotencyKey) -> LifecycleOperation
resumeTenant(tenantId, reason, idempotencyKey) -> LifecycleOperation
archiveTenant(tenantId, archiveOptions, idempotencyKey) -> LifecycleOperation
exportTenant(tenantRef, exportOptions, idempotencyKey) -> LifecycleOperation
restoreTenant(restoreRequest, idempotencyKey) -> LifecycleOperation
deleteTenant(tenantId, deleteOptions, idempotencyKey) -> LifecycleOperation
purgeTenant(tenantId, purgeConfirmation, idempotencyKey) -> LifecycleOperation
requestErasure(erasureRequest, idempotencyKey) -> LifecycleOperation
cancelLifecycleOperation(operationId, reason) -> LifecycleOperation
createDownloadGrant(exportId, grantOptions) -> DownloadGrant
revokeDownloadGrant(grantId, reason) -> DownloadGrant
```

All operations are authorized control-plane actions, durable before side effects, idempotent, audited, and cancellation-aware. Mutations of a tenant lifecycle are serialized per tenant; conflicting operations fail with `LIFECYCLE_OPERATION_CONFLICT` unless explicitly composable.

### 6.3 Archive semantics

1. Archive begins from `active`, `suspended`, or a supported archived-refresh state and blocks tenant writes before producing the archive consistency point.
2. The archive artifact MUST be validated, cataloged with purpose `archive`, retention class, encryption metadata, schema version/fingerprint, and lineage before the tenant becomes `archived`.
3. Archive does not inherently erase primary data. Primary retention/offlining is mode-specific and policy-driven:
   - SQLite DATABASE may retain or quarantine the primary file set after verified archive as defined in `SPEC-SQLITE.md`;
   - shared-row modes retain rows until deletion/purge because removing shared rows is a distinct destructive lifecycle operation;
   - PostgreSQL SCHEMA may retain or drop the schema only through the explicit delete/purge workflow, never as a hidden side effect.
4. Archive artifacts are immutable. Restoring does not mutate or delete the archive.
5. Legal holds can delay purge only when explicit, time-bound, and auditable. They do not make an archive a valid response to erasure unless the legal exception genuinely applies.

### 6.4 Export and download semantics

1. Export requires an authenticated/authorized requester, declared scope (`tenant` or `data-subject`), format, retention/expiry, encryption policy, and application data inventory where required.
2. Export artifacts MUST be consistent at a declared snapshot/archive point, checksummed, cataloged, and accompanied by schema/version/table manifests.
3. SQLite QUERY and PostgreSQL QUERY MUST NOT copy whole shared physical storage for one tenant because that would disclose other tenants.
4. Download uses a separate `DownloadGrant`; artifact existence is not download authorization.
5. Download grants expire, are audited, can be revoked, and are purged after expiry/revocation according to policy.
6. tenant-db provides artifact and grant machinery. Applications remain responsible for identity verification and legal proportionality.

### 6.5 Restore semantics

`RestoreKind` is exactly:

```text
same-owner-repair | restore-failover | archive-restore | export-import | restore-test
```

Rules:

1. `same-owner-repair` validates the existing `OwnerEpoch` where applicable but still locally fences/drains/closes before replacement.
2. `restore-failover` always advances ownership/lifecycle authority before activation and records accepted RPO.
3. `archive-restore` allocates a new `DatabaseId` by default even when the external tenant identity is unchanged. It validates artifact purpose/format/version, reconciles schema before activation when required, and leaves the archive immutable.
4. `export-import` always creates a new tenant incarnation (`TenantKey` and database/schema identity) unless an explicitly privileged overwrite workflow is used.
5. `restore-test` is isolated, never serviceable under the production tenant identity, and must not enroll replication or serve traffic.
6. Every restore checks erasure tombstones before activation. A cataloged artifact whose tenant incarnation has been erased MUST fail `RESTORE_AFTER_ERASURE`.
7. Schema compatibility is explicit: serve only if applied version is within the declared compatibility window, reconcile before activation, or block. Silent version skew is forbidden.

### 6.6 Article 17 versus archive retention

Archive-first is the correct accidental-deletion posture, but it is not a valid general answer to a valid erasure request. Precedence rules are:

1. A validated privacy-erasure operation overrides ordinary archive/backup retention unless a documented legal exception applies.
2. Legal exceptions MUST be explicit, time-bound, access-controlled, and auditable. Indefinite “we never delete” retention is forbidden as an erasure response.
3. Short technical quarantines/backups may remain only when beyond operational use, time-bound, access-restricted, and included in the erasure propagation matrix.
4. Immutable object-lock/backup/PITR windows MUST be deliberate deployment choices with documented maximum retention. Erasure completion evidence MUST distinguish immediate online-copy destruction from delayed immutable-copy expiry.
5. v1 active databases are not encrypted with per-tenant keys. Therefore tenant-db's default assurance is **best-effort physical erasure**, not cryptographic erasure. Artifact envelope encryption does not by itself make crypto-shredding a valid claim. Strong cryptographic erasure requires future active-data key separation and is out of v1 scope.

### 6.7 Erasure propagation and restore suppression

An erasure operation MUST inventory and propagate through every applicable copy class in §5.7. The engine specifications define physical execution. Core requirements:

1. Stop new tenant writes before destructive work using the engine lifecycle guard.
2. Perform tenant- or data-subject-scoped deletion/anonymization using the application inventory where rows are shared or scope is narrower than a tenant.
3. Purge or schedule purge of quarantines, artifacts, replica generations, object versions/delete markers/incomplete multipart uploads, download caches, and control-plane copies.
4. Record a minimized erasure tombstone with `TenantKey`/subject pseudonym, evidence hash, erasure sequence/time, and `suppressionRequiredUntil`.
5. Keep suppression tombstones at least until the oldest backup/PITR/replica that could contain the data has expired plus a configured safety margin.
6. Cataloged artifacts matching an erased tenant incarnation MUST NOT restore.
7. Shared physical backups/PITR restores that may predate erasure MUST enter privacy recovery mode: tenant traffic remains closed until tombstones are replayed/re-erased or the affected tenant restore is prohibited/filtered.
8. Logs/traces are minimized prospectively. Historical log scrubbing is deployment-specific and must be honestly represented in copy propagation.

---

## 7. Common SPI semantics

### 7.1 Invocation, cancellation, deadlines, streaming, and pagination

The notation in this section is language-neutral. Every operation conceptually accepts invocation options even when elided:

```text
CallOptions {
  cancellation: CancellationToken       // AbortSignal in TypeScript; context.Context in Go
  deadline?: duration
  operationId?: string
  traceId?: string
}
```

Required cancellation semantics:

1. Cancellation before start prevents side effects and returns `CANCELLED`.
2. Cancellation during execution is best-effort interruption; durable operation records determine recovery.
3. Cancellation of a queued worker item removes it when safe; cancellation of active engine work interrupts/rolls back according to engine capability.
4. Abandoning a caller facade does not orphan worker/backend work; ownership of completion/cleanup remains explicit.
5. Deadlines map to `DEADLINE_EXCEEDED` only when the operation, not the caller, enforced its time bound.
6. Control-plane CAS transactions are not rolled back merely because the client disappeared after commit; ambiguous retries must use idempotent terminal-result lookup.

Portable streaming:

- TypeScript uses `AsyncIterable<Uint8Array>`/scoped async row iterators; Go uses `io.Reader`/`io.Writer` or scoped row iterators. In-memory `bytes` is allowed only for small bounded manifests/metadata.
- Streams have explicit close ownership, backpressure, chunk boundaries, cancellation behavior, and checksum calculation rules.
- Artifact transport MUST stream large artifacts and MUST NOT require whole-artifact memory materialization.

Pagination:

```text
PageRequest { cursor?: string, limit: integer }       // limit 1..500, default 100
Page<T> { items: T[], nextCursor?: string }
```

Cursors are opaque, versioned, ordered by stable keys documented per list method, and never expose raw tenant IDs. Filters are serializable enums/fields, not language-specific closures.

### 7.2 Typed errors

Canonical error shape:

```text
TenantDbError {
  code: ErrorCode
  op: string
  backend?: "sqlite" | "postgres" | "registry" | "transport" | "replication"
  isolation?: IsolationMode
  retryable: boolean
  message: string                       // safe, privacy-minimized
  details?: object                      // allow-listed non-PII metadata
  ownerEpoch?: int64
  recordVersion?: int64
  cause?: serialized cause chain        // binding-specific internally
}
```

Stable error codes:

```text
TENANT_NOT_FOUND            TENANT_CONTEXT_MISSING       TENANT_UNAUTHORIZED
TENANT_PROVISIONING         TENANT_SUSPENDED             TENANT_ARCHIVED
TENANT_RESTORING            TENANT_DELETING              TENANT_DELETED
TENANT_ERASING              TENANT_ERASED                TENANT_STATE_CONFLICT
PROVISIONING_FAILED         PROVISIONING_BLOCKED         LIFECYCLE_OPERATION_CONFLICT
EXPORT_NOT_FOUND            DOWNLOAD_GRANT_EXPIRED       ARCHIVE_NOT_FOUND
RESTORE_AFTER_ERASURE       LEGAL_HOLD_ACTIVE            RETENTION_NOT_EXPIRED
PRIVACY_INVENTORY_MISSING   HANDLE_EXHAUSTED             DATABASE_BUSY
DATABASE_CLOSED             DATABASE_CORRUPT             OWNER_NOT_FOUND
OWNER_FENCED                STALE_EPOCH                  OWNER_MOVED
MIGRATION_FAILED            SCHEMA_FROZEN                RESOURCE_EXHAUSTED
BACKUP_FAILED               RESTORE_FAILED               REGISTRY_UNAVAILABLE
REGISTRY_CONFLICT           MOVEMENT_BLOCKED             TRANSFER_FAILED
ARTIFACT_NOT_FOUND          ARTIFACT_CORRUPT             ARTIFACT_FORMAT_UNSUPPORTED
ARTIFACT_ACCESS_DENIED      STORAGE_FENCE_UNAVAILABLE    REPLICATION_UNAVAILABLE
REPLICATION_BARRIER_FAILED  CANCELLED                    DEADLINE_EXCEEDED
```

`retryable` is advisory classification only. It never authorizes automatic retry of non-idempotent writes. `OWNER_MOVED`, `OWNER_FENCED`, and `STALE_EPOCH` carry the newest known owner epoch/version when available. Worker/wire serialization reconstructs typed errors by `code`; language bindings define exact class/sentinel behavior in `BINDING.md`.

### 7.3 Runtime lifecycle

Both languages expose a top-level runtime/manager with deterministic lifecycle:

1. construction performs no network/storage side effects beyond validation unless documented;
2. `start` is idempotent and starts workers/controllers/adapters;
3. the runtime is safe for concurrent use after start;
4. `close` is idempotent, stops new acquisitions, wakes queued work, applies a close deadline, cancels or drains controllers, closes engine handles outside global locks, closes worker pools/registry/transport adapters, and waits for scoped callbacks according to binding rules;
5. operations after close fail `DATABASE_CLOSED` or a binding-defined terminal close error using the stable code;
6. close failure is reported and leaves resources accounted/quarantined, never silently successful.

---

## 8. Core SPI contracts

### 8.1 `TenantDirectory`

`TenantDirectory` is the durable tenant lifecycle/privacy catalog. It is logically separate from SQLite `OwnershipStore`, even when both share a backing database.

```text
getTenantById(tenantId) -> TenantRecord | not_found
getTenantByKey(tenantKey) -> TenantRecord | not_found
createTenant(record, idempotencyKey) -> TenantRecord
compareAndSwapTenant(tenantKey, expectedRecordVersion, transition) -> TenantRecord
listTenants(filter, pageRequest) -> Page<TenantRecord>

createLifecycleOperation(record, idempotencyKey) -> LifecycleOperationRecord
getLifecycleOperation(operationId) -> LifecycleOperationRecord
compareAndSwapLifecycleOperation(operationId, expectedRecordVersion, transition) -> LifecycleOperationRecord
listLifecycleOperations(filter, pageRequest) -> Page<LifecycleOperationRecord>

putArtifactRecord(record) -> ArtifactRecord
getArtifactRecord(artifactId) -> ArtifactRecord
compareAndSwapArtifact(artifactId, expectedRecordVersion, transition) -> ArtifactRecord
listArtifacts(filter, pageRequest) -> Page<ArtifactRecord>

createDownloadGrant(record, idempotencyKey) -> DownloadGrant
getDownloadGrant(grantId) -> DownloadGrant
compareAndSwapDownloadGrant(grantId, expectedRecordVersion, transition) -> DownloadGrant
listDownloadGrants(filter, pageRequest) -> Page<DownloadGrant>

putErasureRecord(record, idempotencyKey) -> ErasureRecord
getErasureRecord(erasureId) -> ErasureRecord
compareAndSwapErasure(erasureId, expectedRecordVersion, transition) -> ErasureRecord
listErasureTombstones(filter, pageRequest) -> Page<ErasureRecord>

getRetentionPolicy(retentionClass) -> RetentionPolicy
putRetentionPolicy(policy) -> RetentionPolicy
putLegalHold(hold) -> LegalHold
getLegalHold(legalHoldId) -> LegalHold | not_found
listLegalHolds(filter, pageRequest) -> Page<LegalHold>
compareAndSwapLegalHold(legalHoldId, expectedRecordVersion, transition) -> LegalHold
getSchemaUnit(schemaUnitId) -> SchemaUnitRecord
compareAndSwapSchemaUnit(schemaUnitId, expectedRecordVersion, transition) -> SchemaUnitRecord
listSchemaUnits(filter, pageRequest) -> Page<SchemaUnitRecord>
```

Rules:

1. Mutations are conditional on expected versions except explicitly idempotent creation.
2. Transition objects are serializable discriminated unions with expected state, target state, evidence, actor, and reason. They are not language-specific closures.
3. Creation uniqueness applies to active/nonterminal tenant incarnations. At most one nonterminal incarnation may exist for a given `tenantId`; `getTenantById(tenantId)` returns the current (latest non-superseded) incarnation, while historical `purged`/`erased` incarnations are addressed via `getTenantByKey` or `listTenants`. Erased tombstones do not silently block compliant recreation but require the approval rule in §5.1.
4. PostgreSQL data-plane lifecycle enforcement may use this store as specified in `SPEC-PG.md`; it never uses SQLite placement or ownership.
5. Registry/control-plane backup retention and privacy classification are part of deployment configuration.

### 8.2 `OwnershipStore` (SQLite distribution only)

```text
getPlacementNamespace(namespaceId) -> PlacementNamespace
createPlacementNamespace(record, idempotencyKey) -> PlacementNamespace

getShardAssignment(namespaceId, shardId) -> ShardAssignment | not_found
initializeShardAssignment(record, idempotencyKey) -> ShardAssignment
compareAndSwapShardAssignment(namespaceId, shardId, expectedRecordVersion, transition) -> ShardAssignment
listShardAssignments(filter, pageRequest) -> Page<ShardAssignment>

getPhysicalShard(namespaceId, physicalShardIndex) -> PhysicalShardRecord | not_found
createPhysicalShard(record, idempotencyKey) -> PhysicalShardRecord
compareAndSwapPhysicalShard(namespaceId, physicalShardIndex, expectedRecordVersion, transition) -> PhysicalShardRecord
listPhysicalShards(filter, pageRequest) -> Page<PhysicalShardRecord>

getPlacement(databaseId) -> PlacementRecord | not_found
createPlacement(record, idempotencyKey) -> PlacementRecord
compareAndSwapPlacement(databaseId, expectedRecordVersion, transition) -> PlacementRecord
resolvePlacement(databaseId) -> PlacementRecord
listPlacements(filter, pageRequest) -> Page<PlacementRecord>

createMovement(record, idempotencyKey) -> MovementRecord
getMovement(movementId) -> MovementRecord
compareAndSwapMovement(movementId, expectedRecordVersion, transition) -> MovementRecord
listMovements(filter, pageRequest) -> Page<MovementRecord>

createRedistributionPlan(record, idempotencyKey) -> RedistributionPlan
getRedistributionPlan(planId) -> RedistributionPlan | not_found
listRedistributionPlans(filter, pageRequest) -> Page<RedistributionPlan>
compareAndSwapRedistributionPlan(planId, expectedRecordVersion, transition) -> RedistributionPlan
createShardMovementBatch(record, idempotencyKey) -> ShardMovementBatch
getShardMovementBatch(batchId) -> ShardMovementBatch | not_found
listShardMovementBatches(filter, pageRequest) -> Page<ShardMovementBatch>
compareAndSwapShardMovementBatch(batchId, expectedRecordVersion, transition) -> ShardMovementBatch

commitMovement(commitRequest) -> MovementCommitResult
commitShardBatch(batchCommitRequest) -> ShardBatchCommitResult
```

`resolvePlacement` MUST be a single consistent read/query or use store snapshot semantics sufficient to prevent mixed-version placement/barrier state. There is no merge between competing ownership authorities.

`commitMovement` input includes movement ID and expected versions plus durable evidence: target `dataReadiness`, final artifact ID/manifest digest or handoff close evidence, write-fence ID/sequence, schema-freeze ID, and target state. It MUST atomically:

1. validate movement state `switching`, source/target identity, evidence, and pre-commit freeze/verification ordering;
2. mark movement `completed`;
3. update placement to target owner, `active`, readiness evidence, and increment `OwnerEpoch` in the same atomic store transaction;
4. clear/supersede write/schema fences according to the transition;
5. apply shard-barrier updates when included;
6. return the already-committed terminal result for an ambiguous retry rather than a generic CAS conflict.

`commitShardBatch` atomically advances shard assignment generation/owner, clears direct-provision activation barriers, marks batch `committed`, and records completed item evidence. PostgreSQL and local SQLite reference stores implement this as one database transaction. A Kubernetes CRD adapter may claim conformance only if the affected movement/batch/assignment representation is atomic in one object/document; otherwise multi-object distributed movement is outside CRD conformance.

Reference implementations:

- embedded/static for single-process deployments, persistent enough for lifecycle recovery where required;
- local SQLite registry with its own pinned journal/synchronous/busy/schema-version contract in `SPEC-SQLITE.md`;
- PostgreSQL registry using transactional CAS and server-generated monotonic versions; its schema is one canonical versioned contract shared identically by both language bindings rather than per-binding improvisation;
- optional Kubernetes CRD subject to the atomicity limitation above.

### 8.3 `InstanceDirectory` and attestation

```text
registerInstance(record) -> InstanceRecord
heartbeat(instanceId, incarnationId, expectedRecordVersion) -> InstanceRecord
getInstance(instanceId) -> InstanceRecord | not_found
self() -> InstanceRecord
listEligible(filter, pageRequest) -> Page<InstanceRecord>
markDraining(instanceId, expectedRecordVersion) -> InstanceRecord
isStorageCompatible(sourceInstanceId, targetInstanceId) -> boolean
attestDecommissioned(instanceId, evidence) -> InstanceRecord
```

`AttestationEvidence` is typed and auditable:

```text
AttestationEvidence {
  kind: "operator-approved" | "orchestrator-deleted" | "storage-detached" |
        "instance-terminated" | "heartbeat-timeout-suspect"
  authorityRef: string
  proofRef?: string
  createdAt: timestamp
  expiresAt?: timestamp
  reversible: boolean
}
```

Only `operator-approved`, high-assurance orchestrator/storage evidence accepted by policy may authorize restore-based failover. `heartbeat-timeout-suspect` never proves death. Attestation is privileged and audit-logged.

### 8.4 `PlacementResolver` and routing

```text
resolveTenant(tenantId) -> ResolvedTenant
resolvePlacement(databaseId) -> ResolvedPlacement
invalidate(databaseId, invalidation) -> void
```

`ResolvedPlacement` includes owner instance, owner epoch, placement state, readiness, activation barrier, placement record version, and a local/remote decision. `invalidation` is a typed union of minimum record version, minimum owner epoch, or explicit terminal state; it never conflates versions casually.

Route caches may have short TTLs, must include owner epoch/record version, must invalidate on owner errors carrying newer state, must fail closed on inconsistency, and must not mutate placement state as a side effect of routing.

### 8.5 Router and `ForwardingAdapter`

The library provides routing primitives, not an ingress product:

```text
routeRequest(tenantContext, requestMeta) -> LocalOwner | ForwardOnce | ControlPlaneOnly | Error
validateOwner(tenantContext, presentedOwnerEpoch) -> ok | typed_error
markForwarded(requestMeta) -> requestMeta
```

Rules:

1. Routing granularity is a complete application request/unit of work.
2. Forwarding occurs at most once. A forwarded request carries explicit tamper-evident forwarding metadata; a receiver that is not current owner MUST NOT forward it again.
3. Forwarding and authorization use the same authenticated tenant identity.
4. The owner is the enforcement point. Internal request authentication is deployment/application responsibility.
5. Non-HTTP work re-resolves ownership per unit or runs with owner affinity.
6. Cross-tenant operations are control-plane/aggregator operations.

A narrow optional transport SPI exists for applications that want library-mediated forwarding:

```text
forwardOnce(ForwardingRequest) -> ForwardingResponse
```

`ForwardingRequest` contains target endpoint, authenticated tenant key/context reference, method/channel-neutral metadata, optional streaming body, timeout/deadline, and forwarding marker state. Implementations MUST stream bodies, propagate cancellation, avoid automatic retries, preserve at-most-once markers, authenticate internal traffic, and map owner failures to typed errors. The SPI is transport-neutral; HTTP/gRPC framework details remain outside core conformance.

### 8.6 `TransferTransport` and `ArtifactCatalog` behavior

```text
putArtifact(manifest, stream) -> ArtifactLocator
getArtifact(locator) -> (manifest, stream)
verifyArtifact(locator, expectedManifest) -> ArtifactVerificationResult
deleteArtifact(locator, deletionRequest) -> ArtifactDeletionReceipt
```

Transport rules:

1. Artifacts are immutable once published. Writes use temporary unique names, fsync/atomic rename locally or conditional/atomic publication where object storage supports it.
2. If conditional publication is unavailable, artifact names MUST be collision-resistant unique IDs; publication is complete only after upload finalization, independent byte verification, and catalog transition. Incomplete multipart/staging state is purged by lifecycle/privacy workflows.
3. Downloaded bytes are validated independently of transport metadata.
4. `deleteArtifact` is retention/legal-hold aware and never part of movement rollback. It covers object versions/delete markers/incomplete multipart state where the backend has them, or returns a blocked receipt describing what cannot be purged.
5. Artifact/replica storage used for disaster recovery MUST be in a failure domain independent of the source machine. Movement-transient staging may have weaker durability only because the source remains authoritative until commit.
6. Encryption keys needed for restore MUST remain available under disaster-recovery key-custody policy; destroying them intentionally is an erasure/artifact-purge operation, not an accident of failover.

### 8.7 `StorageAdapter` and `StorageFence`

```text
resolveDatabasePath(databaseId, shardId) -> SafePath
createTenantFileSet(databaseId, purpose) -> FileSet
quarantineFileSet(databaseId, reason) -> QuarantineRecord
publishStagedFile(stagedPath, finalPath, publishMode) -> PublishReceipt
fsyncDatabaseAndDirectory(path) -> void
verifyLocalLayout() -> StorageReport
scanFileSets(filter) -> Page<FileSetInventory>
```

Paths remain under the configured storage root; symlink traversal is forbidden; permissions are restrictive; `.db`, `-wal`, and `-shm` are one logical file set; atomic rename only within one filesystem; quarantine precedes destructive deletion. `QuarantineRecord` includes quarantine ID, original logical path, current path, reason, operation ID, state, created/expiry times, and restoration/purge disposition. `publishStagedFile` defines idempotent behavior when final paths exist and never overwrites verified live data.

Optional storage fencing:

```text
acquireFence(scope) -> StorageFenceLease
validateFence(lease) -> FenceValidation
releaseFence(lease) -> void
```

If configured `required` and unsupported, startup/activation fails `STORAGE_FENCE_UNAVAILABLE`. Platform fences are hardening only and never the sole correctness mechanism.

### 8.8 `ReplicationAdapter`

The core replication boundary is engine-neutral; Litestream execution details are SQLite-specific:

```text
enrollReplica(databaseId, localPath, replicaConfig) -> ReplicaEnrollment
getReplicaPosition(databaseId) -> ReplicaPosition
waitForReplicaBarrier(databaseId, writeFence) -> ReplicaBarrierReport
pauseReplica(databaseId, reason) -> ReplicaPauseReport
resumeReplica(databaseId) -> void
detachReplica(databaseId, finalBarrier?) -> ReplicaDetachReport
purgeReplica(replicaLocator, purgeScope) -> ReplicaPurgeReceipt
ownedObjects(replicaTechnologyVersion) -> OwnedObjectInventory
checkpointReplicaAware(databaseId, mode) -> CheckpointReport
```

Until an adapter implements and passes this boundary, replication is out-of-band disaster recovery only and MUST NOT be used as a correctness dependency for movement, checkpoint ownership, archive finalization, deletion, or erasure.

### 8.9 `KeyProvider`

```text
wrapDataKey(keyId, plaintextDataKey) -> wrapped bytes
unwrapDataKey(keyId, wrappedDataKey) -> plaintext data key
getKeyState(keyId) -> "active" | "rotating" | "retired" | "destroyed"
destroyKey(keyId, evidence) -> KeyDestructionReceipt
```

Key material never enters logs/audit. Artifact encryption supports confidentiality and controlled artifact access. Because active databases are not per-tenant encrypted in v1, `destroyKey` MUST NOT be represented as complete tenant erasure.

### 8.10 `AuditSink` and observability ports

Audit events are structured, append-oriented, privacy-minimized records:

```text
AuditEvent {
  eventId: string
  eventType: string
  actorRef: string
  tenantKey?: TenantKey
  operationId?: OperationId
  artifactId?: ArtifactId
  outcome: "success" | "failure" | "denied"
  reason?: string
  evidenceHash?: string
  createdAt: timestamp
  privacyClass: "public-operational" | "control-plane-confidential" | "privileged"
}
```

Required event families include lifecycle transitions, export/download grants, erasure/propagation, restore suppression, ownership/fencing, decommission attestation, failover policy decisions, artifact purge, legal hold creation/release, and privileged control-plane access. No row payloads, bind values, raw SQL, secrets, or unnecessary raw tenant IDs.

Metrics/logging interfaces remain small implementation-injected ports. Raw tenant IDs are forbidden as metric labels by default.

---

## 9. Tenant runtime API contract

Closure/scoped APIs are the default in both languages. Illustrative shapes remain as in the proposal, but bindings define exact syntax.

Required semantics:

1. Handle acquisition, transaction lifetime, rollback, and release are mechanically tied to lexical scope.
2. Raw driver objects MUST NOT escape as the primary tenant API.
3. Nested transactions are SAVEPOINTs. `ROLLBACK TO SAVEPOINT` leaves the caller inside the outer transaction.
4. SQLite write transactions use `BEGIN IMMEDIATE`.
5. Transactions are not safe for concurrent use.
6. Panic/exception inside a transaction rolls back active work and repropagates according to language rules.
7. Rows/streams pin their handle until close or exhaustion.
8. Use after release, eviction, deletion, or fencing fails closed with stable typed errors.
9. No default tenant exists; missing context is `TENANT_CONTEXT_MISSING`.
10. Cross-tenant fan-out uses explicit control-plane APIs, never ambient tenant context.
11. Arbitrary raw SQL is writer-routed by default. Reader-pool eligibility requires an explicit `readOnly` operation/transaction option; SQL text is never inspected to infer intent.
12. Lifecycle state is enforced at acquisition/transaction start according to engine rules.

### 9.1 Transaction-mode matrix

| Backend/mode | Supported use | Rule |
|---|---|---|
| SQLite `read-write` | default writes/DDL/control transactions | `BEGIN IMMEDIATE`; writer connection. |
| SQLite `read-only` | explicit read-only operations | deferred BEGIN allowed; reader eligibility only after reader-pool conformance proof. |
| SQLite `exclusive` | maintenance only | not a tenant API mode. |
| PostgreSQL `read-write` | default tenant transactions | read committed unless explicitly configured; pinned connection. |
| PostgreSQL `read-only` | explicit read-only tenant operations | pinned connection; transaction-local tenant context still mandatory. |
| PostgreSQL `repeatable-read` | export/control snapshots | control role only. |
| PostgreSQL `serializable` | unsupported in tenant API v1 | applications may use privileged control APIs only with explicit justification. |

---

## 10. Ownership runtime contract (SQLite distribution)

### 10.1 Fundamental invariants

1. One active owner per database file.
2. Ownership is long-lived and epoch-versioned; no TTL lease rescinds it.
3. Normal tenant SQL executes locally and does not consult the registry.
4. Control-plane CAS is required only for ownership/placement/movement/redistribution changes.
5. Target activation requires ownership commit, verified data readiness, and no activation barrier.
6. Source participation or verified source death is required before copy-based transfer can commit.
7. Two copies may exist temporarily only inside a movement/restore state machine; they may never both be active for writes.
8. If an operator falsely attests death or duplicate logical instance identities overlap, no epoch mechanism can prevent divergence. These are named residual risks requiring operational controls.

### 10.2 Activation algorithm

```text
activate(databaseId):
  placement = ownershipStore.resolvePlacement(databaseId)
  if placement.ownerInstanceId != self.instanceId: fail OWNER_NOT_FOUND/OWNER_MOVED
  if placement.activationBarrierBatchId is set: fail PROVISIONING_BLOCKED/MOVEMENT_BLOCKED
  if placement.writeFenceId is set or placement.state == "quiesced": fail OWNER_FENCED/MOVEMENT_BLOCKED
  if placement.state not in {"inactive", "active", "moving-out"}: fail typed state error
  if placement.dataReadiness == "unknown": fail RESTORE_FAILED/MOVEMENT_BLOCKED
  validate storageAffinity, local file layout, application id, metadata, erasure tombstones
  validate no unresolved failed/quarantined local handle
  enforce schemaFreezeId if set (placement.state == "moving-out" allows unfrozen tenant traffic only while writeFenceId is unset and schema mutations remain SCHEMA_FROZEN)
  open lazily with bounded open concurrency
  bind handle generation to (databaseId, ownerEpoch)
  mark local state ACTIVE (or unfrozen MOVING_OUT if placement.state == "moving-out")
```

A `quiesced` placement (or one with an active `writeFenceId`) MUST NOT be reopened for tenant admission; it may be opened only by protocol-owned final-copy/handoff machinery, or after a validated abort/unfreeze returns `placement.state` to `"active"` and clears `writeFenceId`. Reactivation of the same logical owner after process restart validates the existing epoch without incrementing it. Transfer/fencing increments it. Validation at ownership boundaries is mandatory: initial activation/open, reconciliation, checkpoint maintenance, backup/copy creation, restore, deletion, every movement transition, target activation, and explicit fence/drain. Ordinary writes use local generation/epoch validation only.

### 10.3 Drain and freeze contract

```text
beginDrain(databaseId, reason, deadline) -> DrainToken
freezeWrites(databaseId, movementId?) -> WriteFence
releaseWriteFence(writeFenceId, reason) -> WriteFence
awaitDrain(drainToken) -> DrainReport
cancelExpiredLeases(drainToken) -> DrainReport
checkpointAfterDrain(databaseId, mode) -> CheckpointReport
closeAndVerify(databaseId) -> CloseReport
```

`WriteFence` is durable control-plane/local-journal evidence, not merely memory:

```text
WriteFence {
  fenceId: FenceId
  databaseId: DatabaseId
  ownerEpoch: int64
  movementId?: MovementId
  fenceSequence: int64
  scope: "application-writes-and-tenantdb-content"
  state: "active" | "released" | "superseded"
  createdAt: timestamp
  releasedAt?: timestamp
}
```

`DrainToken` contains database ID, generation, deadline, reason, and initial lease snapshot. `DrainReport` contains initial/remaining/cancelled lease counts by type, leaked work references, duration, cancellation outcome, and whether zero leases was reached. `CloseReport` contains object counts finalized/closed, close outcome, driver error classification, sidecar state, verification status, and whether resource release was verified. Only verified release satisfies deletion or same-storage handoff; failed/quarantined close is a terminal failure state, not success.

State-by-state admission matrix:

| Placement/handle state | New reads | New writes | Existing leases | Backup/reconcile/checkpoint | Required behavior |
|---|---|---|---|---|---|
| `active` | allow | allow | continue | allow by lease/ownership rules | normal |
| `activating`/`provisioning` | wait/fail typed | wait/fail typed | n/a | provisioning lane only | no tenant service |
| `moving-out` before quiesce | allow | allow while unfrozen | drain on transition | schema frozen; backups controlled | prepare copy |
| `draining`/`quiescing` | fail or finish already-open snapshot per operation | fail retryably | drain/cancel | only protocol-owned checkpoint/backup | bounded quiesce |
| `quiesced` | fail | fail | none expected | protocol-owned only | durable freeze |
| `moving-in`/`restoring` | fail | fail | none | restore validation only | no service |
| `fenced`/`deleting` | fail typed | fail typed | cancel/drain | lifecycle-owned close only | no resurrection |
| `quarantined`/`failed` | fail | fail | none | operator recovery only | evidence preserved |

A frozen source may unfreeze with the same owner epoch only through an abort transition that validates the movement was not committed. `releaseWriteFence` is that explicit compensating operation.

### 10.4 Fencing contract

- `OwnerEpoch` is the fencing token for one `PlacementRecord`.
- Ownership transfer/explicit fence increments it atomically in the registry.
- A stale handle is generation-invalid once local freeze/fence begins even before learning newer registry state.
- A rejoining owner reconciles registry state before opening files. Newer registry epochs imply quarantine/reconciliation, never blind reactivation.
- Platform fences (RWOP, exclusive file locks, orchestrator mount guarantees) are optional hardening only.

---

## 11. Movement, transfer, restore, and redistribution

### 11.1 Movement units

- SQLite DATABASE: one tenant database file.
- SQLite QUERY: one physical shard/shard-group file (`sq-{physicalShardIndex}` spanning `G` virtual shards `[firstShardId, firstShardId + G - 1]`).
- A virtual-shard redistribution is a persisted batch of movement units plus a shard-assignment/barrier commit (`ShardMovementBatch` with `shardCount = 1` per virtual shard in `sqlite-database` or `shardCount = G` per atomic shard group in `sqlite-query`).
- Hot-tenant single-file movement applies only to DATABASE mode. Extracting a hot tenant from SQLite QUERY into DATABASE is a separate lifecycle migration and is outside v1 movement conformance unless explicitly implemented.

### 11.2 Correctness baseline: post-freeze complete final copy

The v1 authoritative transfer lineage is deliberately simple:

1. A hot initial backup may prefetch bytes but is non-authoritative.
2. Before final copy, application and tenant-db content writes are durably frozen, leases drained/cancelled, replication-controlled external writes paused/detached or proven absent, and schema/DDL frozen.
3. A second complete backup artifact is created after that barrier. Because no application, replication-bookkeeping, or tenant-db metadata write can commit after the fence/barrier, no portable WAL cursor or “delta if required” proof is needed.
4. Only this `complete-post-freeze` artifact may activate the target. Prefetch artifacts never activate a target.
5. Replication-tail optimization is forbidden until verifiable transaction positions/barriers are specified and conformance-tested.

### 11.3 Copy-path protocol and transitions

Normative state flow:

```text
planned -> initiated -> prefetching -> quiescing -> final-copying
        -> verifying -> switching -> completed

any nonterminal state -> blocked | failed | aborting -> aborted
```

Transition requirements:

| Transition | Actor/precondition | Durable evidence/side effect |
|---|---|---|
| `planned -> initiated` | controller validates source/target, idempotency, participation/attestation | movement and placement CAS; no target service |
| `initiated -> prefetching` | no incompatible lifecycle operation; schema freeze acquired or in-progress reconciliation completed | `schemaFreezeId`; new schema work fails `SCHEMA_FROZEN` |
| `prefetching -> quiescing` | optional hot prefetch staged/restored or explicitly skipped | prefetch artifact evidence marked non-authoritative |
| `quiescing -> final-copying` | durable write fence; drain/cancel; replication barrier/no external writers; checkpoint as required | `writeFenceId`, `writeFenceSequence`, drain/close/barrier reports |
| `final-copying -> verifying` | complete post-freeze backup created/staged/published/restored to target staging | final artifact ID, manifest digest, coverage `complete-post-freeze` |
| `verifying -> switching` | checksum/envelope/metadata/application ID/schema fingerprint/integrity/erasure checks pass | validation report and target readiness evidence |
| `switching -> completed` | `commitMovement` succeeds atomically | owner epoch increment, target active, fences superseded |
| nonterminal -> `aborting` | before commit only | stop target activation, release schema/write fences if source authoritative, cleanup/quarantine target staging, retain artifacts by policy |
| `aborting -> aborted` | cleanup/compensation persisted | source may resume under same epoch only if commit did not occur |
| any -> `blocked` | required precondition cannot be verified, including unreachable source | no target activation; operator/recovery action required |
| any -> `failed` | nonretryable evidence/validation/store failure | recovery matrix governs retry/abort |

Implementations may skip prefetch for small databases but must persist an equivalent transition/evidence marker. They must not collapse away the post-freeze final artifact.

### 11.4 Same-machine handoff

Same-storage handoff is allowed only when source and target verifiably address the exact same storage attachment/path on one machine:

```text
planned -> initiated -> quiescing -> handoff-closing -> verifying
        -> switching -> completed
```

It still requires schema freeze, write freeze, drain, checkpoint as appropriate, verified resource release, CAS commit, and target activation. If storage compatibility is uncertain, copy/restore is mandatory. Verified application close proves only tenant-db-owned connections are closed; first-class external replication actors must also be detached/paused, and unsupported foreign operator access is outside the lifecycle guarantee.

### 11.5 Abort and crash recovery

Every nonterminal movement is resumable or abortable from durable state. Recovery MUST NOT guess from file existence alone. Minimum rules:

1. Published prefetch without validation: restart validation or discard as non-authoritative.
2. Write fence acquired but no final artifact: either resume final-copy under the same fence or abort/release after proving no commit.
3. Final artifact applied but commit missing: validate whether `commitMovement` actually succeeded; use idempotent terminal lookup before retry.
4. Commit succeeded but activation crashed: target may activate after revalidation; source must never unfreeze.
5. Source quarantine failed after target activation: movement remains completed; quarantine becomes a recovery cleanup item and does not create a second ownership decision.
6. Target staging exists after abort/failure: remove/quarantine through storage policy; never publish it as live data.

### 11.6 Redistribution controller

The portable redistribution controller observes membership, computes minimal-movement shard changes, persists plans/batches before execution, executes movements with concurrency/byte-rate/cooldown limits, resumes/abort partial states, and exposes progress. Correctness depends on idempotent CAS, not a single elected controller. Optional control-work leases only reduce duplicate work.

Reference policy requirements:

1. tenant→virtual shard never changes; in `sqlite-query` mode all `G` virtual shards in a physical shard group `[firstShardId, firstShardId + G - 1]` are planned, owned, and moved together atomically;
2. preserve valid assignments unless skew/drain/operator policy requires movement;
3. scale-out moves only enough shards (or `G`-shard groups in `sqlite-query`); planned scale-in drains all shard/database units before completion;
4. unreachable unproven-dead sources block;
5. deterministic tie-breaks, persisted plans, rate limits;
6. batch commit is conditional on item completion and direct-provision barrier state;
7. `automatic-with-rpo-ack` failover is explicit, audited, and never the safe default.

The reference minimal-movement policy above is the only conformance-tested placement policy in v1; a pluggable `PlacementPolicy` SPI is out of v1 scope.

### 11.7 Registry rebuild

Registry loss/rebuild requires a scanner protocol:

1. scan live instances, storage roots, artifact catalogs, and replication catalogs;
2. construct candidate placements/file inventory with evidence;
3. quarantine ambiguous or conflicting file sets;
4. require operator resolution where ownership/data readiness is ambiguous;
5. rebuild records with new placement generations and advance every affected `OwnerEpoch` above all observed evidence;
6. audit the rebuild;
7. run conformance recovery before service resumes.

---

## 12. schema-reconciler integration

schema-reconciler remains the authority for declarative schema convergence. tenant-db owns tenant/schema lifecycle, version metadata, activation, ownership, scheduling, fan-out, artifact validation, and operational policy. tenant-db MUST NOT duplicate schema-reconciler.

schema-reconciler is a required integration dependency, not an optional adapter. The verified `schema-reconciler` `v0.11.0` baseline (`@epicquest-studios/schema-reconciler-{core,sqlite,postgresql}` in TypeScript and `github.com/EpicQuest-Studios/schema-reconciler/go` in Go) already provides `ObjectFilter`, PostgreSQL `relrowsecurity` + `relforcerowsecurity`, and engine-evaluated `desiredFingerprint`. The dependency form (direct/peer/vendored) and the supported schema-reconciler version range are pinned per language in `BINDING.md`; exact common-denominator SQLite version features are confirmed at the Phase 1 entry gate in `PLAN.md`. Capability differences such as driver-level SQLite features are conformance-gated before dependent features are advertised.

### 12.1 `ReconcilerAdapter` SPI

```text
fingerprintDesiredSchema(desiredSchemaRef, scratchTargetRef, options) -> SchemaFingerprint
reconcileTarget(targetRef, desiredSchemaRef, options) -> ReconcileReport
verifyTarget(targetRef, desiredSchemaRef) -> SchemaVerificationReport
readSchemaState(targetRef) -> EngineSchemaState
```

`schema-reconciler` uses the database engine itself as the parser: `fingerprintDesiredSchema` evaluates `desiredSchemaRef` in a scratch namespace on a matching engine dialect (`:memory:` SQLite or scratch PostgreSQL via `scratchTargetRef`) after applying `ObjectFilter` (yielding `plan.desiredFingerprint` / `plan.DesiredFingerprint`), rather than parsing SQL offline.

`ReconcileReport` includes schema unit, target/applied versions, canonical fingerprint, applied object summary, verification result, scratch-object cleanup evidence, duration, attempts, and typed error. `options` includes cancellation, deadline, owner epoch/lifecycle validation token, single-connection/affinity requirements, ignored-object inventory, and lock/timeout policy.

`ReconciliationExecutor` is a narrow backend port implemented by SQLite/PostgreSQL packages and injected into the reconciler scheduler. It guarantees correct connection affinity, transaction boundary, scratch-object lifetime, rollback-on-close behavior, and error mapping. Neither the scheduler nor `reconciler` module imports concrete engine packages.

### 12.2 Version and fan-out state machine

1. `targetSchemaVersion` is monotonic for a deployment lineage and owned by tenant-db/application release metadata.
2. `appliedSchemaVersion` is written only after reconcile plus verify succeeds.
3. `minimumToleratedSchemaVersion` defines rolling-deploy compatibility. A target may activate only when the application compatibility window permits it.
4. Version-skipping is mandatory: a unit already at target with matching fingerprint does not rerun catalog reads/scratch replay merely because an instance booted.
5. Reconciliation work is durable/claimable, bounded in concurrency, cancellable, lease-renewed where long-running, and recoverable after worker crash.
6. Offline SQLite owners are reconciled when next activated or by bounded background fan-out; offline units never block fleet rollout forever.
7. Destructive/locking PostgreSQL migrations require explicit operational policy and expand/contract rollout where required by `SPEC-PG.md`.

### 12.3 Canonical fingerprint and ignored objects

1. schema-reconciler is the authoritative producer of canonical schema fingerprints. tenant-db validates their form and compares them but does not invent a second fingerprint algorithm.
2. Cross-language fingerprints MUST match for the same schema-reconciler specification version and desired-schema input.
3. `_tenant_db_*` objects are tenant-db-owned internal metadata. They are outside application desired-schema drift (excluded via `schema-reconciler` `Builder.filter` / `Builder.Filter(ObjectFilter)` from both diffing and fingerprint calculation) while their presence/version is independently verified at activation.
4. `_litestream_*` and other replication-owned objects are adapter-owned. `schema-reconciler` `v0.11.0` provides `Builder.filter` (TypeScript) / `Builder.Filter(ObjectFilter)` (Go), which MUST be wired with `ReplicationAdapter.ownedObjects()` so replication-owned objects are excluded from both diffing and fingerprint computation. Hardcoding only `_litestream_lock` is insufficient because vendor object sets evolve.
5. Internal/replication object treatment in artifacts is purpose-specific and defined in engine specs.

### 12.4 Movement-time schema freeze

Movement initiation MUST acquire a durable schema/DDL freeze before the first snapshot and hold it through commit/abort. Scope includes application DDL, schema-reconciler runs, tenant-db metadata format migrations, and replication enrollment/unenrollment operations that create/drop replication-owned tables. New attempts fail `SCHEMA_FROZEN`; in-progress reconciliation either completes before snapshot or blocks movement initiation. Commit supersedes the freeze on the target; validated abort releases it on the source.

---

## 13. Deployment profiles

### 13.1 `standalone-single-process`

One process, one storage root, embedded/static ownership/lifecycle store, no redistribution, local backup/restore. Appropriate default for small deployments and v1 embedded mode.

### 13.2 `local-multi-process`

Multiple processes on one machine with stable distinct `InstanceId`s, shared local control-plane registry or PostgreSQL, disjoint storage roots recommended, same-attachment handoff only when proven, and automatic redistribution possible for planned process addition/drain because sources participate.

### 13.3 `multi-vm-portable`

Multiple machines/VMs, PostgreSQL registry reference, independent-failure-domain object storage, application-specific whole-request forwarding, no Kubernetes dependency, machine-local storage authoritative until transfer/restore commits.

### 13.4 `docker-compose`

Stable named services/volumes rather than anonymous scaled replicas. Compose files are examples/adapters, not correctness machinery.

### 13.5 `kubernetes`

Kubernetes is optional. The core compiles and runs with no Kubernetes client libraries, API access, CRDs, service accounts, or etcd access. The adapter contract MUST define:

1. stable `InstanceId` mapping from StatefulSet identity; pod replacement reuses the ID only with the same storage root/attachment;
2. storage affinity evidence from node/PVC/PV topology and explicit documentation of what is operator responsibility versus adapter proof;
3. termination lifecycle: SIGTERM starts instance drain within termination grace, readiness withdraws, new movements stop, leases drain/write-freeze budgets execute, replication barriers run where configured, and process exits before forced termination;
4. RWOP verification where configured; unsupported RWOP fails only if fence mode `required`, and is otherwise documented hardening absence;
5. no direct embedded-etcd access, no assumption of HA Kubernetes control plane, no transparent detach/reattach or network filesystem failover;
6. PostgreSQL registry preferred; CRD adapter optional subject to atomicity constraints in §8.2;
7. local-path node-pinned availability honestly documented: same-node reopen, copy/restore failover, or an explicitly approved alternate storage backend are the only choices.

### 13.6 Other orchestrators

Nomad, Swarm, systemd fleets, and custom VM platforms integrate through the same optional-adapter contract defined for Kubernetes in §13.5 plus the portable stores. They are peers to Kubernetes, not exceptions.

---

## 14. Security, observability, and audit requirements

1. Tenant identity comes only from authenticated context, never URL/body alone.
2. Authorization occurs before trusted tenant context is established.
3. Tenant paths/object keys use generated safe encodings; no traversal/symlinks.
4. Parameterized execution is mandatory; identifiers are centrally validated/quoted.
5. Registry write access is privileged control-plane access separate from tenant data-plane credentials.
6. Forwarded internal requests require authentication/attestation.
7. Backup/archive/export/transfer artifacts are encrypted or access-controlled according to explicit deployment policy; tenant-facing exports at rest SHOULD use `tdba1` encryption.
8. Deletion is tombstone/quarantine/retention based; permanent purge is separate and irreversible.
9. RLS/SCHEMA/DATABASE isolation claims MUST match actual enforcement boundaries.
10. Audit retention, access control, integrity/tamper evidence, legal-hold override, and erasure-exemption rationale are deployment-required configuration.
11. Metrics expose aggregate series for handles, leases, transactions, WAL/checkpoint, provisioning/reconciliation, ownership/fencing, routing/forwarding, movement, backup/replication, lifecycle/archive/export/erasure, artifact purge, and PostgreSQL pool/reset/budget state. Raw tenant IDs and payloads are prohibited by default.

---

## 15. Conformance requirements

Shared vectors live in `spec/conformance` as versioned JSON/JSONL. Stable IDs use forms such as `TDB-SQLITE-OPEN-001`, `TDB-PG-RLS-001`, `TDB-OWNERSHIP-FENCE-001`, `TDB-MOVEMENT-COMMIT-001`, `TDB-LIFECYCLE-ARCHIVE-001`, and `TDB-PRIVACY-ERASE-001`. Concurrency uses deterministic barriers/failure injection, never sleeps. Both languages execute the same vectors and report stable outcomes/error codes.

Mandatory cross-cutting cases include:

1. canonical serialization, int64/timestamp/fingerprint/hash vectors;
2. cancellation before/during engine operations, artifact streaming, reconciliation, and control-plane operations;
3. typed-error wire serialization and idempotent ambiguous-commit retry;
4. package-boundary proof that core has no Kubernetes/cloud/orchestrator dependency;
5. effective placement uses only `PlacementRecord` authority; inconsistent/missing records fail closed;
6. redistribution direct-provision activation barriers and batch abort/commit behavior;
7. post-freeze final artifact proof; prefetch artifact can never activate;
8. schema freeze racing every movement transition and release only through commit/abort;
9. restore-kind epoch/DatabaseId/schema/erasure behavior;
10. tenant state admission matrix for every lifecycle state;
11. archive/export/download grant expiry/audit/purge behavior;
12. erasure propagation, tombstone minimization, and restore-after-erasure refusal;
13. PII redaction in logs/metrics/audit/object keys;
14. artifact envelope compression/encryption/digest/format rejection round-trips;
15. registry loss/rebuild with epoch advancement and ambiguity quarantine.

Engine-specific mandatory cases are enumerated in `SPEC-SQLITE.md` and `SPEC-PG.md` and are incorporated here by reference.

---

## 16. Acceptance invariants

A release may not claim portable distributed support unless all are true:

1. Core builds/tests pass without Kubernetes dependencies or API access.
2. Single-process embedded mode works entirely with local storage and no external coordination.
3. Multi-process one-machine redistribution is demonstrated without Kubernetes.
4. Multi-machine PostgreSQL-registry redistribution is demonstrated with post-freeze complete-copy transfer.
5. PostgreSQL data access works from multiple application instances without SQLite ownership machinery.
6. Every movement/restore target activation requires data readiness, activation-barrier clearance, schema compatibility, erasure suppression validation, and ownership/lifecycle commit.
7. Partitioned/unreachable-source tests prove blocked behavior rather than accidental dual activation.
8. Tenant archive/export/download/restore/retention/purge behavior passes shared conformance vectors in both languages.
9. GDPR primitives pass inventory, propagation, tombstone, audit-redaction, and restore-suppression conformance vectors; documentation honestly states best-effort physical-erasure posture and controller responsibilities.
10. Benchmarks distinguish measured results from targets and include unrelated-tenant interference.
11. TypeScript and Go pass the same conformance vectors for every advertised capability.
12. Documentation states availability compromises without implying transparent storage failover.
