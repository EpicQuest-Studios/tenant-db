# tenant-db Specification

Status: **Draft 0.2.0**

Date: 2026-12-06

Audience: implementers of the TypeScript and Go bindings, reviewers, deployment integrators, and operators.

This document is the single authoritative, language-neutral specification for `tenant-db`. It consolidates the core contract, the SQLite and PostgreSQL engine contracts, ownership/movement/redistribution, multi-machine distribution, privacy/GDPR behavior, security requirements, deployment profiles, conformance rules, and the architectural rationale that previously lived in separate proposal, plan, engine-specification, and review-disposition documents.

The companion normative documents are exactly one language binding per implementation (`typescript/BINDING.md` and `go/BINDING.md`) plus the executable conformance suites under `spec/conformance/`. Operational guidance in `docs/` is informative unless it restates a requirement contained here. Historical phase documents have been removed after consolidation; phase names remain only as conformance/evidence axes, not as permission to defer a documented invariant.

The key words **MUST**, **MUST NOT**, **SHOULD**, **SHOULD NOT**, and **MAY** are interpreted as in RFC 2119. Values shown as exact strings, integers, states, field names, or ordering rules are normative unless explicitly marked configurable. “Pod” means only the Kubernetes form of the more general **application instance**.

## 0. Specification structure and precedence

1. Sections 1–16 define the cross-backend core contract: architecture, identity, isolation, module boundaries, control-plane records, lifecycle/privacy, SPI semantics, runtime APIs, ownership, movement, redistribution, schema-reconciler integration, deployment, security, conformance, and acceptance invariants.
2. Section 17 defines the SQLite engine contract. It refines the core contract for storage layout, metadata, handles, concurrency, checkpoint/backup, Litestream, movement execution, and SQLite privacy operations.
3. Section 18 defines the PostgreSQL engine contract. It refines the core contract for tenant-key mapping, RLS/SCHEMA isolation, roles, pooling, fleet reconciliation, export/restore, and PostgreSQL privacy operations.
4. Section 19 preserves the architectural evidence, build-versus-reuse rationale, implementation risk controls, and explicit deferrals that shaped the normative contract. It explains why decisions were made; it does not weaken them.
5. Language bindings map this specification into idiomatic TypeScript and Go APIs. They may tighten representation and scoping rules but must never relax isolation, ownership, privacy, durability, cancellation, or conformance requirements.
6. A contradiction anywhere in this document is a specification defect. Until corrected, implementers must choose the stricter interpretation that preserves tenant isolation, write fencing, erasure suppression, artifact integrity, and fail-closed behavior.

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

PostgreSQL tenant isolation uses `TenantKey`, not external `TenantId`, as the database row key. Canonical PostgreSQL QUERY tables carry `tenant_id uuid NOT NULL` containing `TenantKey`. The transaction-local GUC carries the canonical UUID text. This resolves the external-ID/key-type mismatch without restricting valid external tenant IDs to UUID shape. Engine details are normative in §18.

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

PostgreSQL QUERY defaults to database-enforced RLS. The required role, policy, transaction, reset, and reconciliation contracts are defined in §18. Every tenant-scoped operation, including a single-statement read, executes inside a transaction on a pinned connection with transaction-local tenant context.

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
   - SQLite DATABASE may retain or quarantine the primary file set after verified archive as defined in §17.9;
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

An erasure operation MUST inventory and propagate through every applicable copy class in §5.7. Sections 17 and 18 define physical execution. Core requirements:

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
4. PostgreSQL data-plane lifecycle enforcement may use this store as specified in §18; it never uses SQLite placement or ownership.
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
- local SQLite registry with its own pinned journal/synchronous/busy/schema-version contract in §17.12;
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

Closure/scoped APIs are the default in both languages. This section defines language-neutral behavioral requirements rather than concrete syntax; `typescript/BINDING.md` §§6-7 and `go/BINDING.md` §§6-7 define the exact TypeScript and Go runtime API shapes.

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

schema-reconciler is a required integration dependency, not an optional adapter. The verified `schema-reconciler` `v0.11.0` baseline (`@epicquest-studios/schema-reconciler-{core,sqlite,postgresql}` in TypeScript and `github.com/EpicQuest-Studios/schema-reconciler/go` in Go) already provides `ObjectFilter`, PostgreSQL `relrowsecurity` + `relforcerowsecurity`, and engine-evaluated `desiredFingerprint`. The dependency form (direct/peer/vendored) and the supported schema-reconciler version range are pinned per language in `BINDING.md`; exact common-denominator SQLite version features and driver-level capability differences are conformance-gated before dependent features are advertised.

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
7. Destructive/locking PostgreSQL migrations require explicit operational policy and expand/contract rollout where required by §18.8.

### 12.3 Canonical fingerprint and ignored objects

1. schema-reconciler is the authoritative producer of canonical schema fingerprints. tenant-db validates their form and compares them but does not invent a second fingerprint algorithm.
2. Cross-language fingerprints MUST match for the same schema-reconciler specification version and desired-schema input.
3. `_tenant_db_*` objects are tenant-db-owned internal metadata. They are outside application desired-schema drift (excluded via `schema-reconciler` `Builder.filter` / `Builder.Filter(ObjectFilter)` from both diffing and fingerprint calculation) while their presence/version is independently verified at activation.
4. `_litestream_*` and other replication-owned objects are adapter-owned. `schema-reconciler` `v0.11.0` provides `Builder.filter` (TypeScript) / `Builder.Filter(ObjectFilter)` (Go), which MUST be wired with `ReplicationAdapter.ownedObjects()` so replication-owned objects are excluded from both diffing and fingerprint computation. Hardcoding only `_litestream_lock` is insufficient because vendor object sets evolve.
5. Internal/replication object treatment in artifacts is purpose-specific and defined in §§17.9 and 18.9.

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

Engine-specific mandatory cases are enumerated in §17.13 and §18.11.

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

---

## 17. SQLite engine specification

This chapter is the authoritative SQLite-specific contract. It refines §§1–16 and never weakens a core invariant. Undefined behavior is not permission to improvise: implementers must raise a specification issue rather than diverge.

### 17.1 Scope and decisions

This chapter covers SQLite `DATABASE` and SQLite `QUERY` modes, including storage layout, metadata, execution topology, handles, checkpoint/backup, replication boundary, schema reconciliation, movement, archive/export/restore, deletion/purge, and privacy erasure.

Normative decisions:

1. Active SQLite WAL databases live only on local machine storage. Network filesystems and multi-owner co-mounting are forbidden.
2. One `PlacementRecord` is the only serving ownership authority for an activated SQLite movement unit.
3. The v1 transfer correctness proof is a complete backup created after write/schema/replication barriers. Hot prefetch copies are optimizations only.
4. Litestream is optional external infrastructure. It is not a correctness dependency unless the `ReplicationAdapter` contract in §8.8 and this document are fully implemented.
5. SQLite QUERY physical files are shared by multiple tenants. Whole-file export/archive/delete is valid only for `sqlite-database`, never as a single-tenant operation in `sqlite-query`.

---

### 17.2 Storage root layout and path safety

#### 17.2.1 Canonical layout

`storageRoot` is deployment-specific. Everything below `sqlite/` is canonical across languages (`{shardId-decimal}` is `decimal(PlacementRecord.shardId)` — the tenant's `shardId` for `sqlite-database` and `firstShardId = physicalShardIndex * G` for `sqlite-query`, guaranteeing all tenants mapped to `sq-{physicalShardIndex}` resolve to the exact same path):

```text
{storageRoot}/sqlite/shards/{shardId-decimal}/{databaseId}.db
{storageRoot}/sqlite/shards/{shardId-decimal}/{databaseId}.db-wal
{storageRoot}/sqlite/shards/{shardId-decimal}/{databaseId}.db-shm

{storageRoot}/sqlite/staging/{purpose}/{operationId}/{databaseId}.db
{storageRoot}/sqlite/quarantine/{databaseId}/{quarantineId}/{databaseId}.db
{storageRoot}/sqlite/quarantine/{databaseId}/{quarantineId}/{databaseId}.db-wal
{storageRoot}/sqlite/quarantine/{databaseId}/{quarantineId}/{databaseId}.db-shm
{storageRoot}/sqlite/tmp/
```

`purpose` is one of `movement`, `restore`, `archive`, `export`, `erasure`, `backup`, or `restore-test`. `quarantineId` is random and contains no tenant identity. Quarantine paths are recorded in `QuarantineRecord`; implementations need not infer meaning from the path.

Rules:

1. `databaseId` is already safe and validated; raw `TenantId` is never a path segment.
2. Implementations resolve canonical paths, reject symlink traversal and escapes, use restrictive permissions, and fsync file and containing directories at publication boundaries.
3. `.db`, `.db-wal`, and `.db-shm` are one logical file set for filesystem lifecycle operations.
4. `.db` plus uncheckpointed `.db-wal` are durable recovery payload. `.db-shm` is coordination state, not durable application content.
5. Correctness must never depend on copying `-shm`. It may be retained in filesystem quarantine for operational simplicity or discarded only after verified close/quiescence.
6. Raw copies of live `.db`/`-wal` files are forbidden. Consistent live copies use the SQLite Online Backup API; compact copies may use `VACUUM INTO`; cold filesystem copies are valid only after verified quiescence/closure.

#### 17.2.2 SQLite QUERY physical placement

The canonical virtual-shard-to-physical-shard derivation — `physicalShardIndex = floor(shardId / G)` and `databaseId = "sq-" + decimal(physicalShardIndex)` — is defined in §5.8 and is not restated here.

The physical file is created lazily by control-plane provisioning. It has a `PhysicalShardRecord` and a mandatory `PlacementRecord` (with `shardId = firstShardId = physicalShardIndex * G`) before activation. All `G` virtual shards `[firstShardId, firstShardId + G - 1]` share that single physical file and MUST always be assigned, owned, and moved together as one atomic shard group (§§5.8, 5.10). Tenants in SQLite QUERY do not receive independent `databaseId` values; `TenantRecord.databaseId` is forbidden for that mode and `physicalShardIndex` is required.

---

### 17.3 tenant-db metadata schema version 1

Every tenant-db SQLite file has `application_id = 0x544E4442` (`TNDB`) and `user_version = 1`. `user_version` changes only through a tenant-db metadata migration, never through application schema reconciliation.

Before application schema activation, the owner-scoped initialization path creates exactly these internal objects:

```sql
CREATE TABLE IF NOT EXISTS _tenant_db_identity (
  singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
  namespace_id TEXT NOT NULL DEFAULT 'default',
  shard_id INTEGER NOT NULL,
  database_id TEXT NOT NULL,
  tenant_key TEXT,
  isolation TEXT NOT NULL CHECK (isolation IN ('sqlite-query','sqlite-database')),
  physical_shard_index INTEGER,
  lifecycle_generation INTEGER NOT NULL,
  metadata_version INTEGER NOT NULL CHECK (metadata_version = 1),
  created_at_unix_ms INTEGER NOT NULL,
  CHECK (
    (isolation = 'sqlite-database' AND tenant_key IS NOT NULL AND physical_shard_index IS NULL) OR
    (isolation = 'sqlite-query' AND tenant_key IS NULL AND physical_shard_index IS NOT NULL)
  )
);

CREATE TABLE IF NOT EXISTS _tenant_db_schema_state (
  singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
  schema_unit_id TEXT NOT NULL,
  target_schema_version INTEGER NOT NULL,
  applied_schema_version INTEGER,
  minimum_tolerated_schema_version INTEGER NOT NULL,
  schema_fingerprint TEXT,
  state TEXT NOT NULL CHECK (state IN (
    'pending','claimed','reconciling','verifying','current',
    'failed-retryable','failed-final','blocked'
  )),
  updated_at_unix_ms INTEGER NOT NULL
);
```

Rules:

1. `_tenant_db_identity.singleton` and `_tenant_db_schema_state.singleton` each contain exactly one row before activation.
2. `tenant_key` is null for a shared physical shard and non-null for a database-per-tenant file. `shard_id` is the tenant's `VirtualShardId` for `sqlite-database` and `firstShardId = physicalShardIndex * G` for `sqlite-query`, making every file self-describing for registry rebuild (§11.7).
3. All timestamps in SQLite metadata tables are signed int64 Unix epoch milliseconds UTC (while canonical control-plane JSON uses UTC ISO-8601 `YYYY-MM-DDTHH:MM:SS.sssZ` per §2.2). Booleans in tenant-db metadata are INTEGER 0/1. UUID-like values are lowercase canonical UUID text.
4. `_tenant_db_*` is reserved. Applications and desired schemas MUST NOT create objects in that namespace. schema-reconciler treats tenant-db objects as externally owned but activation verifies their presence/version.
5. Metadata format migration is an owner-scoped schema operation protected by the same movement-time schema freeze.
6. Artifact validation checks application ID, `user_version`, singleton rows, database identity/isolation consistency, and schema fingerprint/version.

---

### 17.4 Execution topology

#### 17.4.1 Logical connection topology

The initial correctness profile is one logical writer connection per open database. Write transactions, DDL, reconciliation, checkpoint control, backup control, restore control, and tenant-db metadata writes serialize through the owner-scoped writer path.

A bounded reader pool of 0–2 readers per active database is optional only after benchmarks and conformance prove correctness. Arbitrary SQL is writer-routed by default. A reader is eligible only for operations explicitly marked `readOnly`; SQL text is never inspected to infer intent.

#### 17.4.2 TypeScript topology

1. Default SQLite driver is built-in `node:sqlite` behind a narrow adapter. Minimum runtime is Node `>=24.15.0`; preferred production line is Node 26 LTS; CI tests both. `sqlite.backup` is available in these lines and abstracts `sqlite3_backup_init/step/finish`; feature detection remains mandatory because class names changed (`Database`/`DatabaseSync` alias).
2. Production serving uses `worker` mode: bounded worker pool, default `min(4, availableParallelism)`, deterministic database-to-worker affinity while open. Open/use/checkpoint/backup/reconcile/close for one database execute on its owning worker.
3. Public worker APIs are promise/async-iteration APIs. Raw synchronous driver objects never cross threads. Explicit tenant context is serialized in worker messages; AsyncLocalStorage never propagates implicitly into workers.
4. `direct` mode is for tests, CLIs, low-concurrency embedding, and explicit opt-in. Arbitrary SQL in multi-tenant serving defaults to worker mode because execution time is unknowable.
5. Transaction-start lock acquisition uses asynchronous bounded retry rather than a synchronous event-loop-blocking busy handler.
6. Declarative pure-SQL transaction batches are preferred in worker mode. Callback transactions pin worker capacity, have a mandatory timeout, and forbid unrelated network/IO work while the transaction is held.
7. Worker scheduling must prevent one database's long operation from starving unrelated databases without bounds. Implementation must expose queue-depth/oldest-wait metrics and bounded overload behavior.
8. Worker errors use the canonical typed-error wire representation and are reconstructed by code on the main thread.

#### 17.4.3 Go topology

1. Go exposes a `database/sql`-aligned integration surface using `modernc.org/sqlite` as the initial certified driver. Minimum Go version is `1.26`; CI tests the minimum and current stable Go. `mattn/go-sqlite3` is not supported until separately conformance-certified.
2. Initial per-tenant settings are `MaxOpenConns(1)` and `MaxIdleConns(1)`. Reconciliation and scratch `ATTACH` work pin a single `sql.Conn`-equivalent connection, not an abstract pool.
3. Cancellation uses context-first APIs. SQLite interruption is connection-scoped and race-sensitive; connection reuse after interruption is conformance-tested rather than assumed.
4. Driver DSN/pragma differences and error classification live behind the backend adapter. Raw driver handles never become the public tenant API.

---

### 17.5 Handle lifecycle and concurrency state machine

#### 17.5.1 States and singleflight

Each open database handle has states:

```text
absent -> opening -> active -> draining -> closing -> closed
                  \-> deleting
                  \-> fenced
                  \-> failed
                  \-> quarantined
```

Invariants:

1. Concurrent opens are singleflighted before the first asynchronous suspension/lock release.
2. Every operation, transaction, row cursor, backup object, reconciliation run, checkpoint, restore, movement step, and maintenance action holds a typed lease/pin.
3. Active statement execution holds a lease. Idle statement-cache entries are owned by the connection and do **not** pin the handle forever; they are finalized as part of close.
4. Eviction/deletion/fencing transitions happen before waiting for lease drain, so new acquisitions fail or wait with typed errors.
5. Physical close occurs only after leases reach zero or bounded cancellation completes. Blocking close never runs while holding a manager-wide lock or inside an event-loop eviction tick.
6. Every continuation after asynchronous suspension revalidates entry identity, generation, state, lifecycle state, and owner epoch.
7. Open failure is shared with all singleflight waiters and negative-cached only with bounded backoff.
8. Close failure transitions to `failed`/`quarantined`, remains resource-accounted, and is never reusable success.
9. Use-after-release fails before touching the backend.
10. Idle-in-transaction and old snapshot reads are faults with maximum durations, not ordinary idle state.

#### 17.5.2 Report types

```text
DrainReport {
  databaseId: DatabaseId,
  generation: int64,
  reason: string,
  deadline: timestamp,
  initialLeaseCount: integer,
  remainingLeaseCount: integer,
  cancelledLeaseCount: integer,
  leasesByType: object,
  zeroLeasesReached: boolean,
  leakedWorkRefs: string[],
  durationMs: int64,
  errorCode?: string
}

CheckpointReport {
  databaseId: DatabaseId,
  mode: "passive"|"full"|"restart"|"truncate",
  requestedBy: "eviction"|"movement"|"maintenance"|"restore"|"erasure"|"replication",
  busy: boolean,
  walFramesBefore?: int64,
  walFramesAfter?: int64,
  framesCheckpointed?: int64,
  result: "complete"|"partial"|"busy"|"inhibited-by-reader"|"replication-controlled"|"failed",
  truncated: boolean,
  replicationState: "not-enrolled"|"active"|"paused"|"detached"|"unknown",
  durationMs: int64,
  errorCode?: string
}

CloseReport {
  databaseId: DatabaseId,
  generation: int64,
  statementsFinalized: integer,
  connectionsClosed: integer,
  objectsOutstanding: integer,
  closeAttempted: boolean,
  closeVerified: boolean,
  sidecarState: "wal-present"|"wal-empty"|"wal-absent"|"unknown",
  outcome: "verified-closed"|"close-failed-quarantined"|"cancelled"|"failed",
  errorCode?: string
}
```

`closeAttempted` is not success. Only `outcome="verified-closed"` satisfies deletion and same-storage handoff.

#### 17.5.3 Resource budget

Mandatory starting bounds, benchmark-validated before changing:

- maximum 128 open databases per instance;
- idle close after 5 minutes;
- 32 cached statements per open database, process-wide cap 2048;
- maximum write transaction duration 30 seconds;
- maximum read transaction/snapshot age 30 seconds;
- bounded global writer/reader connections and in-flight acquisitions.

Implementations derive final limits from memory/file-descriptor maximums, not averages. `cache_size` is per connection. Worst-case file descriptors, WAL shared-memory objects, backup destinations, and reconciliation scratch connections are included.

---

### 17.6 Pragmas, checkpointing, backup, and `VACUUM INTO`

#### 17.6.1 Required defaults

| Setting | Required default | Notes |
|---|---|---|
| `journal_mode` | `WAL` | Verify returned mode. |
| `synchronous` | `FULL` | `NORMAL` only as explicit reduced-durability profile; `OFF` forbidden. |
| `foreign_keys` | `ON` | Per connection, outside transaction. |
| busy behavior | 5000 ms logical bound | TypeScript uses async bounded retry; Go may use driver busy timeout. |
| `journal_size_limit` | 64 MiB | Defense-in-depth only. |
| `cache_size` | `-1024` per connection | Included in memory arithmetic. |
| `mmap_size` | `0` | Initial required default. |
| `wal_autocheckpoint` | 1000 pages | Passive only. |
| `page_size` | 4096 before first write | Cross-language consistency. |
| `encoding` | UTF-8 before first write | Cross-language requirement. |
| `application_id` | `0x544E4442` | Refuse foreign files. |
| `user_version` | `1` | tenant-db metadata format. |

#### 17.6.2 Checkpoint ownership matrix

| Replication state | Passive checkpoint | `FULL`/`RESTART` | `TRUNCATE` |
|---|---|---|---|
| No external replication | Allowed on idle/maintenance | Controlled maintenance | Controlled offline operation after quiescence proof |
| Replication active | Replication-aware or disabled | Only through adapter coordination | Forbidden unless adapter releases read hold and proves barrier |
| Replication paused/detached | Allowed after adapter confirms release | Allowed after close/quiescence proof | Allowed only inside owned offline lifecycle operation |

Truncating checkpoints are never request-path work. A replication-active database is not “offline” merely because tenant application traffic is quiet.

#### 17.6.3 Online Backup API artifact completion

A conforming backup operation:

1. is owner-scoped and holds a backup lease through driver finish/close;
2. writes to a staging destination that does not contain a live database;
3. uses the SQLite Online Backup API (`sqlite3_backup_init/step/finish` or driver equivalent);
4. maps step/restart/busy/errors to typed errors and supports cancellation/rate control where the driver exposes them;
5. closes/finalizes the destination successfully, ensures no uncontrolled sidecar is required, fsyncs file and directory, validates metadata, computes the artifact digest, and only then publishes atomically;
6. produces a raw SQLite main-database image payload for artifact kind `sqlite-database-image` before the canonical `tdba1` compression/encryption envelope;
7. treats mutations from other connections, including replication bookkeeping, as restart/correctness-relevant input rather than invisible noise.

#### 17.6.4 `VACUUM INTO`

`VACUUM INTO` may produce compact artifacts when:

1. it runs as an owner-scoped lifecycle operation on the writer path, not as ordinary tenant SQL inside an application transaction;
2. output is a new empty staging path;
3. completion, validation, fsync, and atomic publish occur before use;
4. interrupted output is discarded/quarantined and never published;
5. operators understand that it does not alter the source, old WAL frames, backups, replicas, or quarantines;
6. internal `_tenant_db_*` and replication-owned objects are handled according to the artifact-purpose policy in §17.9.

`VacuumIntoReport` records output path, byte length, page count before/after where available, validation result, duration, and error code.

---

### 17.7 Litestream and replication control

#### 17.7.1 Facts the implementation must respect

Current Litestream behavior includes `_litestream_seq` and `_litestream_lock`, long-running read state that pins WAL checkpoint progress, real writes to replication bookkeeping, and lock-acquisition writes that roll back. Therefore Litestream is an external writer/coordination actor, not a passive reader.

#### 17.7.2 Integration rules

1. Replication enrollment/unenrollment is a schema/lifecycle mutation protected by schema freeze.
2. Replication-control writes are a narrow external lane ordered with freeze/backup/checkpoint/movement/delete/erasure. They are never tenant data writes.
3. `ReplicationAdapter.ownedObjects()` supplies versioned object inventory. schema-reconciler ignores these objects or models them as externally owned.
4. Litestream must run on the same host/pod/storage attachment as the active SQLite database. Remote replication workers reading active WAL over a network filesystem are forbidden.
5. Before the post-freeze final movement backup, replication must be paused/detached or the adapter must prove no replication writer can commit after the barrier. If proof is unavailable, movement blocks.
6. Target replication enrollment occurs only after ownership commit and activation validation. A prefetch replica may exist only under a distinct non-authoritative identity.
7. At no time may two owners replicate the same logical database generation as active writers.
8. Purge APIs must cover snapshots/WAL segments/generations/object versions relevant to the tenant/database scope or return blocked evidence.

Until these rules pass conformance, documentation must describe Litestream as out-of-band asynchronous DR only.

---

### 17.8 schema-reconciler execution

Mode matrix:

| Mode | Reconciliation unit | Owner/scheduler | Hard rules |
|---|---|---|---|
| SQLite DATABASE | One tenant database file | Owner of file/provisioning or fan-out worker | Mutually exclusive with ordinary writes; movement schema freeze wins. |
| SQLite QUERY | One physical shard file | Owner of physical shard file | Never one reconcile per tenant; all tenants in file share schema version. |

Execution requirements:

1. Reconciliation uses `BEGIN IMMEDIATE` through schema-reconciler and the engine's writer/single-connection executor.
2. TypeScript worker mode executes inside the owning worker (or through a worker-remoted executor preserving affinity) using a non-closing connection wrapper over the worker's `DatabaseSync`/`Database` handle — releasing uncommitted transactions via `ROLLBACK` and flushing deferred scratch `DETACH` operations on executor close without closing the shared owning handle (following the organizational `NonClosingSqliteDataSource` pattern).
3. Go uses a pinned single connection rather than uncontrolled pool checkout.
4. Reconciliation acquires owner/lifecycle validation before start and revalidates after asynchronous suspension.
5. Scratch objects are cleaned or accounted for after success/failure.
6. Version-skipping uses `_tenant_db_schema_state` plus control-plane `SchemaUnitRecord`; a matching target/applied version and fingerprint does not rerun merely because the process booted.
7. `_tenant_db_*` and `ReplicationAdapter.ownedObjects()` (such as `_litestream_*`) are excluded from both diffing and fingerprint calculation via `schema-reconciler` `v0.11.0`'s `Builder.filter` / `Builder.Filter(ObjectFilter)` per §12.3.

---

### 17.9 Provisioning, deletion, archive/export/restore

#### 17.9.1 Provisioning

SQLite provisioning is asynchronous, idempotent, crash-recoverable, and globally bounded:

1. validate tenant identity, mode, placement/namespace, idempotency, and erasure/recreation rules;
2. persist `provisioning` tenant/operation metadata before side effects;
3. serialize same-tenant provisioning and use a provisioning lane separate from serving handles;
4. create directories/file set with restrictive permissions, initialize pinned pragmas and internal metadata before application content;
5. initialize through schema-reconciler or clone a validated golden template created by schema-reconciler when measurement justifies that optimization;
6. verify schema/metadata, fsync database and directories, create mandatory `PlacementRecord`, then publish `active` tenant/placement state;
7. crash recovery distinguishes missing metadata, missing file, partial/foreign file, initialized-but-unverified, and verified-but-inactive states.

#### 17.9.2 SQLite DATABASE archive/export

Whole-tenant archive/export workflow:

1. authorize operation and serialize lifecycle state;
2. freeze/block tenant writes as required by artifact coverage;
3. drain or define hot consistent snapshot semantics;
4. create Online Backup API artifact, or `VACUUM INTO` when compact output is explicitly selected;
5. validate application ID, metadata, schema version/fingerprint, integrity level, checksum, and self-contained artifact packaging;
6. apply `tdba1` compression/encryption, publish atomically, catalog purpose/retention/lineage;
7. archive transitions tenant to `archived`; export additionally creates download grants only through explicit authorization.

For archive, deployment policy chooses `retain-primary` or `quarantine-primary` for the source file set. `quarantine-primary` requires verified artifact availability, replication barrier/detach decision, and close/quarantine discipline. Archive never silently erases data.

Internal object policy:

| Artifact purpose | `_tenant_db_*` | `_litestream_*` |
|---|---|---|
| movement/backup/archive | preserve | preserve when required for operational restore; document inventory |
| tenant-facing export | include only documented metadata needed to interpret schema/version; no sensitive runtime state | omit by default or document as non-portable implementation residue |

#### 17.9.3 SQLite QUERY archive/export

Copying the physical shard file for one tenant is forbidden because it contains other tenants. Required workflow:

1. require application `TenantDataInventory`;
2. suspend/block tenant writes or use a controlled consistent snapshot lane;
3. enumerate tenant-owned tables and foreign-key closure;
4. extract only rows for the tenant key into artifact kind `sqlite-logical-export` — either a new tenant-scoped SQLite database image or a `tdbtar1` deterministic POSIX ustar table bundle (§5.5), as declared in the manifest;
5. validate row counts/checksums and exclusion manifest;
6. never include other tenants' rows or unfiltered shared reference data without explicit legal/product approval.

#### 17.9.4 Restore/unarchive

SQLite restore uses staging and never writes into a live path:

1. stop lifecycle/routing admission;
2. fence locally and, for failover, atomically advance ownership;
3. drain/close existing handles;
4. restore artifact into sibling staging file;
5. validate envelope, checksum, purpose, application ID, metadata, schema fingerprint/version, integrity level, and erasure tombstones;
6. apply restore-kind identity/epoch rules from §6.5. For identity-preserving restore kinds the artifact identity must match the target. For `archive-restore`/`export-import` allocating a new `DatabaseId` or tenant incarnation, transactionally rewrite `_tenant_db_identity` in the staging copy before publication; the source artifact remains immutable and lineage records the original artifact identity;
7. fsync, quarantine old file set when present, atomically publish within one filesystem, fsync directories;
8. reconcile schema before activation when the artifact is outside the compatibility window;
9. enroll replication only after activation.

#### 17.9.5 Operational deletion and purge

Deletion is crash-recoverable:

1. transition tenant `deleting`; stop routing/acquisition;
2. fence ownership/epoch before touching files;
3. drain/cancel leases; close must be `verified-closed`;
4. coordinate replication detach/purge according to policy;
5. move `.db`, `-wal`, and `-shm` together to quarantine; fsync source and destination directories;
6. commit tenant tombstone/lifecycle state;
7. purge quarantine/artifacts/replicas only after retention and legal-hold checks;
8. recreated tenants use a new `DatabaseId` and tenant incarnation key.

For SQLite QUERY, file-set deletion is a shard operation. A single tenant deletion is inventory-driven row deletion plus lifecycle tombstone; it never quarantines the shared shard file.

#### 17.9.6 Artifact and restore integrity levels

The `integrity level` referenced in §§17.9.2 and 17.9.4 selects one of three ordered checks on a staged SQLite image:

| Level | Content | Required use |
|---|---|---|
| `open` | File opens; `application_id`, `user_version`, and `_tenant_db_*` metadata validated | Always — on every artifact and restore validation. |
| `quick` | `PRAGMA quick_check` over the staged artifact | Required before activation for movement, failover, and archive/restore artifacts whose size permits the check inside the operation deadline. |
| `full` | `PRAGMA integrity_check` plus `foreign_key_check` | Offline or policy-controlled validation only; never per-open request-path work, and never implied merely because `quick` was skipped by deadline policy. |

Neither `quick` nor `full` runs on every lazy open: cold-start integrity evidence comes from metadata validation plus the checksum/manifest verified at artifact publication. An artifact or staged restore that fails its required level is quarantined or discarded, never activated. The applied level and any deadline-driven skip are recorded in the operation evidence.

---

### 17.10 Movement execution and crash recovery

SQLite implements the core movement state machine exactly as in §11. Engine-specific requirements:

1. Schema freeze precedes the first snapshot and includes replication enrollment changes.
2. Prefetch uses Online Backup API and is marked `prefetch-nonauthoritative`.
3. Final quiesce acquires durable write fence, drains/cancels leases, blocks tenant-db metadata writes, coordinates replication barrier, performs allowed checkpointing, and proves writer quiescence.
4. Final artifact is a complete post-freeze Online Backup artifact. It is the sole activation artifact.
5. Target staging validates before `switching`; target opens only after `commitMovement` and barrier clearance.
6. Source quarantine is post-commit cleanup/evidence, not a second ownership decision.
7. Same-storage handoff requires exact storage compatibility evidence plus `verified-closed`.

Minimum recovery matrix:

| Detected state | Recovery |
|---|---|
| provisioning metadata, no file | restart file creation or mark operation failed retryably |
| file exists, no metadata | quarantine as orphan; never adopt blindly |
| partial/foreign application ID | quarantine; provisioning retry uses clean staging/new ID as appropriate |
| schema crash before activation | rerun idempotent reconcile/verify or fail retryably |
| tenant `deleting`, files active | resume fence/drain/close/quarantine |
| files quarantined, tombstone missing | complete tombstone or restore files only through explicit compensating transition |
| tombstone committed, purge incomplete | resume retention purge |
| prefetch published, validation absent | validate or discard; never activate |
| write fence active, no final artifact | resume final copy or validated abort/release |
| final artifact applied, commit ambiguous | lookup terminal commit before retry |
| commit complete, activation crashed | revalidate and activate target; never unfreeze source |
| source quarantine failed post-commit | cleanup-only recovery item |

---

### 17.11 GDPR/privacy execution for SQLite

The v1 posture is best-effort physical erasure, not cryptographic erasure. SQLite-specific rules follow §§6.6–6.7.

#### 17.11.1 Whole-tenant erasure in DATABASE mode

1. mark erasure approved/`erasing`; stop routing/acquisition;
2. fence ownership/writes and drain/cancel/close;
3. coordinate replication pause/detach/purge;
4. after verified quiescence, purge active `.db`, `-wal`, `-shm` as one file set or move to time-bound erasure quarantine when the approved workflow requires evidence;
5. fsync affected directories;
6. purge cataloged artifacts, quarantines, object versions, incomplete staging/multipart state, and replica generations according to propagation entries;
7. record minimized evidence. Byte overwriting may be defense in depth but is not a strong guarantee on flash/CoW/journaling/snapshot storage.

#### 17.11.2 Data-subject erasure inside one tenant database

1. use application privacy inventory/hooks to locate rows/keys/foreign-key closure;
2. delete/anonymize in controlled dependency-ordered transactions;
3. when logical removal from the active image is required, rebuild through `VACUUM INTO`, validate, and publish through fenced restore replacement;
4. checkpoint/truncate only under the replication-aware matrix;
5. purge old file set and all secondary copies.

`PRAGMA secure_delete=ON` may be enabled as future-write defense in depth but is not sufficient erasure.

#### 17.11.3 Shared-file QUERY erasure

Rows are deleted/anonymized inventory-driven inside the shared shard. Freelists/WAL/backups/replicas can retain copies. Operators must choose documented finite retention plus periodic rebuild/replication-aware checkpointing, extraction to DATABASE before strong erasure, or a reduced best-effort posture. The implementation must not claim bit-level erasure merely because rows were deleted.

#### 17.11.4 WAL/SHM cleanup

`-wal` can contain pre-deletion page images. `wal_checkpoint(TRUNCATE)` logically truncates but does not securely zero storage blocks and does not remove images already copied into the main file, freelist, backups, or replicas. Never zero/unlink sidecars while any owner/replication/backup actor may have them open. Verify quiescence first; then retain as time-bound quarantine or purge as one file set.

---

### 17.12 Local control-plane registry requirements

The local SQLite registry is a control-plane database, not a tenant database. It:

1. lives on the same machine's local storage, never a network filesystem;
2. uses WAL, `synchronous=FULL`, short serialized write transactions, bounded busy behavior, restrictive permissions, and its own registry schema version;
3. has canonical tables/indexes in the language bindings' shared schema migration, preserving cross-language compatibility;
4. implements multi-row CAS/commit transactions atomically;
5. is backed up/rebuilt as control-plane data with privacy classification;
6. never stores tenant row payloads.

---

### 17.13 SQLite conformance cases

Mandatory stable scenarios include:

1. open singleflight/shared failure, eviction during ownership lookup, open resolving after delete/fence, acquisition during close;
2. active transaction/rows/backup/reconciliation pinning; idle statement cache does not prevent eviction;
3. close failure quarantine and resource accounting;
4. cancellation queued/running and connection reuse after interruption;
5. TypeScript worker affinity, timeout, fairness, error serialization; Go context/race behavior;
6. checkpoint busy/partial/complete/inhibited/replication-controlled matrix;
7. backup finish/close/fsync/publish validation and interrupted `VACUUM INTO` rejection;
8. metadata schema validation and cross-language artifact round-trips in both directions;
9. schema freeze/no reconciliation during movement; scratch cleanup; `_tenant_db_*` and `_litestream_*` filtering;
10. post-freeze final artifact activation proof and prefetch non-authorization;
11. replication barrier/detach/re-enroll ordering and stale-source replica protection;
12. provisioning/deletion/movement/restore/archive/export/erasure crash-recovery rows;
13. QUERY-mode logical export does not include other tenants;
14. erasure propagation, WAL/SHM handling, and restore-after-erasure refusal;
15. hot-WAL reopen, integrity validation, large integers, blobs, Unicode, timestamps, foreign keys, nested savepoints.

---

## 18. PostgreSQL engine specification

This chapter is the authoritative PostgreSQL-specific contract. It refines §§1–16 and never weakens a core invariant.

### 18.1 Scope, version target, and independence

PostgreSQL 18 is the initial reference and conformance target. PostgreSQL 16/17 compatibility may be documented later only after explicit testing; PostgreSQL 14/15 are out of scope for a new runtime.

PostgreSQL data plane:

1. uses ordinary client/server connections from multiple application instances;
2. does not use SQLite `OwnershipStore`, placement resolution, ownership epochs, routing, forwarding, or file movement;
3. uses `TenantDirectory`/PostgreSQL control-plane tables for tenant lifecycle, schema versions, artifact/lifecycle enforcement, and privacy state;
4. never turns normal SQL into SQLite-style ownership checks. The lifecycle guard defined here is a PostgreSQL tenant-lifecycle enforcement mechanism, not ownership routing.

The full canonical `TenantDirectory` / `OwnershipStore` control-plane store SHOULD live in a separate control-plane database. By contrast, the database-local enforcement schema `tenantdb_control` (`tenant_lifecycle` and `tenant_schema_state`) MUST live inside the **tenant PostgreSQL database** as a dedicated schema with separate least-privilege roles, backup classification, and access policy so strict transaction admission executes inside the same transaction as tenant SQL.

Driver posture: the initial certified TypeScript driver is `postgres.js` (exact pinned version in `typescript/BINDING.md`); the initial certified Go driver is `pgx/v5` with `pgxpool`, bridging to `database/sql` only where schema-reconciler requires that SPI. Other drivers are supported only after separate conformance certification. Raw driver handles never become the public tenant API.

---

### 18.2 Tenant identity and lifecycle enforcement

#### 18.2.1 Tenant key mapping

External `TenantId` remains the core opaque 1–64 character string. PostgreSQL row-level tenancy uses internal `TenantKey`, a lowercase canonical UUIDv7 generated at provisioning.

Canonical PostgreSQL QUERY tenant-owned tables carry:

```sql
tenant_id uuid NOT NULL
```

The value is `TenantKey`. Alternative physical key column names/types are application-specific extensions and are outside the default conformance profile. A tenant may be recreated only with a new `TenantKey`.

#### 18.2.2 Lifecycle guard table

PostgreSQL lifecycle enforcement uses a database-local control projection/canonical table:

```sql
CREATE TABLE tenantdb_control.tenant_lifecycle (
  tenant_key uuid PRIMARY KEY,
  state text NOT NULL CHECK (state IN (
    'provisioning','active','suspended','archiving','archived','restoring',
    'deleting','deleted','purging','purged','erasing','erased'
  )),
  lifecycle_generation bigint NOT NULL,
  schema_name text CHECK (schema_name IS NULL OR schema_name ~ '^t_[0-9a-f]{32}$'),
  record_version bigint NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now()
);
```

If canonical `TenantDirectory` storage is external, this table is a synchronized enforcement projection; synchronization failure must fail closed for lifecycle-critical operations. If the PostgreSQL registry/control implementation is canonical, this table may be the authoritative projection within the same transaction as lifecycle transition.

#### 18.2.3 Strict transaction admission

Every tenant-scoped PostgreSQL operation executes on a pinned connection inside a transaction, including single-statement reads. Strict admission uses a transaction-scoped shared advisory lock keyed by the canonical 64-bit tenant lifecycle lock key: signed 64-bit big-endian integer from the first 8 bytes of `SHA-256("tenantdb:lifecycle:" || tenantKey)` (computed identically in TypeScript and Go, and disjoint from `schema-reconciler`'s `hashtextextended` lock namespace).

Immediately after `BEGIN` (for both `READ WRITE` and `READ ONLY` tenant transactions, before any snapshot-creating relation read):

```sql
SELECT pg_advisory_xact_lock_shared($1::bigint);

SELECT state, lifecycle_generation, schema_name
FROM tenantdb_control.tenant_lifecycle
WHERE tenant_key = $2::uuid;

SELECT set_config('tenantdb.tenant_key', $3, true);
```

The first query binds `$1` as the deterministic 64-bit signed `bigint` lifecycle advisory lock key. The second binds `$2` as the UUID `TenantKey` (`uuid`). The third binds `$3` as the same `TenantKey` in lowercase canonical UUID text because PostgreSQL parameters cannot simultaneously infer incompatible `uuid` and `text` types.

This admission sequence is mandatory because:

- `pg_advisory_xact_lock_shared` works in both `READ WRITE` and `READ ONLY` transactions, unlike `SELECT ... FOR SHARE`/`FOR KEY SHARE` (which fail inside `BEGIN READ ONLY`);
- `tenantdb_runtime` requires zero `UPDATE` privilege on `tenantdb_control.tenant_lifecycle` (only schema `USAGE` and table `SELECT`), preventing any runtime mutation of lifecycle rows;
- because `pg_advisory_xact_lock_shared` runs before the `SELECT` on `tenant_lifecycle` under `READ COMMITTED`, the `SELECT` acquires a fresh snapshot after taking the shared lock and is guaranteed to observe any committed non-active transition;
- transaction-scoped (`_xact_`) advisory locks release automatically on `COMMIT`/`ROLLBACK`, work cleanly under PgBouncer transaction pooling, avoid MultiXact/heap churn on `tenant_lifecycle`, and cannot be prematurely released by `pg_advisory_unlock_all()` (which affects only session-level advisory locks).

Required behavior:

1. missing row means provisioning is incomplete/nonexistent: fail `TENANT_NOT_FOUND` or `TENANT_PROVISIONING` according to directory state;
2. non-`active` state maps exactly to the core tenant-state error matrix;
3. in `SCHEMA` mode, validate `schema_name` matches `^t_[0-9a-f]{32}$` (failing closed if null or invalid) and immediately issue `SET LOCAL search_path = pg_catalog, "<validated_schema>";` alongside `set_config('tenantdb.tenant_key', $3, true)` for uniform observability and defense in depth;
4. nested transactions/savepoints inherit the outer context and do not rerun admission;
5. runtime session-level tenant GUCs, tenant context outside a transaction, `set_config(..., false)`, `SET ROLE`, and session authorization changes are forbidden;
6. a cached-relaxed lifecycle profile may exist for latency-sensitive non-privacy workloads, but it is explicitly weaker, never default, and MUST NOT be used to authorize erasure, restore, archive finalization, schema drop, or offboarding barriers.

---

### 18.3 QUERY mode: mandatory-by-default RLS

#### 18.3.1 Canonical policy

Every tenant-owned table must have database-enforced RLS:

```sql
ALTER TABLE tenant_table ENABLE ROW LEVEL SECURITY;
ALTER TABLE tenant_table FORCE ROW LEVEL SECURITY;

CREATE POLICY tenant_isolation ON tenant_table
  FOR ALL
  TO tenantdb_runtime
  USING (
    tenant_id = nullif(current_setting('tenantdb.tenant_key', true), '')::uuid
  )
  WITH CHECK (
    tenant_id = nullif(current_setting('tenantdb.tenant_key', true), '')::uuid
  );
```

Absent/empty context produces NULL and therefore no rows/no writes. Malformed tenant text errors the query. Policies MUST NOT use permissive fallback expressions. `FORCE ROW LEVEL SECURITY` is mandatory even though tables are not runtime-owned.

Application-side tenant predicates remain defense in depth. An application-enforced non-RLS profile may exist only under a clearly weaker name and is outside strong-isolation conformance.

#### 18.3.2 RLS reconciliation verification

`schema-reconciler` v0.11.0 (both TypeScript and Go PostgreSQL dialects) already models and renders policies along with both `relrowsecurity` (`ENABLE/DISABLE ROW LEVEL SECURITY`) and `relforcerowsecurity` (`FORCE/NO FORCE ROW LEVEL SECURITY`), and serves as the desired-state authority for those objects. Independent of `schema-reconciler` dialect version, `tenant-db` MUST verify catalog state after reconciliation:

- `pg_class.relrowsecurity = true` for every tenant-owned table;
- `pg_class.relforcerowsecurity = true` for every tenant-owned table;
- required policy exists for `tenantdb_runtime` with both `USING` and `WITH CHECK` expressions;
- no missing tenant key index required by the data inventory.

If an older or custom dialect configuration does not render `FORCE ROW LEVEL SECURITY`, a migrator-owned enforcement step MUST apply it before verification. Drift fails activation/reconciliation with `MIGRATION_FAILED`.

---

### 18.4 Role and grant matrix

Canonical roles:

| Role | Login | Attributes/membership | Purpose |
|---|---|---|---|
| `tenantdb_owner` | normally NOLOGIN | non-superuser, no `BYPASSRLS`; owns tenant tables/schemas and approved extensions | object ownership only |
| `tenantdb_migrator` | control-plane login | non-superuser, no `BYPASSRLS`; inherits or is otherwise authorized to owner-managed DDL without runtime access | schema reconciliation/migration |
| `tenantdb_runtime` | application login | non-superuser, no `BYPASSRLS`, not owner/migrator/control member | tenant data plane |
| `tenantdb_control` | control-plane-only login | non-superuser; tightly controlled `BYPASSRLS` for export/erasure/control reads | lifecycle, audit, export, erasure |

Required grants:

| Object/action | `tenantdb_runtime` | `tenantdb_migrator` | `tenantdb_control` |
|---|---|---|---|
| tenant tables `SELECT/INSERT/UPDATE/DELETE` | granted subject to RLS | not used for runtime traffic | granted for scoped control operations |
| `TRUNCATE`, DDL, ownership, `ALTER`, `DROP` | forbidden | migration-only through controlled executor | forbidden except explicitly approved lifecycle executor |
| schema `USAGE` | only approved tenant/shared schemas + `tenantdb_control` | required migration schemas + `tenantdb_control` | control/staging schemas and scoped access |
| sequences `USAGE/SELECT` | only as needed by inserts | migration control | control restore/export only |
| functions `EXECUTE` | explicitly reviewed allowlist | migration-controlled | explicitly reviewed control functions |
| `tenantdb_control.tenant_lifecycle` | `SELECT` only (no `INSERT`/`UPDATE`/`DELETE`) | `SELECT` only | `SELECT`/`INSERT`/`UPDATE`/`DELETE` |
| `tenantdb_control.tenant_schema_state` and other control tables | forbidden | `SELECT`/`INSERT`/`UPDATE` on scheduler state only | granted as required |
| role membership escalation | forbidden | forbidden to runtime | forbidden to runtime |

`tenantdb_control`'s `BYPASSRLS` is a deliberate high-privilege access path. It MUST use separate credentials, network/policy restrictions, audit logging, and must never be injectable into the runtime role. Superuser access is out-of-band operator access only, never stored in application configuration.

Unaudited `SECURITY DEFINER` functions owned by privileged roles are forbidden. Shared functions/views are part of the isolation boundary and require explicit owner, execution-grant, and catalog verification.

---

### 18.5 SCHEMA mode

#### 18.5.1 Schema identity

PostgreSQL SCHEMA mode is namespace/lifecycle isolation under a shared runtime role, not a database-enforced privilege boundary.

`schemaName` is provisioned centrally as:

```text
"t_" + lowercase hex tenantKey without hyphens
```

This matches `^t_[0-9a-f]{32}$`, is 34 characters, is never derived from raw external tenant input, and is recorded in `TenantRecord.schemaName` and `tenantdb_control.tenant_lifecycle.schema_name`. Identifier quoting is centralized even with this strict grammar.

#### 18.5.2 Runtime resolution

Every SCHEMA transaction executes on a pinned connection and sets a transaction-local path immediately after lifecycle admission:

```sql
SET LOCAL search_path = pg_catalog, "<validated_schema>";
```

A documented variant may append one controlled shared-reference schema after the tenant schema. `public` MUST NOT appear before application schemas and SHOULD NOT appear at all in tenant resolution paths. `pg_catalog` precedes application schemas to prevent object-shadowing attacks. Persistent client-side prepared-statement caching is disabled unless conformance proves correctness across schema switches.

Cross-schema foreign keys are forbidden except to explicitly versioned shared reference tables. Extensions, types, sequences, functions, large objects, and shared reference tables are first-class shared dependencies in reconciliation/export manifests.

---

### 18.6 Connection lifecycle, reset discipline, and poolers

#### 18.6.1 Session contamination classes

A shared pool can leak session GUCs, `search_path`, role/session authorization, advisory locks, temporary tables, sequence `currval`, cursors, `LISTEN`, open/aborted transactions, SQL `PREPARE`, client-side statement caches, and driver-specific state. `DISCARD ALL` covers the full database session class but cannot run inside a transaction and is not meaningful as a client-side reset guarantee under transaction pooling.

#### 18.6.2 Release modes

| Mode | Required behavior | permitted use |
|---|---|---|
| `strict` | rollback if needed; execute `DISCARD ALL` before release on a direct/session backend; optionally validate invariants | required default for arbitrary raw SQL |
| `controlled` | prove the public API is closed to session mutation; validate idle transaction state, tenant GUC absence, expected `search_path`, no temp objects, no session advisory locks, no cursors/listen/prepared state where detectable; violation discards/destroys connection | only for a genuinely closed tenant API/profile |
| `unsafe-no-reset` | no reset | explicit benchmark/trusted-workload opt-out, never default |

For arbitrary raw SQL, `controlled` is not proven merely because transactions are scoped: raw SQL can mutate session state. Therefore arbitrary raw SQL defaults to `strict` or connection destruction.

#### 18.6.3 Pooler compatibility matrix

| API/profile | Direct PostgreSQL | PgBouncer session mode | PgBouncer transaction mode |
|---|---|---|---|
| Closed tenant API, transaction-local only | `strict` or `controlled` | `strict` or tested `controlled` | `controlled` only after conformance proof that the API cannot create session state |
| Arbitrary raw SQL | `strict` or destroy | `strict` or destroy | unsupported by default |
| Benchmark/trusted workload | `unsafe-no-reset` opt-out | `unsafe-no-reset` opt-out | `unsafe-no-reset` opt-out, non-default |

Client-side `DISCARD ALL` after commit is not guaranteed to reach the same server backend in transaction-pooling mode. Transaction pooling is therefore unsupported for arbitrary SQL unless a tested pooler-owned reset mechanism and closed workload are explicitly documented. In addition, `schema-reconciler` uses session-level `pg_advisory_lock(...)` for namespace locking; `tenantdb_migrator` reconciliation connections MUST connect directly to PostgreSQL or through session pooling and MUST NEVER run through PgBouncer transaction-pooling mode. Driver prepared-statement configuration belongs in bindings, but conformance outcomes are mandatory. For workloads with extreme tenant-size skew, `plan_cache_mode=force_custom_plan` or the driver-equivalent custom-plan setting MAY be enabled per pool as a benchmarked tuning measure; correctness never depends on it.

Required pool startup parameters include `statement_timeout`, `lock_timeout`, `idle_in_transaction_session_timeout`, `application_name`, and a controlled `search_path` where relevant. Values are deployment configuration, but startup validation must reject absence in production profiles.

---

### 18.7 Fleet connection budgeting

Every deployment declares a versioned `ConnectionBudget`:

```text
server_connections_required =
    Σ_application Σ_instances Σ_pools(pool_max_server_connections)
  + reconciliation_workers × connections_per_reconcile
  + background_jobs + migrations + backup_operator_connections
  + other_applications
  < max_connections - superuser_reserved_connections - headroom
```

Rules:

1. use maximums, not averages;
2. declare static instance counts and autoscaling maximums, not current replicas;
3. distinguish pooler client connections from server connections; include per-database/per-user server pools and reserve pools;
4. include runtime, migration/claim, export/erasure, backup/operator, and other application connections;
5. expose configured and observed utilization;
6. fail startup or enter degraded no-new-pool mode when declared topology exceeds budget;
7. measure actual connections per reconciliation worker and feed the maximum back into the budget. Initial planning uses 2 per worker until measured.

---

### 18.8 schema-reconciler integration

#### 18.8.1 Units and ownership

| Mode | Schema unit | Owner/scheduler |
|---|---|---|
| PostgreSQL QUERY | singleton `postgres-query/<clusterDatabaseRef>` shared schema | dedicated migration worker/control job, not every app boot |
| PostgreSQL SCHEMA | one `postgres-schema/<schemaName>` per tenant schema | cluster-level fleet scheduler |

Initial provisioning reconciles synchronously before tenant activation. Routine fleet convergence is asynchronous and bounded. Lazy first-touch reconciliation is an explicit fallback, not the deploy path. `tenantdb_migrator` connections used with `schema-reconciler` MUST use direct PostgreSQL or session pooling (never transaction pooling) because `schema-reconciler` relies on session-level `pg_advisory_lock(...)`.

#### 18.8.2 QUERY shared-schema migration

The shared schema has one row in `tenantdb_control.tenant_schema_state` (§18.8.3) keyed by `schema_unit_id = 'postgres-query/<clusterDatabaseRef>'` with `scope = 'postgres-query-shared'`, tracking target/applied/minimum versions, fingerprint, and migration state independent of individual tenants. Requirements:

1. only the migration worker reconciles it (claiming and locking via §18.8.3); application instances verify compatibility against `applied_version`/`minimum_tolerated_version` but do not stampede DDL at boot;
2. destructive/incompatible changes use expand/contract rollout unless an explicit maintenance window is approved;
3. migration connections use direct/session pooling (never transaction pooling) with migration-specific `lock_timeout`, `statement_timeout`, retry/backoff, and cancellation;
4. lock waits on hot tables are bounded and observable;
5. RLS verification in §18.3.2 runs before `current` is published.

#### 18.8.3 Canonical schema-state table and SCHEMA fleet scheduler

Both `postgres-query-shared` (§18.8.2) and `postgres-schema` use one canonical control table mapping 1:1 to §5.11 `SchemaUnitRecord`:

```sql
CREATE TABLE tenantdb_control.tenant_schema_state (
  schema_unit_id text PRIMARY KEY,
  scope text NOT NULL CHECK (scope IN ('postgres-query-shared','postgres-schema')),
  schema_name text NOT NULL,
  target_version bigint NOT NULL,
  applied_version bigint,
  minimum_tolerated_version bigint NOT NULL,
  status text NOT NULL CHECK (status IN (
    'pending','claimed','reconciling','verifying','current',
    'failed-retryable','failed-final','blocked'
  )),
  schema_fingerprint text,
  claimed_by text,
  claim_token uuid,
  claim_expires_at timestamptz,
  lease_renewed_at timestamptz,
  attempts integer NOT NULL DEFAULT 0,
  last_error text,
  updated_at timestamptz NOT NULL DEFAULT now()
);
```

For `SCHEMA` mode, `schema_unit_id` is `'postgres-schema/' || schema_name` with `scope = 'postgres-schema'`.

Scheduler protocol:

1. in a short control transaction, select due rows `FOR UPDATE SKIP LOCKED`, transition them to `claimed` with unique `claim_token` and lease expiry, and commit;
2. acquire no schema-reconciler lock before the row claim. Required lock ordering is scheduler row/claim state first, then schema-reconciler namespace advisory lock. Never reverse it;
3. renew the lease with the same token while reconciliation runs; maximum runtime and migration timeouts are explicit;
4. release/renewal CAS failure means another worker owns recovery and the current worker must stop safely;
5. after reconcile, verify object state, RLS/search-path invariants, and scratch cleanup before `current`;
6. expired claims are recoverable. Recovery verifies catalog state, increments attempts/backoff, and transitions to retryable/final failure without assuming rollback completeness;
7. version-skipping is mandatory.

#### 18.8.4 Cluster-wide concurrency

“2–8 workers total” cannot be enforced by per-instance hope. One of the following is required:

1. a dedicated migration-worker deployment with fixed replica count and budgeted connections; or
2. a database-backed global semaphore table with fixed permit rows leased using `FOR UPDATE SKIP LOCKED`; or
3. an explicit operator-approved static allocation whose sum is within the global bound.

The default is a dedicated migration-worker deployment. Cluster-wide concurrency is conformance-tested with simultaneous application instance starts.

---

### 18.9 Archive, export, download, restore, and write quiescence

#### 18.9.1 Terminology

Terminology follows §6.1: operator backup, operational archive, portability export/download, controlled restore, retention purge, and privacy erasure are distinct concepts and MUST NOT be conflated.

#### 18.9.2 Write quiescence

PostgreSQL lifecycle operations use the strict lifecycle guard and transaction-level advisory locks, not SQLite ownership:

1. `tenantdb_control` starts a transaction with bounded `lock_timeout` and acquires the exclusive transaction-level advisory lock `SELECT pg_advisory_xact_lock($1::bigint)` using the tenant's canonical 64-bit lifecycle lock key (§18.2.3). This blocks new strict admissions and waits behind every in-flight `READ WRITE` and `READ ONLY` strict transaction;
2. if `lock_timeout` / drain deadline expires, the control plane identifies remaining backends holding the shared advisory lock via `pg_locks` (`locktype = 'advisory'`), cancels/terminates them using audited control privileges, and retries the exclusive lock;
3. inside the exclusively locked transaction, atomically update `tenantdb_control.tenant_lifecycle` (`state`, `record_version = record_version + 1`, `updated_at = now()`) with CAS on `record_version`, then `COMMIT`;
4. waiting and subsequent strict admissions observe the committed non-active state under `READ COMMITTED` and fail closed; zero pre-transition strict transactions remain in flight;
5. cached-relaxed profiles are invalid evidence for destructive/offboarding/privacy operations.

#### 18.9.3 QUERY export/archive

PostgreSQL QUERY export uses artifact kind `postgres-copy-bundle`:

1. control role starts a `REPEATABLE READ READ ONLY` transaction;
2. records snapshot metadata, tenant key, schema version/fingerprint, inventory version, and export scope;
3. exports every included tenant-owned table using `COPY (SELECT ... WHERE tenant_id = $tenantKey ...) TO` in deterministic inventory order;
4. canonical v1 bundle uses the `tdbtar1` deterministic POSIX ustar profile (§5.5) containing `manifest.json` and one CSV member per table using documented COPY CSV settings. JSONL may be an additional explicitly versioned format later;
5. records row counts, per-member byte lengths/checksums, excluded tables/columns and reasons;
6. closes the snapshot only after streaming completion, validates totals, packages in `tdba1`, publishes atomically, and catalogs purpose/retention.

It never exports unfiltered shared tables.

#### 18.9.4 SCHEMA export/archive

PostgreSQL SCHEMA export uses artifact kind `postgres-schema-dump`:

1. quiesce writes or declare a consistent dump mechanism appropriate to the operation;
2. run `pg_dump` in custom format for the exact validated schema using a pinned PostgreSQL 18-compatible tool adapter;
3. produce a shared-dependency manifest covering extensions, types, functions, sequences, reference tables, object ownership/privileges, and external dependencies not contained in the schema dump;
4. validate tool version, exit status, bytes/checksum, schema fingerprint/version, and manifest completeness;
5. package/catalog through `tdba1` with purpose and retention.

`pg_dump` output is an operational archive/migration artifact. It is not automatically the tenant-facing portability format; portability may use the QUERY-style table bundle extracted from the schema where appropriate.

#### 18.9.5 Download

Download lifecycle is the core `DownloadGrant` contract. Control-plane export existence does not authorize download. Grants expire, audit access, revoke, and purge independently of archive retention.

#### 18.9.6 Restore

QUERY restore:

1. validate artifact, tenant scope, schema compatibility, inventory version, and erasure tombstones;
2. use staging tables/schema, never blind direct overwrite;
3. choose explicit conflict policy: `fail-on-existing`, `replace-tenant-after-quiescence`, or `import-as-new-tenant`;
4. load in dependency order inside bounded transactions, repair sequences/identity where needed, validate row counts/checksums and foreign-key completion;
5. publish by lifecycle transition only after validation. Rollback/recovery must not leave partially visible tenant rows under `active` state.

SCHEMA restore:

1. restore into a unique staging schema with controlled search path;
2. validate objects, row counts, dependencies, ownership/grants, extensions/types, and erasure state;
3. reconcile schema if the artifact is inside the supported upgrade window, otherwise block;
4. quiesce existing tenant writes, perform validated rename/re-registration or import-as-new-schema, and only then activate;
5. preserve rollback evidence and never mutate the immutable archive artifact.

---

### 18.10 GDPR/privacy operations

#### 18.10.1 Erasure scopes

Tenant-level erasure and data-subject erasure are distinct. tenant-db provides tenant-level primitives and orchestration hooks; applications provide data-subject discovery/proportionality/inventory hooks. Shared-row erasure without `TenantDataInventory` fails `PRIVACY_INVENTORY_MISSING`.

#### 18.10.2 QUERY erasure

1. validate/authorize request and transition `erasing` under the strict lifecycle guard;
2. optionally complete lawful export-before-erasure; never treat that export as indefinite retention;
3. delete/anonymize rows in inventory `eraseOrder`, respecting foreign-key dependencies, inside bounded control-role transactions; because `tenantdb_control` carries `BYPASSRLS`, every `DELETE`/`UPDATE` MUST include a parameterized `WHERE tenant_id = $1::uuid` predicate and verify expected-row-count / post-delete zero-residual bounds;
4. checkpoint progress per table so crash recovery is idempotent;
5. verify zero/expected residual rows according to scope;
6. propagate through artifacts, exports, download caches, control-plane projections, backups/PITR policy, replicas, logs/traces, and object storage;
7. transition `erased` only when online scoped deletion and suppression registration complete; immutable backup exceptions remain explicitly time-bound in propagation evidence.

#### 18.10.3 SCHEMA erasure

After lifecycle quiescence, inventory verification, and retention/export gates, final physical removal may use `DROP SCHEMA <schema> CASCADE` through a privileged control executor. This is never a casual runtime API default. The drop is one propagation step; backup/PITR/artifact/tombstone propagation still follows the core matrix.

#### 18.10.4 Backup/PITR restore suppression

Physical PostgreSQL backups, base backups, WAL archives, snapshots, and replicas are cluster-scoped. Selective tenant removal from them is generally impractical. Therefore:

1. retention windows must be finite, explicit, and privacy-classified;
2. erased-tenant tombstones remain until the oldest possibly containing backup/PITR generation expires plus safety margin;
3. cataloged tenant artifacts/exports matching erased tenant keys are hard-refused with `RESTORE_AFTER_ERASURE`;
4. any cluster/database PITR or backup restore enters privacy recovery mode before service opens. Tenant traffic remains closed until all relevant tombstones are replayed/re-erased through inventory-driven workflows or affected tenant restore is prohibited/filtered;
5. completion evidence distinguishes immediate online erasure from delayed immutable-backup expiry.

---

### 18.11 Observability and conformance

Required PostgreSQL metrics/events include pool max/in-use/idle/acquire wait/timeouts, reset count/duration, dirty/destroyed connections, tenant-context failures, lifecycle-guard failures, RLS verification failures, `search_path` invariant failures, advisory-lock waits/timeouts, reconciliation claim/lease/renewal/expiry state, connection-budget utilization, export/restore/erasure progress, and artifact purge failures. Raw tenant IDs and row content are forbidden.

Mandatory conformance cases:

1. missing/empty tenant context returns no rows and cannot insert;
2. rollback releases tenant context; a second tenant on the same pooled connection cannot inherit it;
3. interleaved tenants on one pool remain isolated;
4. valid non-UUID external `TenantId` maps correctly to UUID `TenantKey`;
5. runtime role cannot execute `TRUNCATE`, DDL, `SET ROLE` escalation, or unaudited security-definer escape paths;
6. `FORCE ROW LEVEL SECURITY` and policies verified on every tenant table;
7. control role performs exactly authorized export/erasure operations and no unintended runtime operations;
8. GUC/search_path/temp/advisory/cursor/LISTEN/PREPARE/sequence contamination handled according to configured release mode;
9. direct/session-pooler/transaction-pooler matrix passes only supported combinations and rejects unsupported configuration closed;
10. SCHEMA mode cannot resolve attacker-controlled objects through `public` or uncontrolled path entries;
11. lifecycle guard blocks new writes and existing writes drain/cancel during erasure/restore;
12. fleet claims are mutually exclusive, lease renewal/expiry recovery works, crashed workers recover safely, version-skipping avoids catalog churn;
13. cluster-wide reconciliation concurrency is bounded under simultaneous instance starts;
14. migration lock timeout/backoff does not create unbounded DDL lock queues;
15. QUERY export is snapshot-consistent, inventory-complete, checksummed, encrypted as configured, and restorable through the defined staging contract;
16. SCHEMA export captures schema-local objects plus shared-dependency manifest and restores into staging without silently losing dependencies;
17. erasure checkpoints survive worker crash/retry and produce minimized audit evidence;
18. PITR/backup restore after erasure cannot silently resurrect erased tenant data;
19. download grants expire/revoke/purge and audit access;
20. logs/metrics/audit contain no prohibited raw tenant identifiers or row content;
21. strict admission works under both `BEGIN READ WRITE` and `BEGIN READ ONLY` transactions;
22. `tenantdb_runtime` has zero `UPDATE` privilege on `tenantdb_control.tenant_lifecycle` and cannot mutate lifecycle state via raw SQL;
23. raw SQL `pg_advisory_unlock_all()` cannot release the `_xact_` strict admission lock;
24. exclusive `pg_advisory_xact_lock` blocks new strict admissions and drains/cancels concurrent `READ WRITE` and `READ ONLY` transactions;
25. `tenantdb_migrator` fails closed at configuration validation if pointed at PgBouncer transaction-pooling mode.
---

## 19. Architectural evidence, design rationale, and explicit deferrals

This section preserves the non-redundant rationale from the original proposal, implementation plan, and review disposition. It is informative context for the normative decisions above. Where this rationale and a normative section appear to differ, the normative section wins and the inconsistency is a documentation defect.

### 19.1 Verified evidence base and deployment reality

The architectural review performed on 2026-12-02 inspected the candidate open-source repositories, sibling EpicQuest systems, and the actual deployment cluster rather than relying on repository marketing or assumed cloud semantics. The durable facts that shaped the design were:

1. The target Kubernetes environment did **not** provide application-consumable etcd. Embedded etcd was local to the control plane and protected for control-plane components only; weakening that security posture or operating a second consensus cluster contradicted the smallest-reliable-architecture goal.
2. Persistent storage was node-local `rancher/local-path`-style storage with `WaitForFirstConsumer` and node affinity. A volume did not transparently detach and reattach across machines. Pod rescheduling was constrained to the node already holding the bytes, and node loss stranded the bytes until recovery or restore.
3. Ingress was host-based HTTP routing, not tenant-aware application routing. Tenant-aware forwarding therefore had to be an application/library concern with explicit authentication and replay discipline.
4. PostgreSQL and S3-compatible object storage were already operated by the organization. PostgreSQL row CAS/advisory-lock patterns were existing operational practice, making PostgreSQL the natural reference multi-machine registry without adding consensus infrastructure.
5. Multi-instance scheduling in that environment was primarily CPU/write parallelism across disjoint tenant files, not transparent high availability.
6. schema-reconciler was already the organizational schema-convergence system in TypeScript and Go. It supplied declarative diffing, scratch-namespace fingerprinting, engine dialects, object filtering, and a proven SPEC+BINDING+TCK process. tenant-db therefore integrates with it rather than duplicating it.
7. Komisar, llm0, and dir0 supplied concrete organizational precedents: `node:sqlite` plus postgres.js in TypeScript, `pgx/v5`/`pgxpool` in Go, savepoint nesting, non-closing SQLite data-source wrappers, PostgreSQL startup timeouts, advisory transaction locks, and disciplined build/test verification.

These facts explain why the design intentionally avoids a mandatory Kubernetes operator, direct etcd access, network filesystems, cloud-volume failover assumptions, and a bespoke Raft/gossip control plane.

### 19.2 Build-versus-reuse rationale

The external-project investigation concluded that no candidate supplied the required combination of native TypeScript and Go implementations, embedded SQLite execution, strong tenant lifecycle semantics, ownership/movement fencing, PostgreSQL isolation modes, artifact/privacy contracts, and shared conformance evidence.

| Component/problem | Verified assessment | Decision |
|---|---|---|
| `timwmillard/golite` | Useful refcounted acquisition and deletion-to-trash patterns, but explicitly beta/single-node and driver-entangled | Extract/reimplement small patterns with license review; not a dependency |
| `assetcorp/sirannon-db` | Sophisticated TypeScript worker/backup/spec-process patterns, but architecturally a remote SQL/distributed SQLite server with the wrong product shape and no native Go engine | Study patterns only; never adopt the remote-SQL architecture |
| `uRadical/sqliteproxy` | Small in-process routing API shape but correctness defects in bounding, eviction, and transaction lifetime | Reference/anti-pattern only |
| `Actanonv/dbx` | Good singleflight/refcount/LRU and savepoint ideas but coupled to Bun and not production infrastructure | Reimplement the small state machine directly |
| LiteFS | Wrong layer, FUSE/kernel privileges, static-leader/Consul assumptions, and no independent tenant ownership model | Reject |
| rqlite | Mature service but a network distributed database, the opposite product shape | Out of scope |
| Vitess/Citus | Production-scale copy/catch-up/verify/switch migration workflows validate the movement shape but are large database platforms, not embeddable SQLite libraries | Extract workflow concepts only |
| memberlist/Serf gossip | Useful discovery/failure-hint inspiration but no authoritative CAS/fencing and no TypeScript parity | Optional adapter inspiration; not core |
| Litestream | Production-credible asynchronous SQLite replication/DR integration with real WAL/checkpoint interactions | Optional external adapter, never a correctness dependency unless the full `ReplicationAdapter` contract passes conformance |
| PostgreSQL | Already operated and suitable for transactional control-plane CAS and ordinary client/server tenant data access | Reference multi-machine registry and supported backend |
| schema-reconciler | Existing organizational declarative schema authority in both languages | Direct required integration dependency |

The implementation therefore builds the small correctness-critical ownership/lifecycle core itself, reuses schema-reconciler directly, uses mainstream database drivers, treats external projects as pattern evidence rather than hidden dependencies, and keeps optional infrastructure outside the portable core.

### 19.3 Why local single-owner SQLite is the foundation

SQLite WAL indexes are host-local shared-memory coordination state, and network-filesystem locking/sync semantics are not a safe foundation for active WAL databases. Even on one machine, allowing two independent tenant-db control planes to open the same file would race checkpointing, backup, reconciliation, deletion, erasure, and fencing. The single-owner rule is therefore a control-plane correctness rule, not merely a filesystem prohibition.

Whole requests move to the owner rather than SQL statements moving to a remote server because:

1. local SQLite calls preserve low-latency embedded execution;
2. transaction lifetime, cancellation, savepoints, rows, and driver state remain coherent;
3. the library does not accidentally become a distributed SQL protocol or database server;
4. unrelated tenants can scale horizontally as independent files with independent writers;
5. failure and availability behavior remain explicit instead of pretending that volume mobility or synchronous replication exists.

This is a deliberate compromise: machine loss can make node-local bytes unavailable, and redistribution is safe for planned participating-source movement rather than magical failover. The design chooses predictable integrity and operational honesty over hidden split-brain risk.

### 19.4 Why ownership uses epochs, fixed virtual shards, and copy-based movement

Long-lived epoch-versioned ownership avoids TTL ambiguity: registry unavailability pauses new coordination but does not rescind existing authority. Owner epochs are fencing tokens for control/copy boundaries, not per-write consensus. Normal tenant writes remain local and single-copy, so the system does not pay consensus latency on the data path.

Fixed virtual shards avoid mod-N rehashing and make redistribution granular without embedding a specific placement service. SQLite DATABASE mode assigns one tenant database to one virtual shard; SQLite QUERY groups virtual shards atomically into physical shard files because the bytes are inseparable. Re-sharding or changing the namespace geometry is explicitly out of v1 because it requires a new namespace/migration design.

Vitess and Citus validate the general copy→catch-up/verify→switch shape of online movement, but tenant-db adapts that shape to SQLite honestly. Prefetch copies may reduce copy time, yet they are never authoritative. The sole activation artifact is a complete post-freeze copy created after write, schema, and replication barriers. This removes the otherwise underspecified final-delta problem and makes crash recovery auditable.

### 19.5 Why PostgreSQL is independent of SQLite distribution

PostgreSQL is already a client/server database with its own durability, connection, replication, and backup model. It does not need or use SQLite placement, ownership epochs, forwarding, file movement, or local storage affinity. Multiple application instances connect directly within an explicit connection budget.

This independence prevents two common design errors:

1. pretending PostgreSQL tenant lifecycle is the same thing as SQLite file ownership; and
2. weakening PostgreSQL isolation to match SQLite's embedded model.

PostgreSQL QUERY therefore starts with mandatory database-enforced RLS in the strong profile. PostgreSQL SCHEMA is documented honestly as namespace/lifecycle isolation under a shared runtime role, not as a privilege boundary equivalent to separate databases. Database-per-tenant PostgreSQL remains outside v1 because per-database pool fragmentation, cross-database query restrictions, provisioning cost, and fleet connection growth do not fit the initial smallest reliable architecture.

### 19.6 Snapshots, backups, Litestream, and transfer media

Storage snapshots are optional operational conveniences only when integrated with application quiescence. They are normally crash-consistent, driver-specific, storage-local, and non-portable; they are not tenant-aware consistent exports and cannot be the correctness mechanism for movement. Raw copies of live `.db`/`-wal` files are likewise invalid.

Application-level copies through the SQLite Online Backup API, controlled `VACUUM INTO` where selected, PostgreSQL COPY/pg_dump artifact flows, immutable `tdba1` envelopes, manifests, checksums, and independent verification are portable across filesystems and object stores. Continuous replication such as Litestream can reduce RPO and seed recovery, but it is asynchronous and introduces its own writer/checkpoint/schema interactions. It is complementary DR infrastructure, not a substitute for fencing or post-freeze activation evidence.

### 19.7 Implementation risk controls that became architecture

The implementation-planning review identified several ordering risks that are now permanent design constraints:

1. Ownership/lifecycle fencing cannot be postponed until multi-instance distribution; provisioning and deletion need fencing even in embedded mode.
2. Litestream cannot be introduced as a movement dependency before the replication barrier/checkpoint/object-inventory contract is fully conformance-certified.
3. PostgreSQL strong QUERY isolation cannot begin as application-only enforcement and be retrofitted later; the first supported strong profile is RLS-enforced.
4. Arbitrary raw SQL in shared-row modes can never be represented as tenant-safe merely because a tenant context exists.
5. Archive retention and privacy erasure are separate concepts; retention never silently becomes Article 17 compliance.
6. Concurrency evidence cannot depend on sleeps, random ordering, or wall-clock accidents; deterministic hooks/barriers and failure injection are mandatory.
7. TypeScript and Go parity is a release gate for every advertised capability. A feature passing in only one language is not conformant.
8. Performance numbers are evidence only when tied to exact workload, hardware, runtime, topology, iteration count, and limitations. Benchmark hypotheses remain future targets until measured.

### 19.8 Explicit deferrals and non-goals carried forward

The review process intentionally deferred or rejected the following items. They are not hidden promises:

| Item | Disposition |
|---|---|
| Certified Litestream movement/cutover integration | Deferred until the full `ReplicationAdapter` checkpoint/barrier/cutover contract passes conformance; otherwise out-of-band asynchronous DR only |
| Cryptographic erasure by key destruction | Out of v1; v1 is best-effort physical erasure plus suppression/evidence |
| PostgreSQL database-per-tenant | Initial non-goal |
| Hot-tenant extraction from SQLite QUERY into DATABASE | Outside v1 movement conformance |
| Re-sharding or changing `V`/`G` | Out of v1; requires a new namespace/migration design |
| Pluggable placement-policy SPI | Out of v1; the reference minimal-movement policy is the conformance policy |
| Multi-object Kubernetes CRD movement commits | Conformant only if atomic in one object/document; otherwise unsupported |
| Alternative database drivers | Certification-gated and never default |
| Large-BLOB streaming tenant API | Not in v1; use artifact/object storage patterns |
| Gossip/Raft/custom consensus control plane | Rejected as unnecessary distributed-system complexity for this ownership model |

### 19.9 Residual-risk philosophy

Some risks cannot be specified away: false death attestation, duplicate logical instance identity, best-effort physical erasure, partition/copy divergence, shared-file forensic remnants, immutable backup/PITR windows, and delivered export copies. The specification handles them through fail-closed ambiguity, attestation evidence, tombstones, finite retention, minimized evidence, and explicit operator/controller responsibility. They are documented residual risks, not hidden defects and not reasons to weaken fencing, artifact integrity, activation proof, or privacy suppression.

### 19.10 Evidence discipline

Claims in this ecosystem divide into three classes:

1. **Normative behavior** — the requirements in §§1–18;
2. **Measured evidence** — current benchmark/conformance artifacts with exact environment metadata;
3. **Targets or hypotheses** — unmeasured future goals.

Only the first class is normative. Only the second class may be cited as measurement. The third class must remain visibly separated in documentation. This discipline prevents repository activity, order-of-magnitude intuition, or one local benchmark run from becoming an unsupported production claim.
