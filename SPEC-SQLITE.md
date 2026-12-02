# tenant-db SQLite Engine Specification

Status: **Draft 0.2.0**  
Date: 2026-12-02  
Normative with: `SPEC.md` Draft 0.2.0

This document is the authoritative SQLite-specific contract for `tenant-db`. It refines `SPEC.md`; it never weakens core invariants. Undefined behavior here is not permission to improvise: implementers must raise a specification issue rather than diverge.

---

## 1. Scope and decisions

This specification covers SQLite `DATABASE` and SQLite `QUERY` modes, including storage layout, metadata, execution topology, handles, checkpoint/backup, replication boundary, schema reconciliation, movement, archive/export/restore, deletion/purge, and privacy erasure.

Normative decisions:

1. Active SQLite WAL databases live only on local machine storage. Network filesystems and multi-owner co-mounting are forbidden.
2. One `PlacementRecord` is the only serving ownership authority for an activated SQLite movement unit.
3. The v1 transfer correctness proof is a complete backup created after write/schema/replication barriers. Hot prefetch copies are optimizations only.
4. Litestream is optional external infrastructure. It is not a correctness dependency unless the `ReplicationAdapter` contract in `SPEC.md` §8.8 and this document are fully implemented.
5. SQLite QUERY physical files are shared by multiple tenants. Whole-file export/archive/delete is valid only for `sqlite-database`, never as a single-tenant operation in `sqlite-query`.

---

## 2. Storage root layout and path safety

### 2.1 Canonical layout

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

### 2.2 SQLite QUERY physical placement

The canonical virtual-shard-to-physical-shard derivation — `physicalShardIndex = floor(shardId / G)` and `databaseId = "sq-" + decimal(physicalShardIndex)` — is defined in `SPEC.md` §5.8 and is not restated here.

The physical file is created lazily by control-plane provisioning. It has a `PhysicalShardRecord` and a mandatory `PlacementRecord` (with `shardId = firstShardId = physicalShardIndex * G`) before activation. All `G` virtual shards `[firstShardId, firstShardId + G - 1]` share that single physical file and MUST always be assigned, owned, and moved together as one atomic shard group (`SPEC.md` §§5.8, 5.10). Tenants in SQLite QUERY do not receive independent `databaseId` values; `TenantRecord.databaseId` is forbidden for that mode and `physicalShardIndex` is required.

---

## 3. tenant-db metadata schema version 1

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
2. `tenant_key` is null for a shared physical shard and non-null for a database-per-tenant file. `shard_id` is the tenant's `VirtualShardId` for `sqlite-database` and `firstShardId = physicalShardIndex * G` for `sqlite-query`, making every file self-describing for registry rebuild (`SPEC.md` §11.7).
3. All timestamps in SQLite metadata tables are signed int64 Unix epoch milliseconds UTC (while canonical control-plane JSON uses UTC ISO-8601 `YYYY-MM-DDTHH:MM:SS.sssZ` per `SPEC.md` §2.2). Booleans in tenant-db metadata are INTEGER 0/1. UUID-like values are lowercase canonical UUID text.
4. `_tenant_db_*` is reserved. Applications and desired schemas MUST NOT create objects in that namespace. schema-reconciler treats tenant-db objects as externally owned but activation verifies their presence/version.
5. Metadata format migration is an owner-scoped schema operation protected by the same movement-time schema freeze.
6. Artifact validation checks application ID, `user_version`, singleton rows, database identity/isolation consistency, and schema fingerprint/version.

---

## 4. Execution topology

### 4.1 Logical connection topology

The initial correctness profile is one logical writer connection per open database. Write transactions, DDL, reconciliation, checkpoint control, backup control, restore control, and tenant-db metadata writes serialize through the owner-scoped writer path.

A bounded reader pool of 0–2 readers per active database is optional only after benchmarks and conformance prove correctness. Arbitrary SQL is writer-routed by default. A reader is eligible only for operations explicitly marked `readOnly`; SQL text is never inspected to infer intent.

### 4.2 TypeScript topology

1. Default SQLite driver is built-in `node:sqlite` behind a narrow adapter. Minimum runtime is Node `>=24.15.0`; preferred production line is Node 26 LTS; CI tests both. `sqlite.backup` is available in these lines and abstracts `sqlite3_backup_init/step/finish`; feature detection remains mandatory because class names changed (`Database`/`DatabaseSync` alias).
2. Production serving uses `worker` mode: bounded worker pool, default `min(4, availableParallelism)`, deterministic database-to-worker affinity while open. Open/use/checkpoint/backup/reconcile/close for one database execute on its owning worker.
3. Public worker APIs are promise/async-iteration APIs. Raw synchronous driver objects never cross threads. Explicit tenant context is serialized in worker messages; AsyncLocalStorage never propagates implicitly into workers.
4. `direct` mode is for tests, CLIs, low-concurrency embedding, and explicit opt-in. Arbitrary SQL in multi-tenant serving defaults to worker mode because execution time is unknowable.
5. Transaction-start lock acquisition uses asynchronous bounded retry rather than a synchronous event-loop-blocking busy handler.
6. Declarative pure-SQL transaction batches are preferred in worker mode. Callback transactions pin worker capacity, have a mandatory timeout, and forbid unrelated network/IO work while the transaction is held.
7. Worker scheduling must prevent one database's long operation from starving unrelated databases without bounds. Implementation must expose queue-depth/oldest-wait metrics and bounded overload behavior.
8. Worker errors use the canonical typed-error wire representation and are reconstructed by code on the main thread.

### 4.3 Go topology

1. Go exposes a `database/sql`-aligned integration surface using `modernc.org/sqlite` as the initial certified driver. Minimum Go version is `1.26`; CI tests the minimum and current stable Go. `mattn/go-sqlite3` is not supported until separately conformance-certified.
2. Initial per-tenant settings are `MaxOpenConns(1)` and `MaxIdleConns(1)`. Reconciliation and scratch `ATTACH` work pin a single `sql.Conn`-equivalent connection, not an abstract pool.
3. Cancellation uses context-first APIs. SQLite interruption is connection-scoped and race-sensitive; connection reuse after interruption is conformance-tested rather than assumed.
4. Driver DSN/pragma differences and error classification live behind the backend adapter. Raw driver handles never become the public tenant API.

---

## 5. Handle lifecycle and concurrency state machine

### 5.1 States and singleflight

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

### 5.2 Report types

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

### 5.3 Resource budget

Mandatory starting bounds, benchmark-validated before changing:

- maximum 128 open databases per instance;
- idle close after 5 minutes;
- 32 cached statements per open database, process-wide cap 2048;
- maximum write transaction duration 30 seconds;
- maximum read transaction/snapshot age 30 seconds;
- bounded global writer/reader connections and in-flight acquisitions.

Implementations derive final limits from memory/file-descriptor maximums, not averages. `cache_size` is per connection. Worst-case file descriptors, WAL shared-memory objects, backup destinations, and reconciliation scratch connections are included.

---

## 6. Pragmas, checkpointing, backup, and `VACUUM INTO`

### 6.1 Required defaults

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

### 6.2 Checkpoint ownership matrix

| Replication state | Passive checkpoint | `FULL`/`RESTART` | `TRUNCATE` |
|---|---|---|---|
| No external replication | Allowed on idle/maintenance | Controlled maintenance | Controlled offline operation after quiescence proof |
| Replication active | Replication-aware or disabled | Only through adapter coordination | Forbidden unless adapter releases read hold and proves barrier |
| Replication paused/detached | Allowed after adapter confirms release | Allowed after close/quiescence proof | Allowed only inside owned offline lifecycle operation |

Truncating checkpoints are never request-path work. A replication-active database is not “offline” merely because tenant application traffic is quiet.

### 6.3 Online Backup API artifact completion

A conforming backup operation:

1. is owner-scoped and holds a backup lease through driver finish/close;
2. writes to a staging destination that does not contain a live database;
3. uses the SQLite Online Backup API (`sqlite3_backup_init/step/finish` or driver equivalent);
4. maps step/restart/busy/errors to typed errors and supports cancellation/rate control where the driver exposes them;
5. closes/finalizes the destination successfully, ensures no uncontrolled sidecar is required, fsyncs file and directory, validates metadata, computes the artifact digest, and only then publishes atomically;
6. produces a raw SQLite main-database image payload for artifact kind `sqlite-database-image` before the canonical `tdba1` compression/encryption envelope;
7. treats mutations from other connections, including replication bookkeeping, as restart/correctness-relevant input rather than invisible noise.

### 6.4 `VACUUM INTO`

`VACUUM INTO` may produce compact artifacts when:

1. it runs as an owner-scoped lifecycle operation on the writer path, not as ordinary tenant SQL inside an application transaction;
2. output is a new empty staging path;
3. completion, validation, fsync, and atomic publish occur before use;
4. interrupted output is discarded/quarantined and never published;
5. operators understand that it does not alter the source, old WAL frames, backups, replicas, or quarantines;
6. internal `_tenant_db_*` and replication-owned objects are handled according to the artifact-purpose policy in §9.

`VacuumIntoReport` records output path, byte length, page count before/after where available, validation result, duration, and error code.

---

## 7. Litestream and replication control

### 7.1 Facts the implementation must respect

Current Litestream behavior includes `_litestream_seq` and `_litestream_lock`, long-running read state that pins WAL checkpoint progress, real writes to replication bookkeeping, and lock-acquisition writes that roll back. Therefore Litestream is an external writer/coordination actor, not a passive reader.

### 7.2 Integration rules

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

## 8. schema-reconciler execution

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
7. `_tenant_db_*` and `ReplicationAdapter.ownedObjects()` (such as `_litestream_*`) are excluded from both diffing and fingerprint calculation via `schema-reconciler` `v0.11.0`'s `Builder.filter` / `Builder.Filter(ObjectFilter)` per `SPEC.md` §12.3.

---

## 9. Provisioning, deletion, archive/export/restore

### 9.1 Provisioning

SQLite provisioning is asynchronous, idempotent, crash-recoverable, and globally bounded:

1. validate tenant identity, mode, placement/namespace, idempotency, and erasure/recreation rules;
2. persist `provisioning` tenant/operation metadata before side effects;
3. serialize same-tenant provisioning and use a provisioning lane separate from serving handles;
4. create directories/file set with restrictive permissions, initialize pinned pragmas and internal metadata before application content;
5. initialize through schema-reconciler or clone a validated golden template created by schema-reconciler when measurement justifies that optimization;
6. verify schema/metadata, fsync database and directories, create mandatory `PlacementRecord`, then publish `active` tenant/placement state;
7. crash recovery distinguishes missing metadata, missing file, partial/foreign file, initialized-but-unverified, and verified-but-inactive states.

### 9.2 SQLite DATABASE archive/export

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

### 9.3 SQLite QUERY archive/export

Copying the physical shard file for one tenant is forbidden because it contains other tenants. Required workflow:

1. require application `TenantDataInventory`;
2. suspend/block tenant writes or use a controlled consistent snapshot lane;
3. enumerate tenant-owned tables and foreign-key closure;
4. extract only rows for the tenant key into artifact kind `sqlite-logical-export` — either a new tenant-scoped SQLite database image or a `tdbtar1` deterministic POSIX ustar table bundle (`SPEC.md` §5.5), as declared in the manifest;
5. validate row counts/checksums and exclusion manifest;
6. never include other tenants' rows or unfiltered shared reference data without explicit legal/product approval.

### 9.4 Restore/unarchive

SQLite restore uses staging and never writes into a live path:

1. stop lifecycle/routing admission;
2. fence locally and, for failover, atomically advance ownership;
3. drain/close existing handles;
4. restore artifact into sibling staging file;
5. validate envelope, checksum, purpose, application ID, metadata, schema fingerprint/version, integrity level, and erasure tombstones;
6. apply restore-kind identity/epoch rules from `SPEC.md` §6.5. For identity-preserving restore kinds the artifact identity must match the target. For `archive-restore`/`export-import` allocating a new `DatabaseId` or tenant incarnation, transactionally rewrite `_tenant_db_identity` in the staging copy before publication; the source artifact remains immutable and lineage records the original artifact identity;
7. fsync, quarantine old file set when present, atomically publish within one filesystem, fsync directories;
8. reconcile schema before activation when the artifact is outside the compatibility window;
9. enroll replication only after activation.

### 9.5 Operational deletion and purge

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

### 9.6 Artifact and restore integrity levels

The `integrity level` referenced in §§9.2 and 9.4 selects one of three ordered checks on a staged SQLite image:

| Level | Content | Required use |
|---|---|---|
| `open` | File opens; `application_id`, `user_version`, and `_tenant_db_*` metadata validated | Always — on every artifact and restore validation. |
| `quick` | `PRAGMA quick_check` over the staged artifact | Required before activation for movement, failover, and archive/restore artifacts whose size permits the check inside the operation deadline. |
| `full` | `PRAGMA integrity_check` plus `foreign_key_check` | Offline or policy-controlled validation only; never per-open request-path work, and never implied merely because `quick` was skipped by deadline policy. |

Neither `quick` nor `full` runs on every lazy open: cold-start integrity evidence comes from metadata validation plus the checksum/manifest verified at artifact publication. An artifact or staged restore that fails its required level is quarantined or discarded, never activated. The applied level and any deadline-driven skip are recorded in the operation evidence.

---

## 10. Movement execution and crash recovery

SQLite implements the core movement state machine exactly as in `SPEC.md` §11. Engine-specific requirements:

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

## 11. GDPR/privacy execution for SQLite

The v1 posture is best-effort physical erasure, not cryptographic erasure. SQLite-specific rules follow `SPEC.md` §§6.6–6.7.

### 11.1 Whole-tenant erasure in DATABASE mode

1. mark erasure approved/`erasing`; stop routing/acquisition;
2. fence ownership/writes and drain/cancel/close;
3. coordinate replication pause/detach/purge;
4. after verified quiescence, purge active `.db`, `-wal`, `-shm` as one file set or move to time-bound erasure quarantine when the approved workflow requires evidence;
5. fsync affected directories;
6. purge cataloged artifacts, quarantines, object versions, incomplete staging/multipart state, and replica generations according to propagation entries;
7. record minimized evidence. Byte overwriting may be defense in depth but is not a strong guarantee on flash/CoW/journaling/snapshot storage.

### 11.2 Data-subject erasure inside one tenant database

1. use application privacy inventory/hooks to locate rows/keys/foreign-key closure;
2. delete/anonymize in controlled dependency-ordered transactions;
3. when logical removal from the active image is required, rebuild through `VACUUM INTO`, validate, and publish through fenced restore replacement;
4. checkpoint/truncate only under the replication-aware matrix;
5. purge old file set and all secondary copies.

`PRAGMA secure_delete=ON` may be enabled as future-write defense in depth but is not sufficient erasure.

### 11.3 Shared-file QUERY erasure

Rows are deleted/anonymized inventory-driven inside the shared shard. Freelists/WAL/backups/replicas can retain copies. Operators must choose documented finite retention plus periodic rebuild/replication-aware checkpointing, extraction to DATABASE before strong erasure, or a reduced best-effort posture. The implementation must not claim bit-level erasure merely because rows were deleted.

### 11.4 WAL/SHM cleanup

`-wal` can contain pre-deletion page images. `wal_checkpoint(TRUNCATE)` logically truncates but does not securely zero storage blocks and does not remove images already copied into the main file, freelist, backups, or replicas. Never zero/unlink sidecars while any owner/replication/backup actor may have them open. Verify quiescence first; then retain as time-bound quarantine or purge as one file set.

---

## 12. Local control-plane registry requirements

The local SQLite registry is a control-plane database, not a tenant database. It:

1. lives on the same machine's local storage, never a network filesystem;
2. uses WAL, `synchronous=FULL`, short serialized write transactions, bounded busy behavior, restrictive permissions, and its own registry schema version;
3. has canonical tables/indexes in the language bindings' shared schema migration, preserving cross-language compatibility;
4. implements multi-row CAS/commit transactions atomically;
5. is backed up/rebuilt as control-plane data with privacy classification;
6. never stores tenant row payloads.

---

## 13. SQLite conformance cases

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
