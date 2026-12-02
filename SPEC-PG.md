# tenant-db PostgreSQL Engine Specification

Status: **Draft 0.2.0**  
Date: 2026-12-02  
Normative with: `SPEC.md` Draft 0.2.0

This document is the authoritative PostgreSQL-specific contract for `tenant-db`. It refines `SPEC.md`; it never weakens core invariants.

---

## 1. Scope, version target, and independence

PostgreSQL 18 is the initial reference and conformance target. PostgreSQL 16/17 compatibility may be documented later only after explicit testing; PostgreSQL 14/15 are out of scope for a new runtime.

PostgreSQL data plane:

1. uses ordinary client/server connections from multiple application instances;
2. does not use SQLite `OwnershipStore`, placement resolution, ownership epochs, routing, forwarding, or file movement;
3. uses `TenantDirectory`/PostgreSQL control-plane tables for tenant lifecycle, schema versions, artifact/lifecycle enforcement, and privacy state;
4. never turns normal SQL into SQLite-style ownership checks. The lifecycle guard defined here is a PostgreSQL tenant-lifecycle enforcement mechanism, not ownership routing.

The full canonical `TenantDirectory` / `OwnershipStore` control-plane store SHOULD live in a separate control-plane database. By contrast, the database-local enforcement schema `tenantdb_control` (`tenant_lifecycle` and `tenant_schema_state`) MUST live inside the **tenant PostgreSQL database** as a dedicated schema with separate least-privilege roles, backup classification, and access policy so strict transaction admission executes inside the same transaction as tenant SQL.

Driver posture: the initial certified TypeScript driver is `postgres.js` (exact pinned version in `typescript/BINDING.md`); the initial certified Go driver is `pgx/v5` with `pgxpool`, bridging to `database/sql` only where schema-reconciler requires that SPI. Other drivers are supported only after separate conformance certification. Raw driver handles never become the public tenant API.

---

## 2. Tenant identity and lifecycle enforcement

### 2.1 Tenant key mapping

External `TenantId` remains the core opaque 1–64 character string. PostgreSQL row-level tenancy uses internal `TenantKey`, a lowercase canonical UUIDv7 generated at provisioning.

Canonical PostgreSQL QUERY tenant-owned tables carry:

```sql
tenant_id uuid NOT NULL
```

The value is `TenantKey`. Alternative physical key column names/types are application-specific extensions and are outside the default conformance profile. A tenant may be recreated only with a new `TenantKey`.

### 2.2 Lifecycle guard table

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

### 2.3 Strict transaction admission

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

## 3. QUERY mode: mandatory-by-default RLS

### 3.1 Canonical policy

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

### 3.2 RLS reconciliation verification

`schema-reconciler` v0.11.0 (both TypeScript and Go PostgreSQL dialects) already models and renders policies along with both `relrowsecurity` (`ENABLE/DISABLE ROW LEVEL SECURITY`) and `relforcerowsecurity` (`FORCE/NO FORCE ROW LEVEL SECURITY`), and serves as the desired-state authority for those objects. Independent of `schema-reconciler` dialect version, `tenant-db` MUST verify catalog state after reconciliation:

- `pg_class.relrowsecurity = true` for every tenant-owned table;
- `pg_class.relforcerowsecurity = true` for every tenant-owned table;
- required policy exists for `tenantdb_runtime` with both `USING` and `WITH CHECK` expressions;
- no missing tenant key index required by the data inventory.

If an older or custom dialect configuration does not render `FORCE ROW LEVEL SECURITY`, a migrator-owned enforcement step MUST apply it before verification. Drift fails activation/reconciliation with `MIGRATION_FAILED`.

---

## 4. Role and grant matrix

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

## 5. SCHEMA mode

### 5.1 Schema identity

PostgreSQL SCHEMA mode is namespace/lifecycle isolation under a shared runtime role, not a database-enforced privilege boundary.

`schemaName` is provisioned centrally as:

```text
"t_" + lowercase hex tenantKey without hyphens
```

This matches `^t_[0-9a-f]{32}$`, is 34 characters, is never derived from raw external tenant input, and is recorded in `TenantRecord.schemaName` and `tenantdb_control.tenant_lifecycle.schema_name`. Identifier quoting is centralized even with this strict grammar.

### 5.2 Runtime resolution

Every SCHEMA transaction executes on a pinned connection and sets a transaction-local path immediately after lifecycle admission:

```sql
SET LOCAL search_path = pg_catalog, "<validated_schema>";
```

A documented variant may append one controlled shared-reference schema after the tenant schema. `public` MUST NOT appear before application schemas and SHOULD NOT appear at all in tenant resolution paths. `pg_catalog` precedes application schemas to prevent object-shadowing attacks. Persistent client-side prepared-statement caching is disabled unless conformance proves correctness across schema switches.

Cross-schema foreign keys are forbidden except to explicitly versioned shared reference tables. Extensions, types, sequences, functions, large objects, and shared reference tables are first-class shared dependencies in reconciliation/export manifests.

---

## 6. Connection lifecycle, reset discipline, and poolers

### 6.1 Session contamination classes

A shared pool can leak session GUCs, `search_path`, role/session authorization, advisory locks, temporary tables, sequence `currval`, cursors, `LISTEN`, open/aborted transactions, SQL `PREPARE`, client-side statement caches, and driver-specific state. `DISCARD ALL` covers the full database session class but cannot run inside a transaction and is not meaningful as a client-side reset guarantee under transaction pooling.

### 6.2 Release modes

| Mode | Required behavior | permitted use |
|---|---|---|
| `strict` | rollback if needed; execute `DISCARD ALL` before release on a direct/session backend; optionally validate invariants | required default for arbitrary raw SQL |
| `controlled` | prove the public API is closed to session mutation; validate idle transaction state, tenant GUC absence, expected `search_path`, no temp objects, no session advisory locks, no cursors/listen/prepared state where detectable; violation discards/destroys connection | only for a genuinely closed tenant API/profile |
| `unsafe-no-reset` | no reset | explicit benchmark/trusted-workload opt-out, never default |

For arbitrary raw SQL, `controlled` is not proven merely because transactions are scoped: raw SQL can mutate session state. Therefore arbitrary raw SQL defaults to `strict` or connection destruction.

### 6.3 Pooler compatibility matrix

| API/profile | Direct PostgreSQL | PgBouncer session mode | PgBouncer transaction mode |
|---|---|---|---|
| Closed tenant API, transaction-local only | `strict` or `controlled` | `strict` or tested `controlled` | `controlled` only after conformance proof that the API cannot create session state |
| Arbitrary raw SQL | `strict` or destroy | `strict` or destroy | unsupported by default |
| Benchmark/trusted workload | `unsafe-no-reset` opt-out | `unsafe-no-reset` opt-out | `unsafe-no-reset` opt-out, non-default |

Client-side `DISCARD ALL` after commit is not guaranteed to reach the same server backend in transaction-pooling mode. Transaction pooling is therefore unsupported for arbitrary SQL unless a tested pooler-owned reset mechanism and closed workload are explicitly documented. In addition, `schema-reconciler` uses session-level `pg_advisory_lock(...)` for namespace locking; `tenantdb_migrator` reconciliation connections MUST connect directly to PostgreSQL or through session pooling and MUST NEVER run through PgBouncer transaction-pooling mode. Driver prepared-statement configuration belongs in bindings, but conformance outcomes are mandatory. For workloads with extreme tenant-size skew, `plan_cache_mode=force_custom_plan` or the driver-equivalent custom-plan setting MAY be enabled per pool as a benchmarked tuning measure; correctness never depends on it.

Required pool startup parameters include `statement_timeout`, `lock_timeout`, `idle_in_transaction_session_timeout`, `application_name`, and a controlled `search_path` where relevant. Values are deployment configuration, but startup validation must reject absence in production profiles.

---

## 7. Fleet connection budgeting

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

## 8. schema-reconciler integration

### 8.1 Units and ownership

| Mode | Schema unit | Owner/scheduler |
|---|---|---|
| PostgreSQL QUERY | singleton `postgres-query/<clusterDatabaseRef>` shared schema | dedicated migration worker/control job, not every app boot |
| PostgreSQL SCHEMA | one `postgres-schema/<schemaName>` per tenant schema | cluster-level fleet scheduler |

Initial provisioning reconciles synchronously before tenant activation. Routine fleet convergence is asynchronous and bounded. Lazy first-touch reconciliation is an explicit fallback, not the deploy path. `tenantdb_migrator` connections used with `schema-reconciler` MUST use direct PostgreSQL or session pooling (never transaction pooling) because `schema-reconciler` relies on session-level `pg_advisory_lock(...)`.

### 8.2 QUERY shared-schema migration

The shared schema has one row in `tenantdb_control.tenant_schema_state` (§8.3) keyed by `schema_unit_id = 'postgres-query/<clusterDatabaseRef>'` with `scope = 'postgres-query-shared'`, tracking target/applied/minimum versions, fingerprint, and migration state independent of individual tenants. Requirements:

1. only the migration worker reconciles it (claiming and locking via §8.3); application instances verify compatibility against `applied_version`/`minimum_tolerated_version` but do not stampede DDL at boot;
2. destructive/incompatible changes use expand/contract rollout unless an explicit maintenance window is approved;
3. migration connections use direct/session pooling (never transaction pooling) with migration-specific `lock_timeout`, `statement_timeout`, retry/backoff, and cancellation;
4. lock waits on hot tables are bounded and observable;
5. RLS verification in §3.2 runs before `current` is published.

### 8.3 Canonical schema-state table and SCHEMA fleet scheduler

Both `postgres-query-shared` (§8.2) and `postgres-schema` use one canonical control table mapping 1:1 to `SPEC.md` §5.11 `SchemaUnitRecord`:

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

### 8.4 Cluster-wide concurrency

“2–8 workers total” cannot be enforced by per-instance hope. One of the following is required:

1. a dedicated migration-worker deployment with fixed replica count and budgeted connections; or
2. a database-backed global semaphore table with fixed permit rows leased using `FOR UPDATE SKIP LOCKED`; or
3. an explicit operator-approved static allocation whose sum is within the global bound.

The default is a dedicated migration-worker deployment. Cluster-wide concurrency is conformance-tested with simultaneous application instance starts.

---

## 9. Archive, export, download, restore, and write quiescence

### 9.1 Terminology

Terminology follows `SPEC.md` §6.1: operator backup, operational archive, portability export/download, controlled restore, retention purge, and privacy erasure are distinct concepts and MUST NOT be conflated.

### 9.2 Write quiescence

PostgreSQL lifecycle operations use the strict lifecycle guard and transaction-level advisory locks, not SQLite ownership:

1. `tenantdb_control` starts a transaction with bounded `lock_timeout` and acquires the exclusive transaction-level advisory lock `SELECT pg_advisory_xact_lock($1::bigint)` using the tenant's canonical 64-bit lifecycle lock key (§2.3). This blocks new strict admissions and waits behind every in-flight `READ WRITE` and `READ ONLY` strict transaction;
2. if `lock_timeout` / drain deadline expires, the control plane identifies remaining backends holding the shared advisory lock via `pg_locks` (`locktype = 'advisory'`), cancels/terminates them using audited control privileges, and retries the exclusive lock;
3. inside the exclusively locked transaction, atomically update `tenantdb_control.tenant_lifecycle` (`state`, `record_version = record_version + 1`, `updated_at = now()`) with CAS on `record_version`, then `COMMIT`;
4. waiting and subsequent strict admissions observe the committed non-active state under `READ COMMITTED` and fail closed; zero pre-transition strict transactions remain in flight;
5. cached-relaxed profiles are invalid evidence for destructive/offboarding/privacy operations.

### 9.3 QUERY export/archive

PostgreSQL QUERY export uses artifact kind `postgres-copy-bundle`:

1. control role starts a `REPEATABLE READ READ ONLY` transaction;
2. records snapshot metadata, tenant key, schema version/fingerprint, inventory version, and export scope;
3. exports every included tenant-owned table using `COPY (SELECT ... WHERE tenant_id = $tenantKey ...) TO` in deterministic inventory order;
4. canonical v1 bundle uses the `tdbtar1` deterministic POSIX ustar profile (`SPEC.md` §5.5) containing `manifest.json` and one CSV member per table using documented COPY CSV settings. JSONL may be an additional explicitly versioned format later;
5. records row counts, per-member byte lengths/checksums, excluded tables/columns and reasons;
6. closes the snapshot only after streaming completion, validates totals, packages in `tdba1`, publishes atomically, and catalogs purpose/retention.

It never exports unfiltered shared tables.

### 9.4 SCHEMA export/archive

PostgreSQL SCHEMA export uses artifact kind `postgres-schema-dump`:

1. quiesce writes or declare a consistent dump mechanism appropriate to the operation;
2. run `pg_dump` in custom format for the exact validated schema using a pinned PostgreSQL 18-compatible tool adapter;
3. produce a shared-dependency manifest covering extensions, types, functions, sequences, reference tables, object ownership/privileges, and external dependencies not contained in the schema dump;
4. validate tool version, exit status, bytes/checksum, schema fingerprint/version, and manifest completeness;
5. package/catalog through `tdba1` with purpose and retention.

`pg_dump` output is an operational archive/migration artifact. It is not automatically the tenant-facing portability format; portability may use the QUERY-style table bundle extracted from the schema where appropriate.

### 9.5 Download

Download lifecycle is the core `DownloadGrant` contract. Control-plane export existence does not authorize download. Grants expire, audit access, revoke, and purge independently of archive retention.

### 9.6 Restore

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

## 10. GDPR/privacy operations

### 10.1 Erasure scopes

Tenant-level erasure and data-subject erasure are distinct. tenant-db provides tenant-level primitives and orchestration hooks; applications provide data-subject discovery/proportionality/inventory hooks. Shared-row erasure without `TenantDataInventory` fails `PRIVACY_INVENTORY_MISSING`.

### 10.2 QUERY erasure

1. validate/authorize request and transition `erasing` under the strict lifecycle guard;
2. optionally complete lawful export-before-erasure; never treat that export as indefinite retention;
3. delete/anonymize rows in inventory `eraseOrder`, respecting foreign-key dependencies, inside bounded control-role transactions; because `tenantdb_control` carries `BYPASSRLS`, every `DELETE`/`UPDATE` MUST include a parameterized `WHERE tenant_id = $1::uuid` predicate and verify expected-row-count / post-delete zero-residual bounds;
4. checkpoint progress per table so crash recovery is idempotent;
5. verify zero/expected residual rows according to scope;
6. propagate through artifacts, exports, download caches, control-plane projections, backups/PITR policy, replicas, logs/traces, and object storage;
7. transition `erased` only when online scoped deletion and suppression registration complete; immutable backup exceptions remain explicitly time-bound in propagation evidence.

### 10.3 SCHEMA erasure

After lifecycle quiescence, inventory verification, and retention/export gates, final physical removal may use `DROP SCHEMA <schema> CASCADE` through a privileged control executor. This is never a casual runtime API default. The drop is one propagation step; backup/PITR/artifact/tombstone propagation still follows the core matrix.

### 10.4 Backup/PITR restore suppression

Physical PostgreSQL backups, base backups, WAL archives, snapshots, and replicas are cluster-scoped. Selective tenant removal from them is generally impractical. Therefore:

1. retention windows must be finite, explicit, and privacy-classified;
2. erased-tenant tombstones remain until the oldest possibly containing backup/PITR generation expires plus safety margin;
3. cataloged tenant artifacts/exports matching erased tenant keys are hard-refused with `RESTORE_AFTER_ERASURE`;
4. any cluster/database PITR or backup restore enters privacy recovery mode before service opens. Tenant traffic remains closed until all relevant tombstones are replayed/re-erased through inventory-driven workflows or affected tenant restore is prohibited/filtered;
5. completion evidence distinguishes immediate online erasure from delayed immutable-backup expiry.

---

## 11. Observability and conformance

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
