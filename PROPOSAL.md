# Project: EpicQuest Tenant Database Runtime

> **Document status & map (reconciled 2026-12-02):** `SPEC.md`, `SPEC-SQLITE.md`, `SPEC-PG.md`, and `PLAN.md` (Draft 0.2.0) are the authoritative normative contracts and sequenced TypeScript-first/Go-parity implementation plan. This `PROPOSAL.md` is the architectural proposal and verified research baseline, reconciled to match those specifications; where fine-grained SPI/DDL details exist, the specification family is authoritative.

## Mission

Act as a Principal Database Architect, Senior Systems Engineer and Open-Source Library Maintainer.

Research, design and implement a reusable, production-grade, multi-tenant database runtime for EpicQuest Studios.

The library must have native TypeScript and Go implementations, support SQLite and PostgreSQL, and provide reliable tenant isolation, SQLite database lifecycle management and multi-instance tenant ownership.

**Critical instruction: Do not reinvent existing functionality without first investigating whether it already exists in GitHub.**

The goal is not to create the largest possible framework. The goal is to create the smallest reliable architecture that satisfies all requirements.

---

# 0. Verified research baseline (2026-12-02)

**This section replaces speculation with verified facts. A multi-expert review (SQLite, PostgreSQL, Go, TypeScript, distributed-systems architecture) inspected every repository named below against their live source code, plus the EpicQuest sibling projects, plus the actual deployment cluster. Their findings are incorporated throughout this document.**

## 0.1 Repository verification results

All repositories named in this proposal exist — none is hallucinated — but the original framing materially overestimated the maturity and fit of the four primary candidates. Verified facts:

| Repository | Exists / metadata | Verified assessment |
|---|---|---|
| `timwmillard/golite` | 0 stars, MIT, Go, created 2026-10-08, last push 2026-11-05 | Real implementation of the claimed local tenant-file lifecycle: lazy open, refcounted acquire/release (`Acquire(ctx,id)` → `(*sql.DB, release, error)`), migration on open, LRU/idle close of unpinned entries, delete-to-trash moving `.db`+`-wal`+`-shm` together with directory fsyncs (the best deletion pattern found in any candidate). **But:** the author's README explicitly says beta and "don't depend on it as a regular module — vendor it or fork it"; there is deliberately **no tenant registry** (the tenant id in the URL *is* the filename — single-process, single-node design, zero concept of distributed ownership); it uses CGO `mattn/go-sqlite3` with `SetMaxOpenConns(1)` per tenant (serializes reads as well as writes); and it is architecturally entangled with the River job queue. Pattern and code reference for vendoring/adaptation; **not a production dependency**. |
| `assetcorp/sirannon-db` | 11 stars, Apache-2.0, TypeScript, created 2026-02-28, actively developed (785 commits) | Exists and is much larger and more sophisticated than originally described — but **its architecture is the exact thing this proposal forbids**: it is a distributed SQLite *server* — remote SQL/registered-operations over HTTP/WebSocket, live queries, CDC, device sync, primary/replica replication of the *same* database, etcd-backed write authority. Its Go package is a generated network **client** to the TypeScript server, not a native Go engine. Its etcd coordination is undeliverable on the target cluster (§0.3). **However**, its TypeScript driver internals are the single best existing pattern source for the tenant-db TypeScript execution architecture: `node:sqlite` with a worker-thread writer, one writer + bounded rotating readers in `connection-pool.ts`, AsyncLocalStorage write-context tracking, statement caching, transaction nesting, declarative group-commit write batches, idle connection closing, WAL-capture backup design, spec-first multi-language discipline (`packages/spec`), and fault-injection CI. Dependency-hygiene warning: it requires `uWebSockets.js` installed from a GitHub release tag — a supply-chain smell tenant-db must not inherit. |
| `uRadical/sqliteproxy` | 0 stars, MIT, Go, created 2025-04-29, last push 2026-05-19 (stale) | Claims are technically accurate — in-process `database/sql`-compatible routing by org-id-in-context — but it is hobby-grade: ~7 substantive files, committed `.idea/` directory, committed `data/*.db` binaries in git, no WAL/foreign-key/busy-timeout defaults in DSN construction, default per-tenant `maxOpenConns` **unlimited**, the "global" cap counts handle objects rather than actual SQLite connections, eviction is interval-based rather than transaction-aware, and its `BeginTx` timeout wrapper cancels the transaction context when `BeginTx` returns — a correctness defect in exactly the area tenant-db cares most about. Reference for API shape only; nothing here needs to be a dependency. |
| `Actanonv/dbx` | 0 stars, MIT, Go, created 2025-09-19, last push 2026-09-23 | The strongest concurrency design of the small candidates: per-key singleflight open (double-checked locking), explicit `refs` pinning, LRU eviction only for `refs==0`, deletion deferred until references drain, physical closes outside the manager mutex, nested SAVEPOINT transactions with panic recovery, sensible SQLite DSN defaults (WAL, `synchronous=NORMAL`, busy timeout 5000, foreign keys on, `cache_size=-4096`). **But** it is bound to the Bun ORM (returns `*bun.DB`), v2 still directly requires both sqlite drivers in `go.mod` (sloppy hygiene), and its two genuinely interesting ideas already exist inside the organization (komisar implements SAVEPOINT nesting; the singleflight/refcount pattern is small enough to implement directly). Adapt the cache state-machine ideas; do not adopt the dependency. |
| `adamghill/dj-lite-tenant` | 31 stars, MIT (LICENSE file present, includes portion derived from django-sqlite-user-db), Python, created 2026-05-17 | Exists; its own README says "very experimental… not intended for production use." Architecturally notable for two reasons: it uses read-only `ATTACH` of a shared database for legitimate cross-database reads (evidence for the nuanced ATTACH rule in §7), and it advertises "cross-database joins work" — exactly the ATTACH emulation that must not be claimed as schema isolation. Deletion removes only the main database file, not `-wal`/`-shm` — the anti-pattern. Cautionary reference only. |
| `superfly/litefs` | ~4.9k stars, Apache-2.0, Go | Real FUSE-based SQLite replication (transaction-boundary interception, LTX files), but: README still self-labels beta; last substantive code commit 2025-01-09 with only chore/CI commits since — **effectively unmaintained**; leader election requires Consul (another stateful distributed system to operate) or static configuration; requires FUSE with kernel privileges (`/dev/fuse`, `CAP_SYS_ADMIN`) — a non-starter in locked-down Kubernetes. Its `docs/ARCHITECTURE.md` is required reading for its unusually honest treatment of TTL-lease failover windows and asynchronous-replication split-brain (TXID + rolling-checksum detection). Reuse the honesty, not the software. |
| `benbjohnson/litestream` | ~14.7k stars, Apache-2.0, Go, very active (v0.5.18, 2026-11) | Real, actively maintained streaming WAL replication/restore. **The correct answer for continuous per-file asynchronous DR/PITR on node-local storage** — per-file granularity exactly matches per-tenant-file layout. Note: application-level SQLite Online Backup API + object storage (`tdba1`) is the v1 reference movement transport; Litestream is optional out-of-band DR unless/until `ReplicationAdapter` passes Phase 5 conformance. Critical integration caveats: current Litestream creates `_litestream_seq` and `_litestream_lock` tables in the source database (handled via `schema-reconciler` `ObjectFilter` / `ownedObjects()`) and holds read state that can prevent full checkpointing (interacts with eviction/checkpoint design). Optional external integration, never a library dependency. |
| `rqlite/rqlite` | ~18k stars, MIT, Go, very active (v10.8.0) | Real Raft-backed distributed database service built on SQLite. It is a client/server distributed database — the opposite product shape from an embedded runtime. Correctly out of scope unless requirements change to consensus-replicated SQL-as-a-service. |
| `tursodatabase/turso` | ~25.4k stars, MIT, Rust, very active | Real SQLite-compatible Rust database engine. A possible future backend, not a drop-in SQLite replacement and not evidence for any current design decision. |

## 0.2 The corrected build-versus-reuse conclusion

The original premise — "several existing projects potentially implement substantial parts of this architecture" — is **false** as written. What actually exists:

1. Three tiny Go personal projects implement thin slices of the embedded-mode connection-cache problem — the *easiest* part of the system, and each with correctness defects in exactly the areas that matter (unbounded pools, eviction-during-transaction blindness, missing lifecycle machines).
2. One substantial TypeScript project (sirannon-db) implements a deliberately different architecture this proposal explicitly rejects, but contains the best available patterns for the TypeScript execution layer, connection topology, backup capture, spec process, and fault-injection testing.
3. The genuinely proven projects (Litestream, rqlite, LiteFS, Turso) solve adjacent problems.
4. **The organization's own schema-reconciler is the proven machinery for the hardest cross-cutting problem** — one language-neutral SPEC.md plus per-language BINDING.md plus executable TCK conformance suites across Java/TypeScript/Go. This process, not any tenant library, is what must be copied.

The pre-committed decision (to be verified, not re-litigated, in Phase 0):

- **Build the core runtime independently** as a small shared-spec implementation in both languages.
- **Extract patterns** from golite (deletion/trash lifecycle, refcounted acquisition), dbx (singleflight+refs cache state machine), sirannon-db (TS worker-writer architecture, one-writer-plus-reader-pool topology, backup capture, spec process, fault-injection CI).
- **Depend on nothing** among the candidates. The only external infrastructure dependency is optional: Litestream as a separately-deployed replication binary.
- **Copy the schema-reconciler SPEC+BINDING+TCK process** as the cross-language contract machinery.

Phase 0 verification steps that could overturn this: actually vendoring golite's tenant lifecycle and measuring the adaptation cost versus a clean implementation; confirming license compatibility of any copied fragment; documenting in an ADR whichever fragments are adapted with provenance.

## 0.3 The deployment target reality

The actual EpicQuest cluster (documented in the sibling `mgmt` repository) is nothing like a cloud-volume Kubernetes environment. These facts constrain every distributed design decision in this proposal:

- k0s, **single control-plane node, no HA** — a control-plane outage is a cluster outage; the control plane itself is an availability ceiling for any Kubernetes-API-backed coordination.
- Embedded etcd exists but is **not consumable by applications**: the etcd API is exposed only on localhost of the control-plane node, mTLS-restricted to control-plane components. Weakening that posture is a non-starter; operating a second etcd cluster contradicts the smallest-reliable-architecture goal.
- All persistent storage is **node-local rancher local-path** (deployed provisioner: v0.0.37): a PVC is pinned to whatever node its pod first landed on (`WaitForFirstConsumer` + PV node affinity). There is no detach, no reattach, no network filesystem. If a pod reschedules, the scheduler can only place it on the node that already has the bytes; if that node is down, the pod pends and the data is stranded.
- Ingress is Cloudflare Tunnel → Envoy Gateway with host-based HTTPRoutes only — no tenant-aware routing capability in the gateway.
- PostgreSQL already runs in-cluster and is operated by the organization.
- Object storage (rustfs) runs in-cluster and is already used for backups/media.
- The organization already operates distributed-coordination-via-PostgreSQL in production: llm0 implements concurrency leases as rows in an UNLOGGED table with TTL+renew; dir0 and komisar use `pg_advisory_xact_lock` for singleton work.
- A database-per-tenant provisioner already exists in production (`aegis/db-provisioner`) — evidence the need for per-tenant databases is real in at least one EpicQuest product.
- Multi-instance scheduling on this cluster does not increase availability (most workloads land on the same node); it is a CPU/write-parallelism scaling mechanism only.

**Every section of this proposal must be read against these facts. Where earlier drafts assumed cloud-volume semantics (detach/reattach, consumable etcd, HA control plane), this section corrects them.**

---

# 1. Product vision

Build a reusable tenant-aware database runtime.

SQLite is the architectural foundation. PostgreSQL is an additional supported database backend.

The runtime must support:

| Database | QUERY | SCHEMA | DATABASE |
|---|---|---|---|
| SQLite | YES | NO | YES |
| PostgreSQL | YES | YES | OUT OF INITIAL SCOPE |

### QUERY isolation

Multiple tenants share database tables. Rows are separated by a tenant identifier, normally `tenant_id`.

### SCHEMA isolation

Each tenant receives an independent PostgreSQL schema.

### DATABASE isolation

Each tenant receives a separate SQLite database file.

SQLite schema isolation is unsupported. Do not emulate PostgreSQL schemas using `ATTACH DATABASE` and claim equivalent isolation.

PostgreSQL database-per-tenant is outside the initial scope. (Rationale to document: PostgreSQL databases cannot share connection pools across databases, cross-database queries require foreign data wrappers, and operational cost per database is high; schema-per-tenant covers the legitimate isolation requirements at far lower cost.)

## Primary objectives

1. Strong tenant isolation.
2. SQLite database-per-tenant support.
3. SQLite shared-database tenant isolation.
4. TypeScript and Go implementations.
5. Multiple application instances with explicit SQLite database ownership.
6. Low-latency local SQL execution.
7. Bounded database and connection management.
8. Database provisioning and lifecycle management.
9. Integration with EpicQuest's existing schema reconciliation library.
10. PostgreSQL shared-table and schema isolation.
11. Reuse proven open-source implementations wherever practical — as redefined by §0.2: extract patterns, depend on nothing, copy the schema-reconciler process.
12. Independent reuse across multiple applications.

---

# 2. Existing projects: verified investigation results

The mandatory investigation of external projects has been performed and its results are recorded in §0.1. Phase 0 of the roadmap does not repeat it; it verifies the adaptation decisions and fills remaining gaps (precise license review of vendored fragments, benchmark baseline establishment).

What remains genuinely open and requires investigation during implementation:

1. Whether golite's deletion/trash lifecycle and refcounted acquisition can be vendored with less total cost than clean-room implementation of the same state machine — measure, don't assume.
2. Exact `node:sqlite` backup-API availability across the supported Node lines (feature-detection already exists in sirannon's driver — study it).
3. The precise WAL/checkpoint interaction between Litestream's read hold and the eviction/checkpoint design — needs a tested integration note, not assumptions.
4. Litestream capacity: how many databases per Litestream process before memory/fd/object-storage cost breaks the model — needs a capacity test before promising per-tenant replication at scale.

The following adjacent-technology assessments are now decided:

- **LiteFS**: rejected. Effectively unmaintained, requires Consul and FUSE kernel privileges, wrong layer (filesystem replication of the same databases, not independent tenant ownership). Read its `docs/ARCHITECTURE.md` for honest failover analysis.
- **Litestream**: adopted as the optional continuous-replication/DR integration (optional out-of-band DR unless/until `ReplicationAdapter` passes Phase 5 conformance; application-level SQLite Online Backup API + object storage `tdba1` is the v1 reference movement transport).
- **rqlite**: out of scope. It is a network database service — the opposite product shape.
- **Turso**: future-experimental only; no current design decisions may depend on it.

Multi-tenancy references (Hibernate, TenancyJS, Azure) remain useful background reading for tenant-context and shard-directory abstractions but no longer gate any decision.

---

# 3. Build-versus-reuse analysis (pre-committed)

The comparison matrix is resolved as follows:

| Capability | golite | sirannon-db | sqliteproxy | tenant-db decision |
|---|---|---|---|---|
| SQLite per tenant | yes (beta, single-node) | yes (via server) | partial (defects) | Required — implement |
| Shared SQLite DB | no | yes | yes | Required — implement |
| Bounded handles | soft cap only | yes | broken (unlimited) | Required — implement |
| Lazy opening | yes | yes | yes | Required — implement |
| Transaction-aware eviction | partial (refcounts) | yes | no | Required — implement, hardest correctness property |
| TypeScript runtime | no | yes (server) | no | Required — implement |
| Native Go runtime | yes | **no** (network client) | yes | Required — implement |
| PostgreSQL query | no | no | no | Required — implement |
| PostgreSQL schema | no | no | no | Required — implement |
| Multi-instance ownership | no | yes (etcd, wrong model) | no | Required — implement (Phase 4, gated) |
| Tenant-to-shard routing | no | n/a | in-process only | Required — implement (Phase 4, gated) |
| Ownership fencing | no | yes (etcd terms) | no | Required — implement per §7.1/§8a |

**Required decision per component (decided, not open):**

1. golite — **extract/adapt patterns** (deletion lifecycle, refcount acquisition). Verify license provenance when vendoring any fragment.
2. sirannon-db — **study and extract patterns only** (TS worker architecture, pool topology, backup capture, spec process, fault-injection CI). Never a dependency; never its architecture.
3. sqliteproxy — **reference only** for API shape; its correctness defects are anti-patterns to avoid.
4. dbx — **extract the cache state-machine ideas**; the Bun coupling makes direct reuse wrong.
5. dj-lite-tenant — **cautionary reference only**.
6. Litestream — **optional external integration** for DR/PITR and copy transport.
7. schema-reconciler — **direct dependency** (already organizational infrastructure) plus process template.
8. Everything else — **reimplement independently** per the shared specification.

Create during Phase 0:

`docs/research/existing-projects.md` — verification of the §0.1 facts with links and commit pins.

`docs/research/build-vs-reuse.md` — the ADR-form record of the §0.2/§3 decisions.

`docs/research/dependency-evaluation.md` — license review of every direct and transitive dependency of the actual implementation (not the rejected candidates).

---

# 4. Existing EpicQuest repositories

## schema-reconciler

https://github.com/EpicQuest-Studios/schema-reconciler (local: sibling project)

The integration target. Verified facts that shape the integration:

- One language-neutral `SPEC.md` (versioned, currently 0.x draft) plus per-language `BINDING.md` normative mappings, plus executable TCK conformance suites (`DialectConformanceTest`, scenario IDs C-01…C-67+) in Java, TypeScript and Go. **This SPEC+BINDING+TCK structure is the proven organizational machinery tenant-db copies for its own cross-language contract.**
- TypeScript implementation uses built-in `node:sqlite` with **zero third-party runtime dependencies**; PostgreSQL tests use `pg` as a test-only devDep.
- Go implementation uses the standard `database/sql` surface with a caller-supplied driver; `pgx` and `modernc.org/sqlite` are test-only dependencies. Its Go SQLite adapter deliberately avoids `database/sql`'s deferred transaction behavior for reconciliation.
- SQLite reconciliation locks with `BEGIN IMMEDIATE`; PostgreSQL reconciliation uses a namespace advisory lock. Scratch-namespace replay uses `ATTACH DATABASE ':memory:'` on SQLite.
- Its TypeScript SQLite dialect deliberately sets `busy_timeout=0` and polls `BEGIN IMMEDIATE` asynchronously — because a synchronous busy handler on the event loop would block the very thread that must release the competing in-process transaction. tenant-db's TypeScript execution design must respect the same constraint.
- It runtime-gates SQLite version features (3.53/3.54) — relevant because TypeScript and Go drivers may embed different SQLite versions.

Integration requirements:

- The new library integrates with schema-reconciler through a clear lifecycle API. Do not duplicate its functionality.
- For SQLite database-per-tenant, reconcile each tenant database independently. For SQLite QUERY, reconcile the shared/shard database. For PostgreSQL SCHEMA, reconcile the correct tenant schema.
- Reconciliation is an owner-scoped lifecycle operation participating in the same lease/pin discipline as tenant traffic (§10). In TypeScript worker mode it must run inside the worker that owns the database or through a worker-remoted adapter — a `DatabaseSync` object never crosses thread boundaries.
- schema-reconciler must not treat replication-owned objects (e.g. Litestream's `_litestream_seq` and `_litestream_lock`) or `_tenant_db_*` metadata as drift. Verified in `schema-reconciler` `v0.11.0`: `Builder.filter` (TypeScript) and `Builder.Filter(ObjectFilter)` (Go) already exclude filtered objects from both diffing and fingerprint computation; wire them using `ReplicationAdapter.ownedObjects()`.

## Komisar

https://github.com/EpicQuest-Studios/komisar (local: sibling project)

The named first consumer. Verified facts:

- `packages/db` uses built-in `node:sqlite` for SQLite and postgres.js for PostgreSQL 18 — other drivers are forbidden by project rule. This is the organizational TypeScript driver standard, and tenant-db follows it.
- Schema convergence at boot uses schema-reconciler on both backends; `PostgresJsDataSource` and `NonClosingSqliteDataSource` adapters are exported from `@komisar/db` and are directly reusable reference implementations.
- Top-level SQLite transactions are serialized on the shared `DatabaseSync` connection; nested transactions use SAVEPOINTs. The AsyncLocalStorage transaction-depth pattern and the hard-won detail that `ROLLBACK TO SAVEPOINT` does not end a transaction both transfer into tenant-db's transaction contract.
- `infra/docker/docker-compose.multipod.yml` is a working multi-instance PostgreSQL reference deployment.
- Single-tenant today: one tenant per deployment. The tenant-db integration plan must show adoption without rewriting business logic.

## Other organizational evidence

- **llm0** (Go service): `pgx/v5` + `pgxpool` for application access, `stdlib.OpenDBFromPool` bridge only at the reconciliation boundary, nested pgx transactions as savepoints, distributed concurrency leases as PostgreSQL rows with TTL+renew, per-test database isolation (`llm0_t_<uuid>`), verification standard `go build ./... && go vet ./... && go test -race -count=1 ./...`. This is the Go service-shape precedent.
- **dir0** (TypeScript/SvelteKit production platform): shared-database row isolation (`brand_id` scoping) with composite `(brand_id, id)` foreign keys enforcing isolation *relationally* across ~70k-listing brands, postgres.js pool with production startup parameters (`statement_timeout: 15000`, `lock_timeout: 5000`, `idle_in_transaction_session_timeout: 30000`), non-superuser extension management, `pg_advisory_xact_lock` concurrency discipline, automatic Testcontainers PostgreSQL 18 with a hard non-local-database test guard. This is the PostgreSQL operational precedent.
- Neither dir0 nor llm0 uses PostgreSQL RLS in production — both enforce tenancy in application SQL (dir0 additionally through composite-FK relational enforcement). RLS in tenant-db is therefore positioned as defense-in-depth enforcement beneath application scoping, not as a replacement for it.
- Neither existing system needed database-per-tenant; both chose shared-database isolation and chose well. `aegis/db-provisioner` is the counter-example proving per-tenant databases are a real organizational need.

---

# 5. Architecture and product requirements

Design the system around these independent concerns:

1. Tenant identity and context.
2. Data isolation.
3. Database lifecycle.
4. Database placement.
5. Database ownership.
6. Application request routing.

Do not combine all of them into one abstraction.

SQLite is the primary architectural concern.

PostgreSQL is a supported backend, not the architecture that defines the library.

---

# 6. Isolation modes

Support:

| Database | QUERY | SCHEMA | DATABASE |
|---|---|---|---|
| SQLite | YES | NO | YES |
| PostgreSQL | YES | YES | NO initially |

### SQLite QUERY

Multiple tenants use shared tables distinguished by `tenant_id`.

The SQLite file may represent a shard containing multiple tenants.

One application instance owns the file.

### SQLite DATABASE

Each tenant receives its own database file.

```text
/data/tenant-db/sqlite/shards/17/
    018f-example-database-id-a.db
    018f-example-database-id-b.db
```

Paths use internally generated safe database IDs, never raw tenant IDs.

An application instance may own multiple files.

Each file has exactly one active owner instance.

### PostgreSQL QUERY

Multiple tenants share tables using tenant identifiers.

Tenant predicates are enforced by Row Level Security with transaction-scoped tenant context as the database-level boundary (§15), with application-side scoping as defense in depth.

### PostgreSQL SCHEMA

Each tenant has a separate schema.

Schema lifecycle, safe search-path configuration, connection pooling discipline and reconciliation are specified in §15.

Do not implement PostgreSQL DATABASE isolation in the initial release.

## 6.1 The raw-SQL security boundary per mode

Tenant isolation modes define the database enforcement boundary, not merely the intended application convention:

- **SQLite QUERY isolation cannot expose unrestricted raw SQL as a safe tenant boundary**, because SQLite has no row-level security and no TypeScript/Go wrapper can prove that arbitrary SQL strings carry correct tenant predicates (SQL parsing/rewriting is a large security-sensitive problem this project explicitly rejects). SQLite QUERY mode must expose tenant-scoped data-access methods or a constrained query builder that applies tenant predicates. Arbitrary raw SQL in SQLite QUERY mode is privileged trusted SQL and must be explicitly named as such in the API and the conformance suite.
- **PostgreSQL QUERY isolation** can expose raw SQL more safely because RLS is database-enforced — but only with the complete discipline of §15 (forced RLS, transaction-local context, correct role model). Application-side predicates remain as defense in depth.
- **SCHEMA isolation** (PostgreSQL) is namespace/lifecycle isolation under the initial shared-role design, not a database-enforced privilege boundary. It still requires provisioned/validated/quoted schema identifiers and correct transaction-local search-path scoping.
- **DATABASE isolation** (SQLite) is the strongest boundary — separate files — which is why raw SQL is safe within a tenant database: the file itself is the isolation unit.

## 6.2 Choosing an isolation mode

Both existing EpicQuest production systems chose shared-database isolation and chose well; database-per-tenant is not the default answer. Decision guidance:

| Choose | When |
|---|---|
| QUERY (shared tables) | **Default.** Cross-tenant queries/analytics matter; tenant count high but per-tenant data small; operational simplicity prized; encryption separation achievable at column/envelope level (llm0's pattern). |
| SCHEMA (PostgreSQL only) | Tenants need divergent schema evolution or tenant-controlled DDL; per-tenant restore is rare; logical separation wanted with shared pool/backup infrastructure. The middle ground. |
| DATABASE (SQLite files) | Any hard trigger: (1) per-tenant file-scoped archive/export/offboarding and bounded best-effort physical erasure (recognizing WAL, quarantine, backup/replica, and control-plane propagation per `SPEC.md` §§6.6–6.7); (2) future readiness for per-tenant active-database encryption (out of v1 scope); (3) per-tenant restore granularity without affecting others; (4) write-throughput isolation — SQLite's one-writer-per-file means N files = N parallel write lanes, the one case where database-per-tenant is a *performance* feature rather than a cost; (5) tenant mobility — moving exactly one tenant's data across infrastructure as a self-contained artifact; (6) data-residency requirements per tenant. |
| Anti-triggers — do NOT choose DATABASE | "It feels cleaner"; isolation aesthetics; fear of row-leak bugs — composite-FK enforcement plus optional RLS address these at a fraction of the operational cost. Every migration multiplies by tenant count; backup/restore is per-file; handle bounds become a real constraint; cross-tenant queries become fan-out-and-merge; per-file overhead dominates small tenants. |

---

# 7. SQLite ownership and multi-instance architecture

This is a central requirement.

**Each SQLite database file is managed by exactly one active owner instance.**

The instance that owns the database runs the SQLite database manager and performs local operations.

One instance can own many tenant database files.

```text
                     Application traffic
                            |
                            v
                    Tenant-aware router
                            |
                +-----------+-----------+
                |                       |
                v                       v
           Instance A               Instance B
                |                       |
         SQLite Manager          SQLite Manager
                |                       |
            tenant-a.db             tenant-c.db
            tenant-b.db             tenant-d.db
            tenant-e.db             tenant-f.db
```

The application must be able to scale horizontally.

The runtime must route operations to the owning instance.

## Performance requirement

Do not build a remote SQL protocol that sends individual SQL statements to another instance. This decision is confirmed. The order-of-magnitude reasoning is an engineering estimate to validate, not a published tenant-db benchmark: in-process SQLite point queries are expected to be microsecond-scale, while even an in-cluster network hop commonly adds tenths of a millisecond or more — large per-query latency inflation multiplied by queries-per-request. A system that accepts per-query network cost has reinvented a strictly worse PostgreSQL wire protocol (PostgreSQL already is the battle-tested network SQL server, with concurrency SQLite will never have). rqlite exists for those who want Raft-replicated SQLite-as-a-service; sirannon-db pays this cost for device-sync/offline-first — a different product.

Prefer:

1. Tenant resolution.
2. Owner resolution.
3. Complete tenant request routing.
4. Local application execution.
5. Local SQLite operations.
6. Response.

Resolve the owner once per request.

SQLite must execute on the instance that owns its database file.

Do not introduce per-query network round-trips.

Do not access a shared WAL database across machines through a network filesystem. Sharpened rule: WAL requires all processes using a database to be on the same host because the wal-index is shared memory — SQLite explicitly does not work over a network filesystem, and network filesystem locking/cache-coherence failure modes can corrupt databases. **Same-node co-mounting by multiple application instances is also prohibited**, even though POSIX locking may prevent physical corruption: it violates exactly-one-owner semantics and makes checkpointing, deletion, schema reconciliation, and fencing racing control planes. The prohibition is an ownership prohibition, not merely a network-filesystem prohibition.

Do not use distributed locks for normal SQLite writes.

Use distributed coordination for ownership changes only.

## 7.1 The ownership model (decided)

**Ownership is long-lived and epoch-versioned, not lease-TTL-based.** Loss of contact with the coordination registry never rescinds ownership; only a successful compare-and-swap transfer in the registry rescinds it. TTL leases are prohibited for ownership: they amplify a control-plane outage into a data-plane outage (if owners stop serving on expiry) or fail to prevent the split-brain they exist to prevent (if owners keep serving with expired leases), while never enforcing correctness anyway, because a paused or partitioned lease-holder can write regardless. Failure detection only *initiates* transfer; it never *is* the transfer.

Correctness comes primarily from single-copy storage plus the §8a copy/transfer protocol. The explicitly-named layers are:

1. **Single-copy storage.** A SQLite database file exists on exactly one node's disk. Two instances cannot diverge what they cannot both reach. All design decisions must preserve single-copy-ness; every operation that creates a second copy (tenant movement, restore-based failover) is a correctness-critical control-plane operation following the protocol in §8a.
2. **SQLite's own file locking** plus single-writer open discipline in the owning process: one write connection per file, serialized. This protects the local file format; it is not distributed ownership fencing.
3. **Epoch validation at ownership boundaries:** activation, reconciliation, backup/copy creation, deletion/restore and every movement step validate against current placement state. Per-write validation against the registry is NOT required in v1 (it would add a network round-trip to every write, defeating locality) — justified by single-copy topology, owner participation in movement, generation-scoped handles and validation at ownership boundaries. The validation dial is documented for future hardening.
4. **Optional single-mount/storage enforcement where the platform supports it** (`ReadWriteOncePod` in Kubernetes, correct local exclusive-lock adapters, orchestrator mount constraints). Note: rancher local-path-provisioner only gained RWOP support in recent versions — the deployed provisioner version must be verified before relying on it. Access modes do not enforce write protection post-mount regardless; this is hardening, never the sole correctness mechanism.

## 7.2 Routing (library boundary made honest)

**The library provides primitives, not the mechanism**: tenant/owner resolution with epoch-versioned caching, forwarding middleware/handler helpers, owner-side validation, and error semantics (`OWNER_MOVED`/`OWNER_FENCED`/`STALE_EPOCH` carrying the current epoch). How traffic reaches any application instance, authentication propagation, and TLS are application/deployment concerns outside the library's scope.

Direct ingress routing is **deleted** as a library concern: the actual ingress (Cloudflare Tunnel → Envoy Gateway) is host-based only, Envoy has no tenant-registry lookup, and building a control-plane-integrated xDS extension gateway is a distributed-systems project of its own.

Default routing: **whole-request forwarding**. Any instance accepts the request, resolves placement (cached, epoch-versioned), and either executes locally (owner) or forwards the entire request to the owner. Constraints:

- Forwarded requests carry a forwarding header; an owner never re-forwards. Forwarding happens at most once — this makes misdirected-forwarding loops impossible by construction.
- What proves to the owner instance that a forwarding instance authenticated this tenant is part of the threat model (§11): internal request signing or mTLS, because after forwarding the owner is the enforcement point.
- The forwarding decision and the authorization decision must use the *same* authenticated tenant id, not independently derived values.
- Cheap optimizations that do not affect correctness are permitted: per-shard static ingress preferences (shards are few and stable), client-side routing in first-party SDKs. Forwarding remains the correctness backstop.

**Non-HTTP workloads cannot be forwarded.** Batch jobs, background workers, cron tasks and streaming consumers must follow ownership: per-tenant background work executes on the owner instance, or re-resolves ownership per unit of work and fails hard on epoch mismatch. Cross-tenant operations are control-plane/aggregator operations, never owner-local; a single request may execute against exactly one tenant's database.

---

# 8. Tenant registry and shard directory

Introduce durable tenant placement metadata (generated safe `database_id`, integer `shard_id`, never raw tenant IDs in paths):

```text
tenant_id | isolation | database_id      | shard_id
----------|-----------|------------------|---------
tenant-a  | DATABASE  | dbt-0193a1b2...  | 17
tenant-b  | DATABASE  | dbt-0193a1c9...  | 17
tenant-c  | DATABASE  | dbt-0193a1f0...  | 42
```

Placement ownership (`PlacementRecord` is the sole serving authority for every activated SQLite movement unit; `ShardAssignment` holds default provisioning/redistribution intent only):

```text
database_id     | shard_id | owner_instance | owner_epoch
----------------|----------|----------------|------------
dbt-0193a1b2... | 17       | instance-a     | 12
dbt-0193a1c9... | 17       | instance-a     | 9
dbt-0193a1f0... | 42       | instance-b     | 7
```

## 8.1 Two-level placement (decided)

Do not simply hash a tenant ID modulo instance count. The mandatory design is two-level placement:

- **tenant → virtual shard** is a FIXED function: `hash(tenant_id) mod V`, where V is a power of two chosen at first provisioning (default **1024**, valid range 256–4096) and never changed afterwards. The hash function is part of the immutable placement namespace and is fixed as SHA-256 over the UTF-8 tenant ID, interpreting the first 8 digest bytes as an unsigned big-endian integer before modulo V. V must exceed any realistic future instance count by an order of magnitude, because changing V requires rehashing every tenant — a full-stop migration.
- **virtual shard → owner instance** is an explicit, epoch-versioned assignment table (`ShardAssignment`) used as default provisioning/redistribution intent, while per-unit `PlacementRecord` is the sole serving authority and carries the single monotonic `OwnerEpoch` namespace (eliminating competing shard/override epoch namespaces). A replica-count change never reassigns anything by itself.

Physical layout is per isolation mode and must be specified per deployment:

- In DATABASE mode a virtual shard is a logical bucket of per-tenant files. Automatic redistribution normally moves complete virtual-shard groups, while the physical copy/close/switch unit inside that operation is one tenant file (`PlacementRecord`). Hot-tenant movement is an explicit operator/policy move of that `PlacementRecord`, never an accidental result of scaling.
- In QUERY mode a group of `G` virtual shards (`default G = 16`, power of two 1–64) maps deterministically to one physical SQLite file `sq-{physicalShardIndex}`; all `G` shards in the group share one owner and move together atomically as one `PlacementRecord` / `G`-shard movement batch; individual hot tenants require extraction into DATABASE mode as a separate lifecycle operation, never row-copy rebalancing.

Placement-cache invalidation: every placement record carries a monotonically increasing epoch; routers cache with a short TTL *and* treat owner-returned `OWNER_FENCED`/`STALE_EPOCH`/`OWNER_MOVED` errors as invalidation signals carrying the new epoch. Bounded staleness, no watch infrastructure needed at this scale.

## 8.2 The coordination registry (decided)

The coordination registry is a narrow SPI (working name `OwnershipStore`):

```text
readPlacement(tenant|shard) → {owner, ownerEpoch, state, recordVersion}
compareAndSwap(shard, expectedRecordVersion, transition) → boolean
writeMovementState(movementUnit, state, expectedRecordVersion) — movement protocol support
```

No watch requirement: polling plus error-driven invalidation suffices.

Reference implementations:

1. **Embedded/static** — single-instance mode: in-process or static assignment, no external coordination. The default for small deployments and the v1 embedded runtime.
2. **Same-machine SQLite control-plane registry** — the portable implementation for multiple application processes on one machine. It is a small local control-plane store using short serialized write transactions, not a tenant database and never a network-filesystem file.
3. **PostgreSQL** — a small schema with CAS via `UPDATE ... WHERE record_version = N` and monotonically increasing record versions; ownership-transfer transitions increment `owner_epoch` in the same transaction. This is the multi-machine production reference: PostgreSQL already exists in EpicQuest infrastructure, the organization operates this exact pattern in production today (advisory locks in dir0/komisar; row-based TTL leases in llm0), and transactional CAS semantics are trivially correct. The registry database is control-plane data and must be access-controlled separately from tenant data-plane access.
4. **Kubernetes CRD-based** — optional, for Kubernetes-native consumers: a namespaced custom resource per shard-group, CAS via `resourceVersion`. Kubernetes Lease objects may be used for liveness hints only, never as fencing proof — client-go's own documentation is explicit that lease election does not guarantee mutual exclusion, and a partitioned or GC-paused holder keeps writing. Note the availability ceiling: on the target cluster the control plane is a single node.

**etcd is explicitly rejected**: the target cluster's embedded etcd is not consumable by applications (localhost-only, control-plane mTLS), and operating a second etcd cluster contradicts the smallest-reliable-architecture goal. External etcd may be added later as a community SPI implementation.

Registry metadata must be serializable in a language-neutral schema (part of the shared cross-language contracts): JSON field names, epochs as int64, timestamp format, state enumeration. The TCK asserts byte-compatible serialization in both languages.

The registry itself is the highest-value target in the system — whoever can write placement records can redirect every tenant. Registry write access control is part of the threat model (§11). The registry's own disaster recovery must be specified: if the registry database is lost, ownership/placement must be reconstructable from the live instances' actual state — a rebuild/scrape protocol is required.

## 8a. Tenant movement and copy-based operations

Every operation that creates a second copy of tenant data (tenant movement, restore-based failover, copy-based rebalancing) follows this protocol. It is correct by construction rather than by lease timing. The protocol applies to one movement unit: one tenant database file in DATABASE mode or one physical shard file in QUERY mode. A virtual-shard redistribution is a persisted batch of such unit movements plus a final shard-assignment update; changing assignment metadata alone never activates the target because the bytes may not exist there.

```text
1. INITIATE:   CAS placement(movement unit) → state=MOVING_OUT, epoch frozen, target
               recorded. Requires source-owner participation OR verified-source-death.
               If the source is unreachable and not verified dead: BLOCK.
2. PREPARE:    source participates; schema changes are frozen and movement lease
               accounting begins. Writes may continue during the initial copy.
3. COPY:       consistent snapshot via the SQLite online backup API (never a file
               copy of a live WAL) — staged through object storage by default,
               reusing the backup pipeline as the single copy mechanism rather
               than building a second transport.
4. VERIFY:     target runs integrity verification + schema-fingerprint comparison;
               mismatch → abort, source remains/resumes ACTIVE with same epoch.
5. FINAL QUIESCE / COMPLETE POST-FREEZE COPY: source durably freezes writes, drains/cancels
               in-flight leases within a bounded deadline, clears any replication barrier, and produces
               a complete post-freeze Online Backup API artifact (`complete-post-freeze`, the sole
               activation artifact); target validates and stages it.
6. SWITCHOVER: CAS placement(movement unit) → owner=target, epoch+1, state=ACTIVE.
               This single atomic write is the commit point of the movement.
7. SERVE:      target opens and serves; routers learn via TTL or `OWNER_MOVED`/`STALE_EPOCH`
               invalidation carrying the new epoch.
8. QUARANTINE: source renames files aside (trash/quarantine pattern) for a grace
               period — never hard-deletes immediately. This is also the rollback
               path if steps 6/7 misbehave.
```

Crash recovery: any state other than ACTIVE is resumable or abortable by a controller reading the registry — partial movement is a first-class state, not corruption. In-flight requests during switchover complete within the drain window or fail with retryable `OWNER_MOVED` carrying the new placement epoch.

Worst case the protocol must and does answer: movement of tenant T from instance A to instance B begins; a network partition separates A from the registry but not B. Because step 6 requires either A's verifiable participation or verified death, B cannot complete the switchover while A is alive-but-partitioned — no two ACTIVE copies ever exist.

**Automatic failover decision:** failure DETECTION is automatic and alerts; the transfer DECISION for copy-based failover is operator-initiated (or policy-gated with explicit acknowledgement of bounded data loss) in the initial releases. Rationale: on node-local storage, failing over a node-unreachable shard means restoring a copy elsewhere while the original may be alive-but-partitioned — no automatic mechanism can distinguish these, and getting it wrong diverges two copies irreconcilably. Cheap failover (process/instance restart on the same machine and storage attachment; in Kubernetes, pod restart/reschedule **on the same node**, where the bytes already are) IS automatic: it is a reopen, not a transfer. It still performs normal epoch/storage/metadata validation on activation; single-mount mechanisms are optional hardening, not a required fencing primitive.

## Architectural compromise: Local persistent storage, single-owner SQLite and portable deployment

**Decision.** tenant-db is a portable embedded runtime, not a Kubernetes operator and not a distributed database. SQLite tenant databases live on persistent storage local to the machine hosting their active application instance. Each tenant database has exactly one active writer-owning instance at a time; one instance may own many tenant databases; many instances may independently own disjoint sets of tenant databases. Requests are routed or forwarded as whole application requests to the current owner, where SQL executes locally. The system deliberately trades transparent multi-node access to the same database file for predictable local SQLite latency, simple reasoning about integrity, and a small implementation. It does **not** trade away portable ownership: placement, ownership transfer, draining, checkpointing, safe closure, transfer/restore, fencing and recovery are core architecture and must work without Kubernetes.

This section summarizes the architectural compromise codified normatively in `SPEC.md` (§1.2, §§10–13). **Application instance** is the general term for a process, container, pod, VM service, or host service with a stable instance identity and storage attachment. A Kubernetes pod is one example, not the unit of the core architecture.

### A. The compromise, stated honestly

1. **Local persistent storage is the primary storage model.** Tenant database files are stored on disks/filesystems local to the machine that runs the owner. This is the only way to preserve normal SQLite WAL behavior and predictable latency. SQLite's own documentation states that all processes using a WAL database must be on the same host because the wal-index is shared memory, and that WAL does not work over a network filesystem. SQLite also warns that network-filesystem locking and sync semantics can corrupt databases. Therefore NFS/SMB/CIFS-style network shares are not supported for active tenant WAL databases.
2. **Single-owner ownership is an ownership rule, not merely a filesystem rule.** Even when two processes or pods on one machine technically could open the same local SQLite file, tenant-db forbids concurrent ownership because checkpointing, reconciliation, backup, deletion and fencing would become racing control planes.
3. **There is no transparent storage failover.** A local disk or local persistent volume does not follow an application instance to another machine. Ownership reassignment is only metadata; it never moves bytes. Before a new owner becomes active, the database must either be handed off in place after verified closure on the same machine/storage attachment, copied through the movement protocol, or restored from a backup/replica.
4. **Availability is explicit, not magical.** Process restart on the same machine/storage attachment is cheap and can be automatic. Machine loss means the affected tenant databases are unavailable until the machine returns or an operator/policy-approved restore-based failover completes. Continuous replication such as Litestream can reduce data loss but remains asynchronous and does not make unsafe automatic failover correct.
5. **Scaling is horizontal across independent files.** Multiple instances increase capacity because different tenant files have independent SQLite writers. This is a parallelism and operational distribution mechanism. It is not synchronous replication, consensus, or transparent high availability.
6. **PostgreSQL is unaffected.** PostgreSQL remains a normal client/server database. Multiple application instances connect to it directly within a connection budget; it does not use SQLite ownership, forwarding, or shard-local storage semantics.

The intentional non-goals remain: no network filesystem for active SQLite WAL databases, no concurrent ownership of one SQLite database, no remote SQL protocol for individual queries, no mandatory distributed replication/consensus engine, and no mandatory Kubernetes dependency.

### B. Core architecture versus deployment integrations

The core library owns the portable control-plane and data-plane semantics. Deployment integrations only supply environment-specific facts and mechanisms.

| Layer | Core tenant-db responsibility | Must not depend on |
|---|---|---|
| Tenant data plane | Tenant context, isolation modes, local SQL execution, transactions, handle lifecycle, checkpoints, backups, schema-reconciler integration | Kubernetes, remote SQL, network filesystems |
| Ownership core | Stable instance identity model, tenant/database placement records, owner epochs, activation validation, draining, write freezing, fencing errors, safe closure | Kubernetes APIs, etcd, TTL ownership leases |
| Placement/redistribution core | Fixed tenant→virtual-shard mapping, explicit shard/database assignment, redistribution planner, resumable movement state machine, source-participation rules | Kubernetes controllers or CRDs |
| Transfer core | Snapshot creation through SQLite backup primitives, manifest/checksum validation, staging, atomic publish, restore verification, quarantine/rollback semantics | Any one object-storage vendor or orchestrator |
| Routing core | Tenant/owner resolution, epoch-versioned placement cache, at-most-once whole-request forwarding primitives, `OWNER_MOVED`/`STALE_EPOCH` invalidation | A particular ingress, service mesh, or Kubernetes Gateway |
| Recovery core | Crash-recoverable create/delete/move/restore states, thundering-herd reopen control, corrupt-file quarantine, restore rehearsal semantics | Kubernetes events |
| PostgreSQL data plane | Ordinary multi-instance client/server access, RLS/schema isolation, pool discipline, fleet reconciliation | SQLite ownership or routing machinery |

Required portable SPIs/adapters (`SPEC.md` §8):

| SPI | Purpose | Portable implementations |
|---|---|---|
| `TenantDirectory` | Durable tenant lifecycle, archive/export/download/erasure, retention, legal-hold, and schema-unit catalog | Embedded in-process store, local SQLite registry, PostgreSQL directory |
| `OwnershipStore` | Durable compare-and-swap SQLite placement/ownership/movement/redistribution records and monotonic `OwnerEpoch` | Embedded in-process for single-process deployments; SQLite local-registry for multiple processes on one machine; PostgreSQL registry for multi-machine deployments; Kubernetes CRD only as an optional later adapter |
| `InstanceDirectory` | Stable instance identity, incarnation, storage affinity, heartbeat/liveness hints, draining status, decommission attestation | Static configuration, local registry, PostgreSQL registry, orchestrator discovery adapters |
| `StorageAdapter` | Local root layout, path safety, fsync/atomic rename/quarantine, optional `StorageFence` hardening | Local filesystem first; container volume and Kubernetes PVC integrations are thin mappings onto it |
| `TransferTransport` | Move/restore/archive/export validated `tdba1` artifacts | Local filesystem, object storage (S3-compatible/rustfs), optional direct streaming later |
| `ReplicationAdapter` | Optional continuous-replication barrier/checkpoint/owned-object/purge boundary | Optional Litestream adapter (Phase 5 conformance-gated; out-of-band DR until certified) |
| `ReconcilerAdapter` | Integration port into `schema-reconciler` (`ObjectFilter`, fingerprinting, versioned convergence) | `schema-reconciler` `v0.11.0` over injected `ReconciliationExecutor` |
| `ForwardingAdapter` | Actually forward a whole application request at most once when the owner is remote | Application HTTP/gRPC middleware or SDK routing; never per-query SQL forwarding |
| `KeyProvider` / `AuditSink` | Artifact key wrapping/unwrapping and privacy-minimized structured audit events | KMS/local key-wrapping adapters and structured audit sinks |

(Note: pluggable `PlacementPolicy` is out of v1 scope — `SPEC.md` §11.6 fixes the built-in minimal-movement policy — and orchestrator integration is standardized through the optional adapter profile contract in `SPEC.md` §§13.5–13.6 rather than a separate `DeploymentAdapter` SPI.)

The coordination engine itself is portable. It does not require a separate consensus service because ownership correctness does not depend on continuous distributed locking. It requires only narrow compare-and-swap control-plane writes, monotonic per-object epochs, idempotent movement records, and enough instance liveness information to initiate — never by itself to justify — movement or failover.

### C. Supported deployment environments

| Environment | Supported architecture | Coordination and placement | Storage and movement consequences |
|---|---|---|---|
| Single application process on a standalone server | Embedded mode. One process owns all tenant databases in a local storage root. | Embedded/static `OwnershipStore`; no external coordination. Ownership is trivially the process, but lifecycle/fencing semantics remain for restart, deletion, restore and tests. | Local disk. No redistribution. Process restart reopens databases after WAL recovery. Machine loss requires external backup/restore. |
| Multiple application processes on one machine | Local multi-process mode. Processes own disjoint tenant sets and can serve independent applications or shards. | Shared local control-plane registry on the same machine, normally a small SQLite registry database used only for control-plane metadata with short serialized `BEGIN IMMEDIATE`/CAS transactions, or PostgreSQL where already deployed. Static assignment is also supported. This registry is not a tenant database and is not “co-owned tenant data”; it is a control-plane store whose local SQLite writes are serialized by SQLite. | Same-machine local handoff is possible only when the target verifiably sees the exact same storage attachment/path, after write freeze, drain, checkpoint, close verification and epoch CAS. If instances use disjoint storage roots, files are copied through the normal transfer protocol. Network filesystems remain forbidden. |
| Multiple application instances across physical/virtual machines | Distributed portable mode. Each instance has stable identity, local storage affinity and disjoint ownership. | PostgreSQL-backed `OwnershipStore` is the reference implementation because PostgreSQL is already independently supported and provides transactional CAS. Other stores may implement the SPI, but etcd/Consul/Kubernetes are optional, never required. | Cross-machine ownership changes require application-level transfer or restore before target activation. Object storage is the default staging transport because it reuses the backup pipeline. Direct streaming is a later optimization. |
| Docker or Docker Compose | Container packaging of the same modes, not a different architecture. | Single-container deployments use embedded/static placement. Multi-container single-host deployments use the local registry or PostgreSQL. Multi-host Compose-like deployments use PostgreSQL. Compose services must assign stable instance IDs and stable volume/bind-mount mappings; naive anonymous `compose scale` replicas are not valid owners because they lack stable storage identity. | Docker local volumes/bind mounts are host-local. They do not float across hosts. Movement across hosts uses the same snapshot/object-storage transfer path. |
| Kubernetes | Optional adapter over the portable architecture. StatefulSet-like stable identities and per-instance PVCs are the reference shape. | PostgreSQL registry remains preferred. A Kubernetes CRD adapter may implement `OwnershipStore` for k8s-native consumers. Kubernetes Lease objects are liveness hints only, never fencing proof. The adapter may use pod lifecycle events, ordinal/host identity and termination signals. It must never require direct embedded-etcd access. | Local persistent volumes are node-pinned. A local PV's node affinity ties pod availability to that node. `ReadWriteOncePod` is useful hardening where the provisioner supports it, but it is not a fencing/ownership mechanism and access modes do not enforce write protection after mount. Cross-node movement remains copy/restore-based. |
| Other container orchestration platforms | Nomad, Docker Swarm, systemd fleets, VM orchestrators, or custom control systems. | Integrate through the optional orchestrator adapter profile contract (`SPEC.md` §13.6) plus one portable `OwnershipStore`. The orchestrator may provide stable identity, service discovery, placement constraints, node metadata and shutdown signals. | Same rules: local persistent storage, single owner, bytes never assumed to move, copy/restore before activation. |

### D. Portable placement, ownership and fencing model

#### D.1 Identity model

- `tenant_id` is the external tenant identity and never a raw filesystem path segment.
- `database_id` is the internal identity of a tenant database file or physical shard file. In DATABASE mode one tenant normally maps to one database; in QUERY mode many tenants share a physical shard database.
- `instance_id` is stable across process restarts and identifies the logical owner/storage attachment, not merely one OS process.
- `incarnation_id` is unique per process boot and is observability/debugging metadata, not proof of death.
- `owner_epoch` is a monotonically increasing integer generated by the registry for each database/placement object whenever ownership changes or is explicitly fenced. It is the fencing token.
- `record_version` is a monotonically increasing CAS version for every mutation of the placement record. It may be the same counter as `owner_epoch` in simple stores, but the concepts remain distinct.
- Heartbeat timestamps and TTLs are liveness hints only. They never rescind ownership and are never compared across machines for correctness.

#### D.2 Two-level placement and virtual shards

tenant-db uses fixed virtual sharding to avoid naive `hash(tenant) mod instanceCount` reassignment:

1. `tenant_id → virtual_shard` is fixed for the lifetime of the placement namespace: SHA-256 over the UTF-8 tenant ID, first 8 digest bytes interpreted as an unsigned big-endian integer, modulo `V`; default `V=1024`, power of two, valid range 256–4096.
2. `virtual_shard → instance_id` is explicit, epoch-versioned control-plane state.
3. Instance-count changes do not automatically rehash tenants. They merely make some virtual shards eligible for deliberate movement.
4. In DATABASE mode a virtual shard is a logical bucket of independent tenant files. Redistribution normally moves complete virtual-shard groups, while the physical copy/close/switch unit is one tenant file (`PlacementRecord`). Hot-tenant movement is an explicit operator/policy movement of that `PlacementRecord`, never an accidental result of scaling.
5. In QUERY mode the physical movement unit is the whole physical shard-group SQLite file (`sq-{physicalShardIndex}` spanning `G` virtual shards), moved atomically as one `G`-shard group (`SPEC.md` §§5.8, 5.10). Individual tenants cannot be moved out by file movement; hot tenants require extraction into DATABASE mode as a separate lifecycle operation.

Do virtual shards minimize redistribution? **Yes, within the limits of data gravity.** They keep tenant→shard mapping stable, make assignment changes incremental and deterministic, and allow only a small subset of shards to move during planned scale-out. They cannot reduce the bytes that must move when a node is removed or lost: every byte formerly owned by that node must either be transferred or restored elsewhere.

#### D.3 Ownership acquisition and activation

Ownership is long-lived and epoch-versioned. There are no TTL ownership leases.

An instance may activate a database only when all activation gates pass:

1. The placement record names this `instance_id` as current owner, or a movement/restore operation has atomically committed ownership to it.
2. The activation pins the record's current `owner_epoch`; all handles opened under it are generation-scoped to that epoch. Stale cached/presented epochs fail closed.
3. The local storage root and database file set match the expected storage affinity and tenant-db application ID/metadata.
4. Any prior local handles are closed or quarantined; there is no unresolved close failure.
5. Optional platform storage fencing (`ReadWriteOncePod`, exclusive local file locking where a correct cross-language implementation exists, orchestrator single-mount guarantees) is present when configured. These are hardening layers, never the sole correctness mechanism.

Normal tenant writes do **not** perform a registry round-trip. That would defeat the locality architecture. Correctness is instead preserved by single-copy storage, owner participation in movement, freeze-before-copy-commit, generation-scoped handles, and validation at every ownership boundary: activation, reconciliation, backup/copy creation, checkpoint/deletion lifecycle operations, movement steps, restore, and target activation. Periodic registry polling and owner-returned epoch errors are invalidation and detection mechanisms, not the primary write-path fence.

#### D.4 Fencing without distributed-system excess

The fencing model is deliberately narrow:

- CAS mutations in the `OwnershipStore` are the only way ownership changes.
- Every successful ownership transfer or explicit fencing transition increments `owner_epoch`; reactivation of the same logical owner after a process restart validates the existing epoch rather than changing it.
- Handles and transactions are generation-scoped to the local owner epoch. Once a local freeze/fence transition begins, new writes fail immediately and existing work drains or is cancelled at a bounded deadline.
- A stale owner that somehow receives work after losing ownership returns `OWNER_FENCED`/`STALE_EPOCH` carrying the current epoch when known. It must not silently continue serving after its local fence state is entered.
- A rejoining machine or instance must reconcile local files against registry epochs before opening anything. If the registry epoch is newer because a restore-based failover occurred, the local copy is quarantined, never reactivated.
- TTL leases may be used for non-correctness-critical controller work claiming so duplicate redistribution workers do not pile onto the same movement. They are never proof of ownership and never gate normal writes.
- Failure detection only initiates recovery. It does not itself transfer ownership.

This design avoids a custom consensus algorithm, a mandatory etcd/ZooKeeper/Consul cluster, Raft implementation, distributed lock manager, synchronous replication engine, or continuous leader election. PostgreSQL CAS is the reference multi-machine implementation because the organization already operates PostgreSQL and because transactional `UPDATE ... WHERE record_version = ...` semantics are sufficient for this narrow control plane.

### E. Ownership transfer, movement and safe data relocation

Every transfer is a state-machine operation over a movement unit. A movement unit is one tenant database file in DATABASE mode or one physical shard file in QUERY mode. A virtual-shard redistribution is a persisted batch of such unit movements plus a final shard-assignment update.

#### E.1 Transfer preconditions

A movement may proceed automatically only when the source owner is reachable and participating, or when an operator/policy has explicitly attested source death/decommissioning. If the source is unreachable but not verified dead, cross-machine copy-based movement blocks. This is the central partition-safety rule.

Before any movement:

- schema changes for the affected database are frozen;
- new write transactions are stopped at the source during the final quiesce phase;
- active request/transaction leases drain within a bounded deadline;
- backup, reconciliation, checkpoint and maintenance operations participate in the same lease accounting;
- forced cancellation after the deadline rolls back on the owning connection and is observable;
- close success is verified. Deletion and in-place handoff are forbidden after unresolved close failure.

#### E.2 Drain, checkpoint and safe closure

Graceful draining is not a vague shutdown wish. The required sequence is:

1. Mark the database `DRAINING`/movement state so new acquisitions fail or wait with a typed retryable error.
2. Stop new write transactions at the write-freeze boundary. Reads may continue until the configured quiesce point when the transfer design permits it.
3. Wait for active transactions, row streams, backups and reconciliation leases to finish up to the drain deadline.
4. At deadline, cancel remaining work through context/interruption, roll back on the owning connection, and surface leaked work in metrics.
5. Perform a bounded passive checkpoint where possible. Stronger checkpoints are controlled maintenance operations, never accidental request-path work.
6. Finalize cached statements, close writer/readers, verify close success, and only then treat the file set as quiescent.
7. Keep `-wal` and `-shm` sidecars with the main file as one logical file set during quarantine or filesystem relocation. The `-shm` file contains no durable content, but keeping or intentionally discarding it must be explicit and consistent with the lifecycle implementation; never delete only the main database file.

#### E.3 Same-machine in-place handoff

If source and target are on the same machine and verifiably address the exact same storage attachment/path, byte copying is unnecessary. This is the only in-place handoff case. It still requires write freeze, drain, checkpoint as appropriate, verified closure, CAS epoch increment, then target open. It is not “shared ownership”; it is serialized ownership of one physical copy. If either instance has a distinct storage root or visibility cannot be proven, the operation must use copy/restore semantics.

#### E.4 Cross-machine copy-based movement

The portable copy protocol refines §8a:

1. **PLAN** — persist a movement record with idempotency key, source, target, reason, movement unit, source owner epoch and policy constraints. Duplicate planners see the existing record rather than creating divergent operations.
2. **INITIATE** — atomically CAS placement/database state to `MOVING_OUT` or the shard-equivalent state using the expected record version. The source owner must participate unless verified dead.
3. **SNAPSHOT** — create a consistent snapshot with the SQLite Online Backup API. Never copy a live main database file plus WAL with `cp`/`rsync` and call it consistent. `VACUUM INTO` may be used for compact periodic artifacts but is not the default incremental transfer primitive.
4. **STAGE** — write the artifact to temporary storage, fsync it, checksum it, encrypt it where required, then publish it atomically to the transfer transport. Object storage is the default because it reuses the backup pipeline and does not require the destination to mount the source filesystem.
5. **RESTORE-STAGED** — the target restores into a sibling staging path, never over a live database; verifies tenant-db application ID/metadata, schema fingerprint, checksums and at least `quick` integrity according to size/criticality policy; fsyncs file and directories.
6. **FINAL-QUIESCE & POST-FREEZE COPY** — freeze writes at source, drain/cancel leases, enforce any replication barrier, verify no further committed writes are possible, and produce the complete post-freeze Online Backup API artifact (`complete-post-freeze`, the sole activation artifact per `SPEC.md` §11.2); stage and validate it on the target.
7. **COMMIT** — atomically CAS placement to `owner=target`, increment `owner_epoch`, and mark state `ACTIVE`. This single registry transaction is the movement commit point. The target must not serve before it.
8. **ACTIVATE** — target validates epoch/storage/metadata, opens with bounded concurrency and serves. Routers learn through TTL expiry or `OWNER_MOVED`/`STALE_EPOCH` invalidation carrying the new epoch.
9. **QUARANTINE** — source closes any remaining handles and renames the old file set aside for a grace period. Quarantine is the rollback path and forensic evidence. Hard deletion is a later explicit lifecycle operation.

Every state is durable enough that a crash leaves the operation resumable or abortable. Partial movement is never corruption. At no point may both source and target be `ACTIVE` for writes.

#### E.5 Restore-based movement and failover

Restore follows the same ownership discipline as movement: stop routing, fence/increment ownership, drain/close any local copy, restore into staging, validate, fsync, atomically publish within one filesystem, quarantine the old file set, then activate. Restoring into a live owner is split-brain.

Restore-based failover has unavoidable data-loss semantics when replication is asynchronous. Litestream documentation is explicit that replication is asynchronous; its documented default S3 replication interval is one second and synchronous replication is not implemented. That is a published behavioral fact, not a tenant-db benchmark. The actual RPO/RTO for tenant-db must be measured and documented per deployment.

### F. Automatic redistribution when instance counts change

Redistribution is part of the portable core, not a Kubernetes controller. The implementation is an embedded reconciliation loop that may run in every application instance. It does not need a globally elected leader because all mutating steps are idempotent registry CAS operations; duplicate planners either observe the same persisted movement record or lose the CAS. Short-lived control-work leases may reduce duplicate work but are not ownership fencing.

The planner inputs are:

- live/eligible instances from `InstanceDirectory` (`ACTIVE` versus `DRAINING`, storage affinity, optional capacity weights);
- current virtual-shard assignments and database placement records;
- in-progress movements;
- configured concurrency, byte-rate, cooldown, movement-window and skew-tolerance limits;
- per-shard/per-database size estimates where available.

The reference policy is minimal-movement balance:

1. Keep existing assignments whose owner remains eligible unless skew exceeds the configured tolerance or an operator requests rebalancing.
2. On scale-out, select donor shards from over-target instances and move only enough shards for the new instance to reach its target share. Deterministic tie-breaks make the plan reproducible.
3. On planned scale-in, mark the instance `DRAINING`, move its shards/databases to under-target survivors, and report completion so the orchestrator/operator can terminate it safely.
4. Limit concurrent movements and total copy bytes per second. Movement of many small files is scheduled as batches; large tenants/shards are scheduled individually.
5. Persist the plan before execution. Crash recovery resumes exactly from movement states rather than recomputing a conflicting plan.
6. Do not activate a target merely because assignment metadata changed. Activation requires data readiness (`handoff-closed`, `copy-verified`, or `restore-verified`) plus the ownership commit CAS.

Automatic redistribution is safe for planned membership changes because sources participate. It is deliberately constrained for failures:

- process restart on the same machine/storage attachment: automatic reopen;
- graceful instance drain: automatic movement with source participation;
- new instance addition: automatic or policy-gated movement with source participation;
- instance unreachable but possibly alive: block copy-based activation;
- instance/machine attested dead by an operator or high-assurance deployment adapter: restore-based redistribution may proceed according to policy;
- replica/backups missing or stale beyond the configured RPO: block and alert rather than silently accepting loss.

### G. Machine and storage failure handling

| Failure | Correct behavior |
|---|---|
| Application process crashes; machine/storage remain healthy | Supervisor/systemd/container restarts the same logical instance or a replacement with the same storage attachment. New process validates ownership epoch/metadata, performs WAL recovery lazily with bounded open concurrency, and resumes. This is reopen, not copy-based failover. |
| Application process is hung but alive | Do not activate a second owner. Drain/restart through the deployment system. If the process cannot be proven stopped, copy-based failover blocks. Optional storage fences reduce risk but do not prove death. |
| Machine temporarily unavailable | Tenant databases on that machine are unavailable. Ownership remains assigned. Either wait for return or perform operator/policy-approved restore elsewhere. No transparent volume failover exists. |
| Machine permanently lost | Operator/deployment system marks it dead/decommissioned. Controller restores verified backups/replicas onto surviving instances, increments owner epochs, validates, activates, and records RPO. If the old machine later returns, epoch reconciliation quarantines its stale copies. |
| Local disk/file corruption | Fence and quarantine the file set; preserve evidence; restore newest verified artifact/replica; validate; then reactivate. Never overwrite the corrupt file in place. |
| Coordination registry unavailable | Existing owners continue serving because ownership is long-lived. New activations, movements and redistribution pause. Movement states are resumable. Routers use bounded cached placement behavior documented per profile. |
| Registry data lost | Rebuild placement inventory by scanning live instances/storage roots and backup metadata, then reconcile manually. The rebuild/scrape protocol is required because placement records are control-plane data. Owner epochs must be advanced during rebuild to invalidate ambiguity. |
| Object storage unavailable | Data plane unaffected. Backup, movement and restore operations fail retryably. Never bypass validation to continue a transfer. |

### H. Local volumes, snapshots, backups or application-level transfer?

1. **Local persistent volumes/directories are appropriate for primary storage.** They provide the latency and filesystem semantics SQLite needs. They are not mobility mechanisms.
2. **Kubernetes volume snapshots are optional backup conveniences only where the actual CSI driver supports them.** Kubernetes documentation states VolumeSnapshot support is CSI-driver-dependent. Snapshots are generally crash-consistent storage snapshots, not database-aware consistent exports, unless the database is quiesced or the snapshot is integrated with application flush/checkpoint semantics. They are commonly tied to the same storage system/cluster and are not a portable cross-machine transfer format. rancher local-path is not a CSI snapshot implementation; in any case tenant-db must not depend on snapshots for correctness.
3. **Application-level transfer is the portable default.** SQLite's Online Backup API is designed to copy a live database incrementally and produce a consistent snapshot. `VACUUM INTO` is a documented alternative for compact copies but costs more CPU and is not incremental. Controlled quiesced copies are valid only after checkpoint/close verification. Raw copying of live `.db`/`-wal` files is forbidden.
4. **Continuous replication/backups are complementary.** Litestream is the reference external integration for asynchronous WAL replication and PITR. It reduces data-loss window and can seed faster restore-based failover, but does not replace movement fencing or consistent restore validation.
5. **Volume backup tools may back up artifacts, not replace database semantics.** File-level backup of a live SQLite directory can capture torn or inconsistent file sets unless driven through the same quiesce/backup protocol.

### I. Kubernetes as an optional integration

Kubernetes support is an adapter package and deployment example set. It may provide:

- stable instance identity from StatefulSet pod ordinal/name;
- machine/storage affinity from pod node name, PVC/PV topology and labels;
- instance discovery from pods/endpoints;
- graceful termination signals and termination grace period configuration;
- optional CRD-based placement storage;
- PVC creation templates and storage-class guidance;
- `ReadWriteOncePod` hardening where supported;
- pod disruption budget, probe and rollout examples.

The core library must compile and run with no Kubernetes client libraries, no Kubernetes API access, no CRDs, no service accounts, no direct etcd access, and no assumptions about StatefulSets. Equivalent adapters are expected for standalone processes, local multi-process deployments, Docker Compose, Nomad/systemd fleets and other orchestrators. The Kubernetes adapter is allowed to be thin because the correctness logic is portable.

### J. Research findings applied to this design

Additional live-source verification performed on 2026-12-02 is qualitative unless explicitly labelled otherwise. No new benchmark numbers are claimed.

1. **Portable ownership without Kubernetes.** A narrow control-plane SPI backed by embedded/static state, a same-machine SQLite control registry, or PostgreSQL CAS is sufficient. Membership/failure detection can be supplied by static configuration, heartbeats, orchestrator events, or gossip. HashiCorp memberlist/Serf are real, production-used Go-oriented gossip membership/failure-detection projects, but they do not provide authoritative CAS ownership or fencing and have no TypeScript parity; they are optional discovery inspiration, not core dependencies. HashiCorp Raft-style consensus is unnecessary complexity for this control plane and would violate the smallest-reliable-architecture constraint.
2. **Existing distributed sharding/migration systems.** Vitess documents online VReplication workflows: copy, catch up/continuous replication, verify with VDiff, switch traffic, then clean up. Citus documents explicit shard counts and online shard rebalancing, including movement strategies. These validate the shape of tenant-db's copy→catch-up→verify→atomic-cutover movement protocol, but neither is reusable implementation machinery: Vitess is a large MySQL clustering system and Citus is a distributed PostgreSQL extension/database architecture, not an embedded SQLite library. Live GitHub pages on 2026-12-02 showed Vitess as Apache-2.0 with roughly 21.4k stars and Citus as AGPL-3.0 with roughly 12.9k stars; these are point-in-time adoption metadata, not performance evidence.
3. **Safely moving SQLite databases.** SQLite's official backup documentation says the Online Backup API can copy a live database incrementally and that completion makes the destination a snapshot of the source; `VACUUM INTO` is an official alternative for a compact copy. Naive file copy of an active database/WAL is not a valid movement mechanism.
4. **Local persistent volumes/snapshots/backups/application transfer.** Local volumes are correct for active data. Snapshots are driver-specific, non-portable and not application-consistent by themselves. Application-level backup/restore is the portable transfer mechanism; continuous replication is optional DR/catch-up infrastructure.
5. **Machine failure with local storage.** Kubernetes local-volume documentation explicitly warns that pod availability is tied to node availability. The correct portable answer is therefore explicit reopen, wait, or restore-based failover — not imaginary volume migration.
6. **Fencing/leases/epochs without excess complexity.** Epoch CAS plus movement-state participation is sufficient because normal writes remain local and single-copy. TTL leases are failure hints/controller-work claims, not ownership. PostgreSQL advisory locks are useful for singleton control operations, and PostgreSQL documentation distinguishes session and transaction advisory locks, but tenant-db does not need a continuously held advisory lock for tenant ownership.
7. **Virtual shards.** Fixed virtual shards are the correct compromise: they avoid mod-N rehashing, reduce planned redistribution granularity, and keep assignment metadata tiny. They do not eliminate the need to copy bytes on movement or failure.
8. **Reusable components.** golite contributes deletion/refcount lifecycle patterns; dbx contributes singleflight/refcount cache ideas; sirannon-db contributes TypeScript worker/connection-topology/backup/spec-process patterns; sqliteproxy is mostly an API-shape/anti-pattern reference; LiteFS is rejected as FUSE/replication infrastructure but its architecture documentation is useful failure-mode reading; Litestream is the only external project positioned as an optional operational integration. None is a production dependency of the core.

### K. Reuse, fork or build: complexity, risk and production readiness

| Component/problem | Reuse or fork candidate | Assessment and production readiness | Implementation complexity for tenant-db | Decision |
|---|---|---|---|---|
| Tenant handle lifecycle | golite, dbx | Small beta/personal projects; useful patterns, not production dependencies (verified in §0.1) | Moderate: the state machine is small but correctness testing is substantial | Build core; adapt reviewed patterns with license provenance |
| TypeScript execution topology | sirannon-db | Sophisticated and active, but architecturally a remote SQL/replication server; not a tenant-db foundation | Moderate-high because worker affinity, group transactions and backpressure interact | Extract patterns; build independently |
| In-process per-tenant routing | sqliteproxy | Hobby-grade; correctness defects in eviction/bounding; no distributed ownership | Low to copy shape, high cost to repair — not worth it | Reference only |
| Continuous replication/DR | Litestream | Actively maintained, production-credible external binary; asynchronous nonzero RPO; schema/checkpoint interactions | Moderate integration plus capacity testing | Optional external integration, not a library dependency |
| Filesystem replication | LiteFS | Real engineering but beta/effectively unmaintained per §0.1; FUSE/kernel privileges; Consul/static leader assumptions | Very high operational cost and wrong layer | Reject |
| Consensus-backed SQLite service | rqlite | Mature active service, but product shape is a network distributed database | Very high conceptual mismatch | Out of scope |
| Generic sharding/rebalancing | Vitess, Citus | Mature production systems but wrong database, huge operational surface, and not embeddable; Citus is AGPL-3.0 | Not directly implementable as reuse; conceptual extraction low | Extract workflow ideas only |
| Gossip membership | memberlist/Serf | Production-used membership/failure detection, but eventually consistent hints rather than fencing and Go-centric | Moderate operational complexity for no correctness gain | Do not depend; use adapter heartbeats/discovery |
| Ownership registry | PostgreSQL | Production-proven organizational pattern; transactional CAS is simple and correct | Low-moderate | Reference multi-machine implementation |
| Same-machine control registry | tenant-db SQLite registry | SQLite local multi-process locking is documented, but registry lifecycle/crash recovery must still be engineered | Moderate | Implement as a portable adapter for one-machine multi-process mode |
| Custom gossip/Raft/control plane | build from scratch | Would be a new distributed system requiring years of operational hardening to match established systems | Very high | Reject as unnecessary distributed-system complexity |
| Kubernetes placement integration | Kubernetes APIs/CRDs | Useful deployment integration; single control-plane availability ceiling on target cluster | Low-moderate once core SPI exists | Optional adapter only |

### L. Benchmark and evidence discipline for this compromise

Verified/published facts used here are semantics, not tenant-db performance claims:

- SQLite WAL same-host/shared-memory and network-filesystem warnings are official SQLite documentation.
- SQLite Online Backup API and `VACUUM INTO` behavior are official SQLite documentation.
- Litestream asynchronous replication and its documented default replication interval are published Litestream documentation; they are not tenant-db measurements.
- Vitess/Citus online migration/rebalancing documentation validates the general workflow shape, not tenant-db performance.
- Kubernetes local-volume node-affinity/availability and RWOP behavior are official Kubernetes documentation.

Engineering estimates, clearly not benchmarks:

- The statement that in-process SQLite point operations are microsecond-scale while an in-cluster network hop is often tenths of a millisecond or more is an order-of-magnitude engineering estimate, consistent with the existing proposal but not a published tenant-db benchmark. It must be validated by the Phase 1 benchmark suite.
- Redistribution throughput, drain time, copy time, restore time, reopen time, movement amplification and failover RTO are unknown until measured. No star count or repository activity metric is evidence of latency or correctness.

Required measurements before production claims:

1. same-machine handoff drain/checkpoint/close/reopen latency;
2. cross-machine snapshot/copy/verify/delta/switchover time by database size and write rate;
3. write throughput scaling by tenant-file count per instance and across instances;
4. placement-cache hit/miss and whole-request forwarding overhead;
5. reopen of approximately 500 databases after restart with bounded concurrency;
6. restore-based failover RPO/RTO with and without Litestream;
7. redistribution impact on unrelated tenants and background copy saturation;
8. PostgreSQL control-plane CAS latency/availability overhead measured only during control-plane operations, never per query.

---

# 9. TypeScript and Go implementations

Both must be first-class implementations.

The same specification and behavioural guarantees must be implemented in both languages.

The specification is written before either implementation. TypeScript may be the first implementation vehicle because it is the organization's primary application stack and its worker/event-loop risks need early measurement, but Go must never become a later informal port: Go parity is implemented against the same SPEC/TCK in the same phase and is a release gate.

## 9.1 Shared specification

The project copies the schema-reconciler contract machinery exactly: one language-neutral `SPEC.md` (versioned; defines semantics, numbered conformance scenarios T-01…T-nn, language-neutral types) plus a normative `BINDING.md` per language mapping semantics onto concrete APIs, plus executable TCK packages per language.

Define common contracts for:

- Tenant identity (character rules: start from golite's `1-64 chars of [A-Za-z0-9_-]`, and see §11 for path-safety interaction).
- Isolation modes.
- Database metadata.
- Database lifecycle states.
- Shard metadata.
- Owner identity.
- Owner epochs.
- Fencing.
- Error codes (stable machine-readable codes, language-neutral; see §9.5).
- Provisioning.
- Backup metadata.
- Registry/placement record serialization (language-neutral JSON schema — byte-compatible serialization asserted by the TCK).
- Compatibility.

Use language-neutral formats.

Do not require a remote SQL protocol simply to share functionality.

## 9.2 TypeScript (decided)

**SQLite driver: built-in `node:sqlite` is the default driver**, behind a narrow internal adapter. Minimum supported runtime Node >=24.15.0 (`node:sqlite` release-candidate rather than experimental); preferred production runtime the current Node 26 LTS line; CI tests both lines. Honest risk statement the spec must carry: as of 2026-12-02 `node:sqlite` is unflagged and release-candidate on the LTS lines, while the formal stable marker had only just landed in the Node 27 development line — this is an explicitly accepted risk because it eliminates the native-addon supply chain and matches existing EpicQuest precedent (schema-reconciler and komisar both use `node:sqlite` exclusively, and komisar forbids other drivers). Note Node 26.11 renamed `DatabaseSync`/`StatementSync` to `Database`/`Statement` with the old names retained as aliases — import feature-detected. `better-sqlite3` (actively maintained, v13.x) may exist only as an optional peer adapter for environments needing incremental BLOB I/O or formally-stable-only platform APIs; it is never required for the default installation.

**Execution architecture — two modes:**

1. `direct` — synchronous SQLite execution on the caller thread. For tests, CLIs, low-concurrency embedding, explicitly selected. Not the default for multi-tenant request serving, because a slow operation blocks unrelated tenants.
2. `worker` — the production default. A bounded worker-thread pool (default `min(4, availableParallelism)`, configurable and benchmarked — more workers are not inherently better because disk I/O and WAL serialization dominate) with deterministic database-to-worker affinity while a database is open. All operations for an open database — open, use, checkpoint, backup, reconcile, close — execute on its owning worker. The main-thread facade exposes only promise/async-iteration APIs and never a raw synchronous statement API. `DatabaseSync` objects never cross thread boundaries. Hundreds of tenants never imply hundreds of live threads.

The public API is asynchronous because I/O, routing, ownership coordination, worker communication and PostgreSQL access are asynchronous — this must not be interpreted as a claim that embedded SQLite execution itself is asynchronous. The honest workload distinction:

- Usually acceptable inline (direct mode): prepared point lookups by primary key, small bounded writes, metadata reads, operations measured within a strict sub-millisecond budget.
- Not acceptable inline in a multi-tenant server: unbounded/large result materialization, SQLite-side sorting of large rows, migrations, `VACUUM`, `ANALYZE`, cold open/close churn, checkpoint-heavy writes, backup interaction, any operation whose data size is tenant-controlled.
- Unknowable inline by construction: arbitrary SQL — if the API accepts arbitrary SQL, worker execution is the production default because execution time is unprovable.

**Transactions in worker mode:** implement declarative transaction batches for pure-SQL write sequences so an entire transaction executes inside the worker without repeated main-thread round-trips (sirannon's group-commit design is the reference). Callback transactions are supported but pin the worker connection for the callback lifetime, carry a configurable timeout, and are documented as the expensive/fragile path — user code must not perform unrelated network calls while holding a transaction.

**Contended-lock acquisition:** never block the event loop in a synchronous SQLite busy handler waiting for a contended write lock (schema-reconciler's lesson: the event loop is the thread that must release the competing in-process transaction). Transaction-start acquisition uses asynchronous bounded retry; Go may use SQLite's busy handler for the same logical bound.

**PostgreSQL driver: postgres.js is the reference adapter** — the organizational standard (komisar and dir0 both use it; komisar's `PostgresJsDataSource` is an existing adapter to the reconciler SPI). Pin the known-good line used by the organization (`postgres` 4.1.1) rather than adopting same-week releases. `sql.begin` reserves one connection for the whole callback (exactly what transaction-local tenant context requires), `sql.savepoint` composes nesting, `sql.reserve()` supports session-sensitive reconciliation work, cursors fit async streaming, pipelining reduces round-trips. A `pg`/node-postgres adapter may be added later behind the same internal SPI but is not required.

**Tenant context:** explicit context first, AsyncLocalStorage as optional ergonomics — never the source of truth. Rules: every low-level operation accepts or closes over an explicit `TenantContext`; `withTenant` validates, resolves routing/ownership, establishes ALS scope, fails closed; data access outside explicit or ALS context throws `TenantContextMissing`; no default tenant, no silent fallback; ALS context immutable; nested `withTenant` for a different tenant fails unless an explicitly privileged API is used; never build on `enterWith()`; background work must not accidentally inherit context (explicit capture/passing for intentional detachment); connection/pool internals never infer tenant context from a reusable pooled session. Tenant IDs are compile-time branded AND runtime-validated by `parseTenantId` — brands do not validate external input.

**Packaging:** pure ESM, `tsc` to `dist/` + declarations, `exports` map with explicit subpaths, `sideEffects: false`, zero third-party runtime dependencies in core (schema-reconciler discipline), `postgres`/optional drivers as peer dependencies, strict TS settings (`verbatimModuleSyntax`, `exactOptionalPropertyTypes`). Prefer one npm package with subpath exports (`@epicquest-studios/tenant-db`, `/sqlite`, `/postgres`, `/testing`) over premature workspace fragmentation. Tests use `node:test` by default.

## 9.3 Go (decided)

**SQLite driver: `database/sql` as the integration surface, certifying `modernc.org/sqlite` as the initial supported driver.** Rationale: pure Go, trivial cross-compilation, reproducible static containers, alignment with schema-reconciler's test choice. `mattn/go-sqlite3` is faster on some write benchmarks (~17–50% depending on workload) but requires CGO (C toolchain in build images, harder cross-compilation, libc/linker complexity) — it is the performance-oriented alternative that may be certified later through the same conformance and benchmark suite, not a drop-in behavioral equivalent. Do not ship untested "driver-agnostic" claims. Driver-specific DSN/pragma syntax differs (`_pragma=journal_mode(WAL)` repeated parameters vs `_journal_mode=WAL` options) and error classification differs — both live behind a small backend adapter; the public tenant API never exposes raw driver types. Cancellation through `sqlite3_interrupt` is connection-wide and historically race-prone in both drivers — treat cancellation behavior as a conformance-tested backend contract including connection reuse after interruption.

**PostgreSQL driver: `pgx/v5` + `pgxpool` directly** for application access (the llm0 precedent); `database/sql` through pgx's stdlib bridge only at the schema-reconciler boundary.

**Module layout:** `go.mod` in `go/` declaring `module github.com/EpicQuest-Studios/tenant-db/go` — the schema-reconciler precedent. Release tags use the `go/` prefix (`go/v0.x.y`); stay in v0 until the API and conformance suite stabilize. `go.work` may exist for local development but is not part of the consumer contract. Initial packages: `core`, `sqlite`, `postgres`, `tck`, `internal` — no public routing/coordination/lifecycle packages until their interfaces stabilize; coordination backends behind small core interfaces so Kubernetes and driver dependencies never contaminate core.

**Conventions:** context-first APIs; explicit dependency injection; slog-compatible logging hooks; metrics behind a small interface (no hard-wired client); integration tests behind explicit environment variables or Testcontainers; per-test PostgreSQL databases (`llm0_t_<uuid>` pattern); `go build ./... && go vet ./... && go test -race -count=1 ./...` as the standard gate. Never put a raw `*sql.DB` into context as the tenant mechanism (golite's middleware does this — do not copy it); context may carry immutable tenant identity, but authorization and acquisition are explicit.

## 9.4 API shape (both languages)

Illustrative TypeScript:

```typescript
const result = await tenants.withTenant(tenantId, async (db) => {
  return db.transaction(async (tx) => {
    await tx.execute(sql, params);
    return tx.query(selectSql, selectParams);
  });
});
```

Illustrative Go:

```go
err := tenantDB.WithTenant(ctx, tenantID,
    func(ctx context.Context, db DB) error {
        return db.InTx(ctx, tenantdb.TxOptions{}, func(ctx context.Context, tx Tx) error {
            _, err := tx.ExecContext(ctx, query, args...)
            return err
        })
    },
)
```

Required semantics in both languages:

- Closure-based scoping is the default because it mechanically ties handle acquisition, transaction lifetime, rollback and release to a lexical scope. A low-level `Acquire`/`Release` (Go) / `acquire`/`release` (TS) pair may exist for integration code, but raw driver objects (`*sql.DB`, `*sql.Tx`, `pgx.Tx`, `DatabaseSync`) must never escape as the primary tenant API.
- Go uses standard vocabulary: `ExecContext`, `QueryContext`, `QueryRowContext` — not `Execute`. TypeScript uses `execute`/`query`/`stream` with structured results (`rowsAffected`, `lastInsertId` where meaningful); `query<T>` generics are compile-time assertions only, never implied runtime validation.
- Nested transactions are SAVEPOINTs on both SQLite and PostgreSQL. `ROLLBACK TO SAVEPOINT` does not end the transaction — the caller remains inside it (komisar's hard-won detail; the spec owns it now).
- Go: a panic inside a transaction callback rolls back the active transaction/savepoint and re-panics. Errors preserve `%w` cause chains.
- SQLite write transactions use `BEGIN IMMEDIATE` — deferred BEGIN followed by a write hits the read-to-write upgrade deadlock and returns `SQLITE_BUSY` mid-transaction. Read-only transactions may use deferred BEGIN. `SQLITE_BUSY`/`SQLITE_LOCKED` after successful transaction start is exceptional and classified.
- Transaction objects are not safe for concurrent use in either language.
- Handles are generation-scoped: use after release, after eviction, or after owner fencing fails closed with a typed error.
- Rows/streaming pin the tenant handle until the rows are closed or exhausted. TypeScript streaming exposes `AsyncIterable` with chunked/batched rows and backpressure (never one synchronous row-at-a-time loop on the main thread; bounded batches across the worker boundary). Whether streaming is public API in v1 or results are materialized is decided per §16 benchmarks, but any streaming API must enforce the pin lifetime.
- No public prepared-statement API in v1. Internal statement caching is allowed (small per-connection LRU keyed by exact SQL, invalidated on schema change/connection replacement, finalized before close). `database/sql` performs internal caching where drivers require it; exposing statements across eviction/migration boundaries is subtle and deferred.
- The transaction-mode matrix must be specified: SQLite deferred/immediate/exclusive and PostgreSQL read-write/read-only/isolation levels; not every combination is meaningful on both backends.

## 9.5 Error taxonomy (decided)

The shared spec owns stable machine-readable error codes. Initial set:

```text
TENANT_NOT_FOUND        TENANT_CONTEXT_MISSING   TENANT_UNAUTHORIZED
TENANT_DELETING         TENANT_SUSPENDED         HANDLE_EXHAUSTED
DATABASE_BUSY           DATABASE_CLOSED          DATABASE_CORRUPT
OWNER_NOT_FOUND         OWNER_FENCED             STALE_EPOCH
OWNER_MOVED             MIGRATION_FAILED         RESOURCE_EXHAUSTED
PROVISIONING_FAILED     BACKUP_FAILED            RESTORE_FAILED
REGISTRY_UNAVAILABLE
```

Go model (following schema-reconciler's `core/errors.go` precedent):

```go
type Error struct {
    Code      Code
    Op        string
    Message   string
    Backend   Backend
    Isolation IsolationMode
    Retryable bool
    // unwrap chain preserves raw driver/context errors
}
```

plus sentinel values (`ErrOwnerFenced` etc.) so callers use both `errors.Is(err, tenantdb.ErrOwnerFenced)` and `errors.As` for the rich type. TypeScript mirrors the same codes on typed error classes. `Retryable` is advisory classification only — never permission for automatic retry of non-idempotent writes. Backend adapters classify errors at the boundary; call sites never string-match driver messages. `OWNER_MOVED`/`OWNER_FENCED`/`STALE_EPOCH` errors carry the current epoch when available and are the placement-cache invalidation signal (§8.1). The full 48-code normative taxonomy is defined in `SPEC.md` §7.2.

---

# 10. Database and connection management

A single application could manage hundreds or thousands of tenant database files.

The verified candidates inform this design as documented in §3, but the correctness contract below is tenant-db's own — none of the candidates implements it.

## 10.1 The tenant-handle state machine (mandatory)

The manager implements an explicit state machine per tenant database:

```text
absent → OPENING → OPEN(ACTIVE) → DRAINING → CLOSING → CLOSED
                     ↘ DELETING ↗          ↘ FAILED / QUARANTINED
                       FENCED (ownership lost — never reusable)
```

Invariants (both languages):

1. Concurrent opens of the same tenant are deduplicated — singleflight semantics. In TypeScript the OPENING entry must be inserted synchronously before the first `await`; in Go an atomic check-and-mark under the manager mutex.
2. Every acquisition, transaction, open row cursor, checked-out connection, active statement execution, backup operation, reconciliation run and owner-scoped maintenance operation holds a typed lease/pin on the handle. Idle statement-cache entries are owned by the connection and do **not** pin the handle against eviction (they are finalized before close). In TypeScript the reference exists before the first asynchronous suspension — never retroactively.
3. A transaction lease ends only after commit/rollback completes. A cursor lease ends at close/exhaustion. A backup lease ends at backup completion, not when bytes are copied.
4. Eviction and deletion first transition the entry (DRAINING/DELETING) so new acquisitions fail or wait; physical close happens only after leases reach zero.
5. Blocking close operations never run while holding the manager-wide mutex (Go) or inside the eviction tick (TS) — `sql.DB.Close` can wait indefinitely behind leaked work. Close runs as a bounded background operation with observability.
6. Every continuation after an await (TS) / after acquiring the entry lock (Go) revalidates that the entry is still current, still open, and still owned under the expected epoch. An open resolving after a delete/fence must not resurrect the handle.
7. Close failure (`SQLITE_BUSY` or driver error) transitions to FAILED/QUARANTINED — never back to normal reuse. The handle remains counted against resource budgets while any SQLite object may remain open. Deletion is forbidden until close has succeeded. Never treat zombie-close semantics (`sqlite3_close_v2`) as proof of resource release.
8. Open failures are shared with all singleflight waiters, then negative-cached with bounded backoff — they must not permanently poison the key.
9. Use-after-release returns a typed tenant-db error rather than touching the backend.
10. Eviction ends with a bounded passive checkpoint where possible; truncating checkpoints belong to maintenance windows, not the request path.

Idle-in-transaction beyond the configured deadline is a fault, not evictable idle state: cancel its work through context, roll back on the owning connection, then close. Long snapshot reads are faults for the same reason — they pin WAL pages and block checkpoints. Maximum transaction duration and maximum snapshot age are enforced limits with metrics.

Deletion is crash-recoverable lifecycle, specified in §12.

## 10.2 Connection topology per tenant database

- Exactly one logical writer connection per open tenant database. All writes, write transactions, DDL, reconciliation, checkpoint control and backup control serialize through the per-tenant writer path.
- Initial correctness profile (Go): `MaxOpenConns(1)`, `MaxIdleConns(1)` per tenant — the smallest reliable implementation. (TypeScript direct mode is inherently serialized on one `DatabaseSync`; worker mode owns one connection per database inside the worker.)
- Optional measured profile: split write/read pools — writer at 1, readers bounded at 0–2 per active tenant — only after benchmarks demonstrate benefit and conformance tests prove equal correctness. Do not copy sirannon's four-reader default without a memory benchmark. WAL permits one writer plus snapshot readers; never distribute writes across reader connections.
- Per-tenant caps alone are insufficient: the manager enforces process-wide admission limits for tenant handles, driver connections and in-flight acquisitions. Excess acquisitions fail fast or queue bounded with `HANDLE_EXHAUSTED` — synchronous admission accounting, not asynchronous cleanup after the fact.
- Long-lived read transactions are never a shortcut: snapshots pin WAL pages and inhibit checkpointing.

## 10.3 Resource arithmetic (mandatory)

"Hundreds or thousands" is not a sizing. The implementation derives `maxOpenDatabases` from explicit budgets:

```text
maxOpenDatabases <= floor(availableHandleMemoryBytes /
  ((1 + readerCount) * cacheBytesPerConnection + estimatedDriverAndWalOverhead))
maxOpenDatabases <= floor(fileDescriptorBudget /
  ((1 + readerCount) * worstCaseFdsPerConnection))
```

Worked example (the spec carries this arithmetic): `cache_size` is **per connection, not per database file**. One writer + two readers at `cache_size=-1024` (1 MiB) ≈ 3 MiB of potential page cache per active tenant before driver, wal-index, heap, prepared-statement and backup overhead. At 128 active tenants ≈ 384 MiB page cache alone. File descriptors: roughly 3 per open database (main + `-wal` + `-shm`) per connection in the worst case (golite documents the same operational intuition). Reserve file descriptors and memory for PostgreSQL, sockets, runtime, backup copies and reconciliation scratch work.

Mandatory starting bounds (benchmark-validated before changing): maxOpenDatabases=128 per application instance, idle close after 5 minutes, statement cache 32 per open database with a process-wide cap of 2048, maximum transaction duration, maximum snapshot age. These are starting points, not eternal truths — but they are implementable bounds, unlike "hundreds or thousands."

## 10.4 Pinned SQLite settings

All SQLite connections use these defaults unless a tenant-db durability profile explicitly overrides them. Implementations read back and verify settings whose failure can be silent:

| Setting | Default | Notes |
|---|---|---|
| `journal_mode` | `WAL` | Persistent once set; verify the returned mode. Required for reader/writer concurrency and the backup/replication ecosystem. |
| `synchronous` | `FULL` | The durability baseline. `NORMAL` is a reduced-durability profile available only as an explicit operator opt-in per deployment, labelled with its data-loss semantics (can lose recent committed transactions across power loss). `OFF` is forbidden. |
| `foreign_keys` | `ON` | Per-connection; applied on every new connection outside a transaction. |
| busy behavior | 5000 ms logical bound | Go may use `PRAGMA busy_timeout=5000`; TypeScript uses asynchronous bounded retry at transaction-start (§9.2). Exceeding the bound is classified `DATABASE_BUSY` / possible ownership violation, never silent indefinite waiting. |
| `journal_size_limit` | 64 MiB | Defense-in-depth cap only — cannot checkpoint past reader end-marks. The real controls are transaction/snapshot duration limits and monitoring. |
| `cache_size` | `-1024` (≈1 MiB) per connection | Multiply by writer+reader count and max handles for budgeting. |
| `mmap_size` | `0` | Disabled initially — avoids uncontrolled virtual-address/RSS behavior across hundreds of files. |
| `wal_autocheckpoint` | 1000 pages | Explicit; passive checkpoints only. Pair with the maintenance loop — long readers can prevent autocheckpoint completion. |
| `page_size` | 4096 before first write | Cross-implementation consistency; unchangeable after WAL mode without rebuild. |
| `encoding` | UTF-8 before first write | Cross-language requirement; unchangeable after creation. |
| `application_id` | `0x544E4442` (`1414415426`, ASCII `TNDB`) | Identifies tenant-db-owned files; refuse foreign/corrupt paths. |
| `user_version` | tenant-db file-format metadata version, initially 1 | Not the schema-reconciler migration version — declarative schema fingerprint/state lives in metadata tables. |

Checkpoint management is a maintenance loop, not just a pragma: passive checkpoints on idle handles, per-aggregate metrics for WAL bytes/frame counts and checkpoint lag, stronger checkpoint modes only in controlled maintenance windows or offline operations. Never `TRUNCATE` on the request path.

---

# 11. Tenant security

Create a threat model. Address at minimum:

- **Cross-tenant access** — the per-mode enforcement boundaries of §6.1 and §15; the threat model must distinguish database-enforced from application-enforced guarantees and never blur them.
- **Tenant context spoofing** — tenant identity comes only from authenticated request context (the llm0 precedent: tenant identity derives from the authenticated credential row, never from URL or body). The forwarding decision and the authorization decision must use the *same* authenticated tenant id, not independently derived values.
- **Tenant authorization** — occurs before establishing trusted tenant context; context fails closed.
- **Database path traversal** — tenant IDs are opaque registry keys, not arbitrary user path segments. Use a fixed safe encoding (lowercase hex/UUID form) or keyed escaping, reject aliases whose canonical path escapes the shard root, create directories with restrictive permissions, never follow symlinks for tenant files.
- **SQL injection** — parameterized execution everywhere; identifier quoting for schema names centralized and validated; raw SQL is privileged per §6.1.
- **Connection state leakage** — the PostgreSQL reset discipline of §15.4; SQLite connection state is per-tenant-file by construction.
- **Stale connections / stale ownership** — epoch validation and generation-scoped handles (§9.4, §10.1).
- **Unauthorized shard access** — placement is control-plane data; see registry hardening below.
- **Internal request authentication** — what proves to the owner instance that a forwarding instance authenticated this tenant: internal request signing or mTLS. After forwarding, the owner is the enforcement point. Specify issuance/rotation.
- **The placement registry is the highest-value target in the system** — whoever can write placement records can redirect every tenant anywhere. Registry write access uses separate credentials from data-plane access; epoch/fencing-token spoofing is a named attack; registry reads may use broader credentials than registry writes.
- **Backup security** — backup artifacts and replicas contain every tenant's data in the clear; encryption at rest, key custody, and access control for object storage are part of the design, not operator afterthoughts.
- **Accidental tenant deletion** — the deletion lifecycle (§12) is tombstone-based with a grace period; permanent purge is a separate irreversible operator action.

Tenant context must fail closed. A missing or invalid tenant must never silently use a default tenant. Authentication and authorization must occur before establishing trusted tenant context.

SQLite QUERY isolation is application-enforced. SQLite does not provide PostgreSQL-style native Row Level Security.

Document the exact guarantees of each isolation mode per §6.1/§6.2 — including the honest labeling of PostgreSQL SCHEMA mode as namespace/lifecycle isolation rather than a database-enforced privilege boundary (§15.3).

Do not claim arbitrary raw SQL is safely tenant-scoped just because a tenant context exists.

---

# 12. Schema reconciliation, provisioning and lifecycle

Integrate the existing EpicQuest schema-reconciler per §4.

Required lifecycle:

```text
Create tenant
     |
     v
Resolve isolation strategy
     |
     v
Resolve database placement
     |
     v
Create/open database
     |
     v
Configure SQLite / PostgreSQL primitives
     |
     v
Run schema-reconciler
     |
     v
Verify desired schema
     |
     v
Register tenant
     |
     v
Mark ACTIVE
```

## 12.1 Provisioning (corrected)

Tenant provisioning is asynchronous and idempotent:

1. Validate tenant ID and placement; persist `PROVISIONING` metadata.
2. Serialize same-tenant provisioning with idempotency keys; bound global concurrent provisioning in a provisioning lane separate from serving handles.
3. Create parent directories/files with correct permissions.
4. Initialize pinned pragmas before first content write (§10.4).
5. For high-volume creation, prefer cloning a validated golden schema template through the SQLite online backup API or a controlled quiesced copy, then stamp tenant metadata; schema-reconciler remains the authority for template creation, convergence, upgrades and drift verification. Whether golden cloning is the default or an optimization is decided by measured reconciliation cost in Phase 1.
6. fsync the database and containing directory before marking the tenant initialized.
7. Register placement/lifecycle atomically enough that crash recovery distinguishes `file missing`, `file partial`, `metadata missing`, and `initialized but inactive`.
8. Mark `ACTIVE` only after reconciliation/verification succeeds.

First requests may wait for an already-running provisioning operation but must never synchronously reconcile thousands of cold tenant databases on demand. Reconciliation involves scratch-ATTACH replay, catalog reads, diffing and applying under `BEGIN IMMEDIATE` — far too expensive for synchronous first-request use at scale.

## 12.2 Schema-change fan-out

Database-per-tenant means every schema change runs once per tenant — hundreds or thousands of reconcile passes per deploy. Required rollout semantics:

- Eager reconcile on open/activation + bounded background fan-out after deploys.
- Recorded schema version per tenant with the application declaring its minimum-tolerated version; version-skipping — a tenant database already at target version does not re-run catalog reads/scratch replay on every boot.
- schema-reconciler intentionally is not a versioned migration system; tenant-db owns the version metadata rather than forcing it into schema-reconciler.
- Rolling deploys first update the control target version, then workers converge tenant databases gradually while application compatibility spans adjacent versions.

For PostgreSQL SCHEMA mode the fan-out is a cluster-level migration scheduler (§15.5), not per-instance boot reconciliation.

## 12.3 Deletion lifecycle (corrected)

Deletion is crash-recoverable lifecycle, not `unlink`:

1. Mark tenant `DELETING` in registry; stop routing/acquisition.
2. Fence ownership/epoch before touching files.
3. Drain active leases or enforce the cancellation deadline.
4. Close all connections successfully — unresolved close-busy means deletion incomplete.
5. Move `.db`, `-wal` and `-shm` together to a quarantine/trash namespace in one ordered operation, preserving recoverability (golite's implementation is the reference pattern; dj-lite-tenant's delete-main-file-only is the anti-pattern).
6. fsync source and trash directories.
7. Commit registry deletion/tombstone; on failure, restore files or leave a deterministic recoverable intermediate state.
8. Purge trash only after retention/backup confirmation. Permanent purge is a separate irreversible operation outside normal request scope.
9. Never rely on unlink as fencing: already-open Unix file handles continue writing to unlinked inodes.
10. If a same-ID tenant can ever be recreated, require either a new internal database ID or proof the old file set was fully quarantined — otherwise old WAL/content can be confused with the new tenant.

## 12.4 Reconciliation execution ownership

Reconciliation participates in the same ownership/lease discipline as tenant traffic:

- Mutually exclusive with ordinary write traffic for that tenant; acquires the schemaReconcile lease.
- In TypeScript worker mode it runs inside the worker owning the database or through a worker-remoted adapter preserving connection affinity, transaction state, scratch ATTACH/DETACH behavior and rollback-on-close semantics.
- schema-reconciler `v0.11.0` ignores replication-owned objects (`_litestream_seq`, `_litestream_lock`) and `_tenant_db_*` metadata via `Builder.filter` / `Builder.Filter(ObjectFilter)` wired with `ReplicationAdapter.ownedObjects()` rather than treating them as drift.
- checkpointing, `VACUUM`, backup and deletion are owner-scoped operations acquiring tenant lifecycle state — eviction or ownership transfer must never race maintenance.

---

# 13. Backup and restore

tenant-db distinguishes four mechanisms — do not treat "backup" as one feature:

| Goal | Mechanism | Why |
|---|---|---|
| Live per-tenant consistent backup | **SQLite Online Backup API** (`sqlite3_backup`) | Designed for copying a live database incrementally while readers/writers continue; the default primitive. |
| Compact logical artifact | `VACUUM INTO` | Consistent and compact, but costs more CPU and is not incremental; periodic artifacts, migrations, forensic minimization. |
| Cold clone / golden template | Controlled quiesce + passive/full checkpoint + copy | Only when the source is known quiescent. Copying a live main file merely because it is WAL mode is forbidden. |
| Continuous DR / point-in-time | **Litestream** (optional external integration) | Asynchronous continuous WAL replication — nonzero RPO. Also the copy transport for movement/restore-based failover on node-local storage. Never represented as a substitute for fencing, backup artifacts, restore validation or ownership transfer. |

Operational requirements:

- Backup output is written to a temporary path, validated, fsynced, then atomically published.
- Validate at minimum open + metadata/application-ID read + `quick_check` on restore artifacts selected for restoration; deeper checks run asynchronously based on size/criticality.
- **Restore is a fenced operation**: stop routing, fence/increment ownership, drain and close, write the restore to a sibling temporary file, validate it, fsync, quarantine the old file set, atomically rename within one filesystem, fsync directories, reopen, then reactivate. Restoring into a live owner is split-brain.
- Litestream integration: account for `_litestream_seq` and `_litestream_lock` in reconciliation (§12.4); account for its read-hold interaction with checkpointing; capacity-test databases-per-Litestream-process before promising per-tenant replication at scale. Deployment topology (per-instance sidecar vs centralized workers) is a documented decision. Note: `SPEC-SQLITE.md` §7 keeps Litestream strictly out-of-band DR until `ReplicationAdapter` passes Phase 5 conformance.
- RPO honesty: replication is asynchronous; failover-by-restore loses the last seconds of writes. This must be in the consistency documentation.
- Track backup completion and replication lag per shard/aggregate, not just job success.

For PostgreSQL: base backup/WAL archiving or managed snapshots protect the cluster; per-tenant logical exports (§15.6) are portability/DSAR artifacts, not substitutes for physical disaster recovery.

Keep disaster recovery separate from normal database ownership.

---

# 14. Ownership transfer and failure recovery

Ownership transfer is a control-plane operation.

Normal database requests should not require distributed coordination.

The corrected model (§7.1): cheap failover — process/instance restart on the same machine/storage attachment, including Kubernetes pod restart/reschedule **on the same node** — is automatic and is a reopen, not a transfer. Copy-based failover is operator-initiated in the initial releases because no automatic mechanism can distinguish dead from alive-but-partitioned on node-local storage.

Required behaviour for transfer (the detailed portable contract is the architectural-compromise section):

1. Detect owner failure or receive a planned movement request. Detection initiates recovery; it is never itself the transfer.
2. Persist the movement/restore operation and prevent the old owner from writing — freeze at a participating source or verify death/decommissioning before copy-based activation.
3. Drain active request/transaction/backup/reconciliation leases within the bounded deadline; checkpoint and verify safe closure where the protocol requires closure.
4. Copy/restore data per the §8a protocol where the bytes cannot be re-opened in place; same-machine in-place handoff still requires verified closure and the CAS commit.
5. Validate checksums, tenant-db metadata, schema fingerprint and the configured integrity level before data readiness is accepted.
6. Commit ownership atomically in the registry: `owner=target`, `epoch+1`, movement state terminal. This CAS is the routing/commit point.
7. Open/recover databases lazily with bounded open concurrency; perform budgeted integrity verification (§10.1 reopen behavior; not full `integrity_check` on every open).
8. Resume/route requests to the target; stale-owner errors invalidate caches.
9. Quarantine the source file set for a grace period; hard deletion is a later lifecycle operation.

Thundering-herd reopen after failover or restart: hundreds of tenant databases must not all be opened, integrity-checked, WAL-recovered and schema-reconciled simultaneously. Specify: lazy open on first request with a bounded open-concurrency semaphore, integrity verification budgeted, reconciliation deferred/drained.

Test matrix (with expected correct behaviour documented per case):

- Owner crash on same node — automatic reopen; no transfer.
- Container restart / rolling update overlap — single-mount discipline + drain; bounded unavailability.
- Node failure with current backup replication — operator-initiated restore-based failover; measure and document actual RPO/RTO.
- Node partitioned but alive — movement/failover BLOCKED by protocol; prove the negative: no second copy is ever activated while the source cannot be confirmed frozen or dead.
- Registry outage during normal operation — data plane unaffected (ownership is long-lived); resolution-cache TTL behaviour documented.
- Registry outage during a movement — movement resumable/abortable from registry state; no divergence.
- Stale owner receiving writes after switchover — rejected with `OWNER_FENCED`/`STALE_EPOCH` error; router cache invalidation verified.
- In-flight requests during switchover — drain-window completion or retryable `OWNER_MOVED`; never silent misapplication.
- Thundering-herd reopen after failover — bounded open concurrency, integrity-check budget, reconcile draining; measure reopen latency for 500 databases.
- Partial movement crash at each protocol step — resumable or cleanly abortable; never two ACTIVE copies.
- SQLite corruption detection at open — quarantine, restore-from-replica path.
- Clock skew across nodes — irrelevant by design: epochs are registry-generated monotonic counters, never wall-clock comparisons; assert no correctness path compares timestamps across machines.
- TTL-lease expiry asymmetry — not applicable by design (no TTL leases); keep as a regression guard against reintroduction.
- Upgrade during migration — version-skew tolerance per §12.2.

Do not claim automatic failover is safe until these failure cases have been tested — and note that several cases now *prove the negative* (correctly blocking unsafe operations) rather than claiming availability.

---

# 15. PostgreSQL support

Implement PostgreSQL separately from SQLite ownership.

PostgreSQL supports normal multi-instance access through its client/server architecture. It does not need SQLite shard-owner routing.

**Version floor: PostgreSQL 18 is the reference and initial conformance target.** PostgreSQL 14/15 are out of scope for a new 2026 runtime (14 is now unsupported upstream). UUIDv7 keys use native `uuidv7()` where available or a specified cross-language application-generated encoding — the chosen rule is part of the conformance suite. Documenting 16/17 as best-effort is a later, deliberate decision.

## 15.1 QUERY isolation — RLS mandatory by default

PostgreSQL QUERY uses database-enforced Row Level Security by default. The canonical pattern:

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

- External `TenantId` (1–64 chars `[A-Za-z0-9_-]`) maps to internal UUIDv7 `TenantKey` (`SPEC.md` §2.4, `SPEC-PG.md` §2.1), avoiding UUID restrictions on external tenant IDs.
- Tables are owned by the migration/owner role, never the runtime role. The runtime role is not a superuser, not the table owner, and does not have `BYPASSRLS`. `FORCE ROW LEVEL SECURITY` constrains even the table owner.
- Absent setting → NULL; empty → NULL; comparison not true → no rows, no writes. Malformed tenant text errors the query — fail-closed. Policies must never use a permissive null-coalescing expression that treats a missing GUC as "all tenants."
- **Every tenant-scoped PostgreSQL operation executes on a pinned connection inside a transaction** — even single-statement reads. Strict admission acquires `SELECT pg_advisory_xact_lock_shared($1::bigint)` (supporting both `READ WRITE` and `READ ONLY` with zero `UPDATE` privilege for `tenantdb_runtime`), reads `tenantdb_control.tenant_lifecycle` inside the tenant database, and immediately runs `SELECT set_config('tenantdb.tenant_key', $3, true)` as a parameterized driver call (`SPEC-PG.md` §2.3). `set_config(..., true)` ends with the transaction; it is parameterizable, unlike splicing tenant IDs into `SET LOCAL`. Session-level `SET`, `set_config(..., false)`, `SET ROLE`, and tenant context outside a transaction are forbidden in runtime paths. Nested transactions/savepoints inherit the outer context.
- An application-enforced mode without RLS may exist as a deliberately-named weaker configuration (constrained repository/query-builder API, tenant-leading composite keys and foreign keys — the dir0 model). It must never be called strong isolation, and arbitrary raw SQL is outside its guarantee.
- Administrative/control access uses separate credentials — never `BYPASSRLS` on the runtime role.
- Verified in `schema-reconciler` `v0.11.0`: both TypeScript and Go PostgreSQL dialects already model and render policies along with both `relrowsecurity` AND `relforcerowsecurity` (`FORCE ROW LEVEL SECURITY`), while tenant-db independently verifies catalog state at reconcile/activation (`SPEC-PG.md` §3.2).
- Honest organizational note: neither dir0 nor llm0 uses RLS in production today — both enforce tenancy in application SQL. RLS here is positioned as database-enforced defense beneath application scoping, not a replacement for it.

**Prepared-statement plan skew:** the RLS tenant value from `current_setting` is not a bind parameter — rows cannot leak (the policy is evaluated per execution) but generic plans can be badly wrong across hot/small tenants. `plan_cache_mode=force_custom_plan` is a documented high-skew option; benchmark it rather than mandating blindly.

## 15.2 Role model

First-class provisioning objects: `tenantdb_owner`/`tenantdb_migrator` (DDL rights, owns tables, runs reconciliation), `tenantdb_runtime` (no ownership, no superuser, no `BYPASSRLS`, no schema-creation rights), `tenantdb_control` (cross-tenant control-plane operations). Extension ownership and non-superuser relocation follow dir0's hard-won notes: the runtime/migration role must own relocated extensions and member objects.

## 15.3 SCHEMA isolation — honestly labelled

PostgreSQL schemas are namespaces, not row-level security boundaries. The initial release implements shared-role schema separation, documented as **namespace and lifecycle isolation, not a database-enforced privilege boundary**:

- Runtime SQL executes in a transaction on a pinned connection.
- Schema names are provisioned registry values, validated against a strict grammar and quoted through driver identifier quoting — never raw user input, never string interpolation.
- First statement: `SET LOCAL search_path = pg_catalog, <quoted_tenant_schema>` (or a documented variant appending a controlled shared schema after the tenant schema). Never include `public`; `pg_catalog` precedes application schemas so tenant objects cannot shadow system objects (CVE-2018-1058 class). Never mutate schema selection outside a transaction.
- Shared extension functions/types are schema-qualified in generated queries. Cross-schema foreign keys forbidden except to explicitly versioned shared reference tables.
- Client-side persistent prepared-statement caching is disabled in SCHEMA mode (`postgres.js` `prepare: false`; pgx `QueryExecModeExec` or a conformance-proven alternative) — cached statement descriptions do not re-resolve names after `search_path` changes.
- Documentation must not claim SCHEMA isolation alone prevents a compromised shared runtime role from reading another tenant schema.
- Future hardened mode (deferred): one database role per tenant or `SET ROLE` with schema-restricted privileges — a real privilege boundary, but role proliferation, connection fragmentation and provisioning cost mean it waits for demonstrated need. Per-tenant pools do not scale: hundreds of tenants × multiple application instances × even one idle connection each exhausts the server.

## 15.4 Pooled-connection state and reset discipline

A shared pool can leak: session-scoped custom GUCs, `search_path`, `SESSION AUTHORIZATION`/`SET ROLE`, session advisory locks, temporary tables, sequence `currval` state, open cursors, `LISTEN` registrations, open/aborted transactions, SQL-level `PREPARE`, client-side statement caches. `DISCARD ALL` is the only reset covering the full class (and cannot run inside a transaction). Neither postgres.js nor pgxpool automatically guarantees reset; pgxpool's `AfterRelease` returns only a boolean and cannot perform a blocking reset query — tenant-db must wrap the lease and clean up before release.

Required release modes:

- `strict` — rollback if needed, then `DISCARD ALL` before returning the connection; optionally a cheap invariant query. Slow but safe for arbitrary-SQL consumers.
- `controlled` (default once the API is proven closed) — permitted only when the public API cannot mutate session state outside a transaction: validate invariants on release (transaction status idle, no unexpected tenant GUC, expected `search_path`, no session-owned temp objects, no session advisory locks); any violation executes `DISCARD ALL` or destroys the connection.
- `unsafe-no-reset` — explicit opt-out for benchmarks/trusted workloads; never default.

Required pool startup parameters (dir0 production evidence): `statement_timeout`, `lock_timeout`, `idle_in_transaction_session_timeout` (reaps abandoned pinned connections — `statement_timeout` does not bound total transaction time), `application_name`; `search_path` only where schema mode requires it.

**External poolers:** direct PostgreSQL, PgBouncer session mode and PgBouncer transaction mode are distinct conformance targets. Transaction pooling is compatible only with transaction-local tenant context and search_path (set and consumed inside one transaction); it is incompatible with session-level GUCs, session advisory locks, SQL `PREPARE`, persistent temp tables, `LISTEN` and session authorization changes. Protocol-level prepared statements shared across clients are a plan-skew/availability hazard under RLS (not a correctness leak) — configure per §15.1.

## 15.5 Connection budget and fleet reconciliation

Every deployment declares a connection budget using maximums, not averages:

```text
server_connections_required =
    Σ_application Σ_instances Σ_pools(pool_max)
  + reconciliation_workers × connections_per_reconcile
  + background_jobs + migrations + backup/operator connections
  + other_applications
  < max_connections − superuser_reserved_connections − headroom
```

Reference numbers: the in-cluster PostgreSQL uses `max_connections=250`; komisar's multi-instance example runs 2 replicas × `DB_POOL_MAX=5`. 20 instances × 10 pool = 200 before reconcile/workers/others. `DB_POOL_MAX` or equivalent is mandatory configuration; the runtime exposes configured and observed budget utilization and warns/errors at startup when declared topology exceeds the budget. With PgBouncer, distinguish client from server connections per its capacity model.

Fleet reconciliation control plane (PostgreSQL SCHEMA and shared QUERY units): a cluster-level migration scheduler, not per-instance boot reconciliation. `tenantdb_migrator` connections MUST use direct PostgreSQL or session pooling (never PgBouncer transaction pooling) because `schema-reconciler` uses session-level `pg_advisory_lock(...)`. Control table (`SPEC-PG.md` §8.3):

```text
tenantdb_control.tenant_schema_state(
  schema_unit_id text primary key,
  scope text not null,
  schema_name text not null,
  target_version bigint not null,
  applied_version bigint,
  minimum_tolerated_version bigint not null,
  status text not null,
  schema_fingerprint text,
  claimed_by text,
  claim_token uuid,
  claim_expires_at timestamptz,
  lease_renewed_at timestamptz,
  attempts integer not null default 0,
  last_error text,
  updated_at timestamptz not null default now()
)
```

Workers claim due rows in short control transactions using `SELECT ... FOR UPDATE SKIP LOCKED` with a unique `claim_token`, reconcile exactly that namespace under schema-reconciler's advisory lock, verify, update state. Cluster-wide concurrency bounded (2–8 workers total), backoff on failure, version-skipping mandatory. Initial provisioning reconciles synchronously before `active`; lazy first-touch reconciliation is an explicit fallback, not the normal deploy path.

## 15.6 Data model and cross-tenant operations

Canonical data model: tenant-owned tables carry `tenant_id uuid NOT NULL` (`TenantKey`) with `UNIQUE (tenant_id, id)` even when `id` is globally unique; child tables use tenant-leading composite keys; foreign keys are composite tenant-aware; tenant-query indexes lead with `tenant_id`. UUIDv7 for insertion locality. No per-tenant partitioning by default — time-based RANGE partitions only for append-heavy hot tables (llm0's usage-records pattern); hot-tenant isolation is handled by moving the tenant to SCHEMA/DATABASE isolation or a dedicated shard after measurement.

Cross-tenant operations are control-plane operations, never through the tenant runtime role/context:

- Fleet analytics: read replica or separately credentialed control role.
- QUERY tenant export: one repeatable-read snapshot; control metadata plus every tenant-owned table via `COPY (SELECT ... WHERE tenant_id = ...)` into deterministic `tdbtar1`/`tdba1`; verify counts/checksums.
- SCHEMA tenant export: `pg_dump --schema=<schema>` plus explicit shared-dependency manifest; restore into staging schema, validate, then swap/re-register.
- Lifecycle, archive, download & GDPR erasure (`SPEC.md` §§5.1, 6, `SPEC-PG.md` §§9–10): 12 lowercase `TenantLifecycleState` values (`provisioning | active | suspended | archiving | archived | restoring | deleting | deleted | purging | purged | erasing | erased`), inventory-driven deletion order, audit evidence, PITR/backup restore suppression, and explicit confirmation before `DROP SCHEMA ... CASCADE` — never a casual API default.

PostgreSQL database-per-tenant remains out of scope: connections are database-specific so pooling cannot be shared; cross-database transactions/joins/foreign keys unavailable; fleet migrations become one catalog operation per database; backup/restore/role management multiply; rolling deploys create connection storms. Future gate: demonstrated hard blast-radius need, per-shard pooler topology, catalog/role/backup automation.

---

# 16. Performance benchmarks

Performance is a core design requirement.

Benchmark:

- SQLite QUERY versus DATABASE.
- Multiple tenant files on one application instance.
- Multiple tenant files distributed across application instances.
- Different handle/LRU bounds.
- SQLite driver comparisons: TypeScript direct `node:sqlite` vs worker `node:sqlite` vs optional better-sqlite3 adapter; Go modernc.org/sqlite vs mattn/go-sqlite3 (before any second driver is advertised as supported).
- Different WAL/durability configurations — including `synchronous=FULL` vs `NORMAL` so the reduced-durability profile's actual benefit is measured, not assumed.
- PostgreSQL QUERY (including RLS plan-skew and `force_custom_plan` comparison).
- PostgreSQL SCHEMA.
- Whole-request forwarding end-to-end including placement resolution — cache hit vs miss vs invalidated.
- Write throughput per application instance as a function of *file count* — the actual scaling thesis of database-per-tenant (one writer per file means throughput scales with files); if benchmarks do not show it, the architecture's core premise weakens.
- The cost of epoch validation per write vs cached validation — the correctness/latency dial of §7.1.
- Failover/recovery time broken into detection + decision + copy/restore + reopen + reconcile phases, including thundering-herd reopen of ~500 databases.

Measure:

- Throughput, transactions per second.
- P50/P95/P99/P999 latency.
- **TypeScript event-loop delay percentiles via `perf_hooks.monitorEventLoopDelay()` and maximum main-thread blocking time** — throughput without event-loop delay is misleading for this architecture. Worker round-trip overhead.
- Concurrent readers/writers, busy events.
- Memory per open tenant database; file descriptors per open tenant database.
- Connection creation rate; database cache hit rate; placement-cache hit rate.
- Cold-open latency (including WAL recovery proportional to uncheckpointed state); eviction latency; migration latency; backup impact; checkpoint interference.
- **Cross-tenant interference: unrelated-tenant latency while one tenant performs large reads, large writes, backup, checkpointing or schema reconciliation** — at 1, 10, 100 and the configured maximum number of open tenant databases.
- Recovery time.

Publish reproducible methodology and raw benchmark results — scripts with machine/runtime metadata, not ad-hoc local observations.

Do not silently weaken durability for better benchmark numbers.

The primary rule:

**Resolve tenant ownership once per request and execute SQL locally on the owning instance.**

---

# 17. Observability

Support Prometheus-compatible metrics behind a small metrics interface (no hard-wired client).

Track:

- Open databases; database cache hit/miss; database file size; WAL size/frames.
- Active transactions; transaction duration; oldest transaction age; oldest snapshot age.
- SQLite busy/locked/interrupted events; close backlog and oldest pending close age.
- Checkpoint duration/result and checkpoint lag.
- Provisioning duration and provisioning-lane depth.
- Reconciliation failures; per-schema/per-tenant reconcile version status (bounded labels).
- Tenant lifecycle status counts.
- Ownership changes; fencing events; ownership-epoch divergence discoveries (a leading split-brain indicator).
- **Placement-cache hit rate and staleness invalidations** — tells operators whether misrouting is happening.
- Routing latency; forwarding rate; `OWNER_MOVED` retry counts.
- Write-quiesce duration during movement; movement duration per phase; stranded-placement records (tenants in MOVING beyond threshold — the partial-movement detector).
- Backup/replication lag bytes and time; restore validations.
- Lease/pin wait times; eviction attempts/failures; admission rejections (`HANDLE_EXHAUSTED`).
- PostgreSQL: pool max/in-use/idle/acquire-wait/acquire-timeout, reset count/duration, discarded dirty connections, tenant-context failures, RLS verification failures, search_path invariant failures, advisory-lock waits, connection-budget utilization.

Avoid unbounded metric cardinality from arbitrary tenant IDs — use per-shard and per-instance aggregates.

---

# 18. Kubernetes integration (optional adapter)

Kubernetes is one deployment integration, not a foundational dependency. The core runtime and portable ownership/redistribution engine must compile and run without Kubernetes APIs, client libraries, CRDs, service accounts or direct etcd access. The Kubernetes adapter maps the portable SPIs onto StatefulSet/pod/PVC facts where available.

Provide deployment examples for:

### Embedded mode

One application instance with local SQLite databases.

No distributed coordination infrastructure is required. The OwnershipStore embedded implementation is in-process. This is the default small deployment and the v1 target.

### Sharded mode

Multiple application instances (pods in the Kubernetes example).

Each owner manages its assigned databases on local storage.

Application traffic routes to the relevant owner per §7.2.

Investigate and implement:

- StatefulSets, headless services, PVCs.
- `ReadWriteOncePod` where provisioner-supported (verify the deployed local-path-provisioner version) — hardening, not correctness.
- Pod disruption budgets, graceful shutdown, startup/readiness probes.
- Ownership management per §7.1, shard discovery per §8.

**The node-local storage reality is normative text in the deployment documentation:**

The reference deployment uses node-local storage. A local-path PVC does not move transparently to another node. Therefore failover can mean only one of:

1. pod restart/reschedule **on the same node** — cheap, automatic, a reopen rather than a transfer;
2. restore-from-backup/replica onto storage available to a replacement pod — operator-initiated, copy-based, §8a protocol;
3. use of a different replicated/shared storage backend whose SQLite locking semantics have been explicitly approved — outside the reference deployment.

Never assume multiple nodes can safely share a SQLite WAL database through a network filesystem; never assume multiple instances may co-mount the same tenant volume even on one node.

Multi-instance sharding on this topology is a parallelism/scaling mechanism, not an availability mechanism. It does not improve availability relative to a single larger instance on the same node, and the documentation must not claim otherwise.

### PostgreSQL mode

Multiple stateless application instances connect normally to PostgreSQL, within the connection budget of §15.5.

---

# 19. Repository structure

Repository: `EpicQuest-Studios/tenant-db`

Package names:

- TypeScript: `@epicquest-studios/tenant-db` (one npm package, subpath exports `/sqlite`, `/postgres`, `/testing` — not premature workspace fragmentation)
- Go: `github.com/EpicQuest-Studios/tenant-db/go` (`go.mod` in `go/`, tags `go/vX.Y.Z` — the schema-reconciler precedent)

Layout — copying the schema-reconciler structure proven across three languages (detailed repository layout in `PLAN.md` §1):

```text
tenant-db/
│
├── SPEC.md                  # core language-neutral normative contract
├── SPEC-SQLITE.md           # SQLite engine normative specification
├── SPEC-PG.md               # PostgreSQL engine normative specification
├── PLAN.md                  # sequenced TypeScript-first / Go-parity plan
│
├── typescript/
│   ├── BINDING.md           # normative TypeScript API mapping
│   ├── src/core             # tenant identity, lifecycle, context, errors
│   ├── src/sqlite           # driver adapter, worker/direct runtimes, handle cache
│   ├── src/postgres         # postgres.js adapter, RLS/schema context
│   └── src/testing          # conformance runner helpers
│
├── go/
│   ├── BINDING.md           # normative Go API mapping
│   ├── go.mod               # module github.com/EpicQuest-Studios/tenant-db/go
│   ├── core/                # tenant identity, lifecycle types, errors, contracts
│   ├── sqlite/              # SQLite backend and handle manager
│   ├── postgres/            # pgx/pgxpool backend
│   ├── tck/                 # executable conformance harness
│   └── internal/
│
├── spec/conformance/        # language-neutral vectors (*.json/.jsonl, versioned)
├── spec/compatibility/      # cross-language SQLite/artifact/registry fixtures
│
├── docs/adr/                # numbered ADRs
├── examples/
└── scripts/
```

ADRs seeded from day one: ADR-0001 ownership model (epoch-CAS, no TTL leases); ADR-0002 coordination backend choice; ADR-0003 copy-operation/movement protocol; ADR-0004 driver selections; ADR-0005 the Phase-4 distributed-placement consumer gate.

Do not create unnecessary packages just to make the architecture look modular. Routing/coordination/lifecycle are core-module concerns in v1; sharding coordination, when implemented, is one additional optional module per language.

---

# 20. Shared conformance testing

Both implementations must pass common behavioural tests, copying the schema-reconciler TCK machinery.

## 20.1 Harness architecture

- `spec/conformance/*.json`/`.jsonl` — language-neutral vectors versioned by `vectorFormat` and `specVersion`. Stable IDs (`TDB-SQLITE-OPEN-001`, `TDB-PG-RLS-004`, `TDB-OWNERSHIP-FENCE-002`). Each vector declares matrix applicability (`engine`, `isolation`, `distributionMode`), setup operations, ordered operations, expected results/effects, expected stable error codes, and cleanup.
- Assertions never depend on language-specific exception class names, nondeterministic ordering, wall-clock timestamps, or implementation-specific error text.
- Concurrency correctness is tested through deterministic hooks/barriers in each implementation, never sleeps.
- Go: exported harness `go/tck.RunSuite(t, hooks)` with hooks for manager construction, tenant lifecycle, query execution, eviction/failure injection, capability declarations — missing capabilities are the only permitted skips. TypeScript: equivalent runner in `src/testing`.
- Hybrid coverage: declarative vectors for isolation/transaction outcomes/error codes/data compatibility; implementation-native scenario tests for concurrency/race/deadlock sharing identifiers and invariants; a separate opt-in chaos suite for owner crash/partition/movement interruption.
- Cross-language SQLite artifact tests in both directions (TS-created → Go-read/write → TS-re-read, and reverse) with a manifest of schema version, checksums and canonical rows.

## 20.2 Required cases

- Cross-tenant isolation per mode, including wrong-tenant access attempts.
- Database-per-tenant separation; SQLite shared-database isolation.
- PostgreSQL: missing/empty tenant context returns no rows and cannot insert; rollback releases tenant context; concurrent interleaved tenants on one shared pool remain isolated; session-state contamination (GUC, search_path, temp table, advisory lock, prepared statement) is reset/discarded/destroyed per the configured release mode; SCHEMA mode cannot resolve objects through `public` or attacker-controlled earlier path entries; `FORCE ROW LEVEL SECURITY` verified on every tenant table at boot/reconcile; direct and declared external-pooler modes pass the same isolation tests.
- Transaction boundaries; savepoint nesting; `ROLLBACK TO SAVEPOINT` remains inside the transaction.
- Concurrent writes; concurrent database creation (singleflight shared failure).
- The TypeScript async-interleaving cases of §10.1: same-tick double acquisition; eviction during ownership lookup; open resolving after delete/fence; acquisition during closing; driver close failure quarantine.
- Database eviction with zero leases; eviction never closing active transactions; graceful close deadlines.
- WAL recovery; hot-WAL reopen.
- Schema reconciliation incl. scratch cleanup and replication-owned-object filtering.
- Backup and restore, incl. fenced restore workflow.
- Ownership: fencing, owner transfer per §8a steps, stale-owner rejection carrying epoch, forwarded-at-most-once.
- Fleet migration claims mutually exclusive; version-skipping; crashed worker's expired claim recovered.
- Clock-skew irrelevance (no cross-machine timestamp comparisons in correctness paths).
- Cross-language compatibility below.

## 20.3 Cross-language file compatibility contract

SQLite's file format stability makes compatibility feasible but not automatic. Pin:

1. `page_size=4096`, `encoding='UTF-8'`, WAL mode, tenant-db `application_id`, metadata format version.
2. Schema input UTF-8, produced by the same schema-reconciler specification version on both sides; the SQLite feature target is the schema-reconciler common denominator unless both implementations verify a higher exact runtime — TypeScript must not emit SQLite 3.53+/3.54+ forms a Go driver cannot consume.
3. Timestamps: signed 64-bit integer epoch milliseconds UTC (komisar's convention). No mixing of ISO strings/seconds/milliseconds/driver-native forms.
4. Booleans INTEGER 0/1. UUIDs either lowercase canonical TEXT or 16-byte BLOB — choose one globally. JSON is UTF-8 TEXT with canonical serialization where compared/indexed.
5. Collations explicit in schema; BINARY unless declared otherwise.
6. INTEGER round-trips as signed 64-bit; TypeScript must not silently convert large integers through IEEE-754 — bigint-safe encoding at boundaries.
7. No implementation changes `user_version` outside tenant-db metadata migration.
8. Conformance compares logical catalog state and data behavior, not byte equality of `sqlite_schema.sql`.
9. Fixture coverage: large integers beyond 2^53, blobs, Unicode, timestamps, foreign keys, nested savepoints, schema evolution, backup/restore, hot-WAL recovery.
10. Registry/placement record serialization is byte-compatible across languages (language-neutral JSON schema; epochs int64).

Use real database integration tests. SQLite tests self-contained (temp dirs/in-memory); PostgreSQL integration starts a disposable Testcontainers `postgres:18` when no URL is supplied; non-local database URLs are refused unless an explicit destructive-override variable is set (the dir0 guard pattern, written after a real incident); per-test databases/schemas, never shared mutable state.

---

# 21. Development roadmap

Do not immediately implement the entire distributed system.

## Phase 0 — Research consolidation, contracts, and conformance skeleton

The multi-expert investigation whose results are baked into this document (§0–§3) plus `SPEC.md`/`SPEC-SQLITE.md`/`SPEC-PG.md`/`PLAN.md` cover the core research and contract work. Remaining Phase 0 deliverables (`PLAN.md` §4):

- Verify the §0.1 facts with commit pins (`docs/research/existing-projects.md`).
- License review of every fragment actually vendored/adapted, and of the implementation's own dependency tree (`docs/research/dependency-evaluation.md`).
- Measure vendoring golite's deletion/acquisition lifecycle versus clean implementation of the same state machine; record the decision (`docs/research/build-vs-reuse.md`).
- Threat model document, `typescript/BINDING.md` and `go/BINDING.md` first drafts, module-boundary/DAG checks, and executable TCK skeleton.
- Seed ADR-0001…0005 and study sirannon-db's TypeScript driver internals.

**The previously-open question — "can golite's lifecycle, sirannon's distributed concepts and sqliteproxy's routing be combined instead of building from scratch" — is answered: no.** They are pattern sources for an independent small implementation; see §0.2. Do not re-litigate without new evidence.

## Phase 1 — Core SQLite runtime (embedded mode)

Implement the TypeScript reference implementation first, with Go parity within the same phase (`PLAN.md` §5). Required scope:

- SQLite DATABASE isolation (and basic QUERY constrained access if vector applicability is ready).
- The tenant-handle state machine and lease discipline (§10.1).
- Bounded handle management with resource arithmetic (§10.3).
- Pinned SQLite configuration (§10.4).
- TypeScript direct + worker execution modes (§9.2), with Go concurrency semantics specified in parallel.
- schema-reconciler integration with owner-scoped reconciliation and common-denominator SQLite feature verification.
- Provisioning/deletion lifecycles and minimal embedded ownership/lifecycle fencing (§12).
- First benchmark suite.
- Go parity for the same conformance cases before the phase is called complete.

## Phase 2 — SQLite artifacts, lifecycle, and privacy

See `PLAN.md` §6: Online Backup API / `VACUUM INTO`, canonical `tdba1` / `tdbtar1` streaming artifacts, archive/export/download grants/restore workflows, operational file-set quarantine & purge, and SQLite GDPR erasure propagation in both languages.

## Phase 3 — PostgreSQL

See `PLAN.md` §7. Implement both languages:

- QUERY with mandatory-by-default RLS (§15.1).
- SCHEMA with honest namespace isolation (§15.3).
- Strict `pg_advisory_xact_lock_shared` admission, reset discipline, and pool guardrails (§15.4).
- Unified `tenant_schema_state` fleet reconciliation scheduler (§15.5) with direct/session pooling for `tenantdb_migrator`.
- Connection budgeting, export/archive/restore, and PostgreSQL GDPR erasure/PITR suppression.

## Phase 4 — Local SQLite ownership, movement, and redistribution

**Entry gate (`PLAN.md` §8): a named EpicQuest consumer or deployment need with measured scale requirements, documented in an ADR.** Multi-instance SQLite distribution on node-local storage is a parallelism mechanism, not an availability mechanism; if no consumer needs write parallelism beyond one instance, this phase should not start. Until then Phase 1's sharding-ready seams suffice.

Implement same-machine local SQLite registry (`OwnershipStore` / `TenantDirectory`), `PlacementResolver` with epoch invalidation, same-machine copy movement and same-storage handoff, physical shard-group movement for `sqlite-query`, and optional narrow `ForwardingAdapter` primitives.

## Phase 5 — Multi-machine distribution and optional integrations

Implement PostgreSQL `OwnershipStore`, object-storage `tdba1` transfer, multi-machine movement and restore-based failover, registry rebuild scanner, optional Litestream `ReplicationAdapter` certification (or retain out-of-band DR status), Docker Compose examples, and the optional Kubernetes adapter (`PLAN.md` §9). Do not introduce remote SQL execution.

## Phase 6 — Hardening, performance evidence, and release candidate

Implement (`PLAN.md` §10):

- Multi-instance and interference benchmarks, chaos/recovery drills, and capacity validation.
- Security review, runbooks, GDPR/privacy operations guide, and upgrade/compatibility policy.
- Full TypeScript/Go TCK report and release-candidate acceptance.

**Post-Phase-6 Consumer Milestone — Komisar integration:** Demonstrate the full architecture in Komisar and document how other independent EpicQuest applications adopt the library, including the isolation-mode selection guidance of §6.2.

---

# 22. Acceptance criteria

The project is incomplete unless all of the following are demonstrated.

### Existing project analysis

- §0.1 facts verified with commit pins; licenses checked; adaptation decisions recorded in ADRs; unnecessary reinvention avoided — and unnecessary *dependency* avoided.

### Functional

- TypeScript supports SQLite QUERY and DATABASE. Go supports SQLite QUERY and DATABASE.
- TypeScript supports PostgreSQL QUERY and SCHEMA. Go supports PostgreSQL QUERY and SCHEMA.
- Tenant databases are provisioned safely per §12.1.
- Database handles are bounded per §10.3 arithmetic — with numbers, not adjectives.
- Schema reconciliation works per §12 including fan-out semantics.
- The handle lifecycle state machine passes the interleaving conformance cases.

### Cross-language

- Both implementations follow SPEC.md/BINDING.md.
- Shared conformance vectors pass in both languages with identical stable outcomes.
- Databases and registry metadata are compatible per §20.3.
- TypeScript and Go can use databases created by each other.

### Performance

- Database operations execute locally on the owner.
- No per-query network round-trip exists.
- Connection management is bounded with admission control.
- Routing/forwarding overhead benchmarked end-to-end.
- Concurrent tenant databases operate independently; write throughput scales with file count or the premise is re-examined.
- TypeScript event-loop delay measured and within budget under the §16 interference scenarios.

### Distributed (Phases 4–5, when gated in)

- Multiple application instances can own different tenant databases.
- Each database has one active owner — enforced per the §7.1 mechanism stack.
- Stale owners are fenced; `OWNER_FENCED` / `STALE_EPOCH` carries epoch.
- Tenant routing reaches the correct owner; forwarding is at-most-once.
- The §8a protocol is proven never to produce two ACTIVE copies — including the partition-during-movement negative test.
- Ownership changes do not cause split-brain writes.
- Automatic redistribution is demonstrated for planned scale-out and scale-in without Kubernetes, and blocks rather than diverging when a source is unreachable but not verified dead.

### Operations

- Backup and restore work per §13, with restore rehearsals.
- Graceful shutdown works with close deadlines.
- Recovery is documented per §14 including the operator-initiated decision points.
- Metrics are exposed per §17 without tenant-id cardinality explosions.
- Kubernetes examples work and document the node-local storage reality.

---

# 23. Engineering principles

Follow these throughout implementation:

1. Research before building — but decide once the evidence exists; this document now embodies the research.
2. Reuse before reinventing — and verify before reusing: pattern extraction from inspected source beats blind dependency on immature projects.
3. SQLite is the architectural foundation.
4. TypeScript and Go are equally important.
5. Shared specifications take precedence over duplicated assumptions — SPEC.md + BINDING.md + TCK is the contract machinery.
6. PostgreSQL is an independent adapter.
7. Each SQLite database has one active owner.
8. An application instance may manage many tenant databases.
9. Normal SQL execution is local.
10. No remote protocol per SQL query.
11. No distributed locks for normal SQLite writes — and no TTL leases for ownership.
12. No unsafe multi-node shared WAL storage — and no same-node multi-instance co-mounting either.
13. No unlimited connection pools — budgets are arithmetic, not adjectives.
14. No default tenant when context is missing.
15. No false claims about isolation — every mode is labelled with its actual enforcement boundary.
16. Do not duplicate schema-reconciler.
17. Do not force PostgreSQL into SQLite's ownership architecture.
18. Benchmark before making performance claims — and never weaken durability silently for numbers.
19. Use proven coordination mechanisms — PostgreSQL CAS is the organization's proven pattern; etcd is not available.
20. Make failures explicit and fail closed.
21. Single-copy storage is the correctness foundation — every operation creating a second copy follows §8a.
22. The library provides primitives; applications own the request-forwarding mechanism.
23. Kubernetes is an optional adapter, never a core dependency.
24. Ownership redistribution never assumes bytes move with metadata; local handoff, verified copy, or verified restore precedes target activation.
25. Local persistent storage and single-owner SQLite are deliberate compromises chosen for latency and integrity, not limitations to be hidden.

Do not prematurely introduce:

- A general-purpose ORM.
- A SQL parser that automatically rewrites arbitrary queries.
- A custom consensus algorithm.
- A custom replication system without a justified need — Litestream exists.
- One application instance per tenant.
- Unlimited connections.
- An unnecessary remote SQL execution service.
- Multi-instance SQLite distribution before a measured consumer exists.

---

# 24. Final instructions to the agent

You are an independent architecture and implementation agent.

Challenge assumptions when research demonstrates a better solution — including assumptions in this document, provided the challenge is recorded in an ADR with evidence.

The external investigation is complete and its conclusions are pre-committed (§0–§3): the candidates are pattern sources, not foundations. The most valuable external artifact for implementation study is sirannon-db's TypeScript driver internals; the most valuable process artifact is schema-reconciler's SPEC+BINDING+TCK machinery; the most valuable correctness references are golite's deletion lifecycle and dbx's cache state machine.

Start with the Phase 0 remainder (verification pins, licenses, threat model, ADRs).

Deliver the embedded SQLite runtime in both languages first (with lifecycle/artifacts/GDPR and PostgreSQL immediately following per `PLAN.md` Phases 1–3), and treat multi-instance SQLite distribution as a gated expansion (Phases 4–5) — not the center of gravity.

The final product must provide:

- SQLite QUERY and DATABASE isolation.
- PostgreSQL QUERY and SCHEMA isolation with honest enforcement labels.
- Native TypeScript and Go implementations passing one conformance suite.
- Bounded SQLite database lifecycle management per the state machine and resource arithmetic.
- Tenant-aware routing primitives.
- One active owner per SQLite database file.
- Multi-instance tenant-affinity execution (Phases 4–5, gated).
- schema-reconciler integration.
- Reliable testing, performance benchmarks and operational documentation honest about the deployment target.

**The objective is not to write another SQLite tenant manager. It is to assemble and extend the best existing ideas into a dependable, reusable EpicQuest database runtime with minimal unnecessary invention — and to be honest about exactly which guarantees it does and does not provide.**
