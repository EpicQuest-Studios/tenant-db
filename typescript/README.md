# tenant-db TypeScript implementation

`@epicquest-studios/tenant-db` is the TypeScript implementation of the shared tenant-db contract. It provides embedded SQLite tenant databases, PostgreSQL QUERY/SCHEMA tenant data access, lifecycle/artifact/privacy control-plane services, ownership and movement primitives, schema-reconciler integration, and the shared conformance runner.

The behavioral source of truth is [`../SPEC.md`](../SPEC.md). The normative TypeScript API mapping is [`BINDING.md`](BINDING.md). This README is the practical orientation and verification guide.

## Status and runtime requirements

| Item | Current contract |
|---|---|
| Package | `@epicquest-studios/tenant-db` |
| Version | `0.2.0-alpha.0` (pre-1.0; no compatibility promise yet) |
| Node.js | `>=24.15.0`; Node 26 LTS preferred |
| Module format | strict TypeScript source compiled to standards ESM |
| SQLite driver | built-in `node:sqlite` behind the SQLite adapter |
| PostgreSQL driver | `postgres` (postgres.js) `4.1.1`, confined to the PostgreSQL backend |
| Test runner | `node:test` |
| PostgreSQL reference | PostgreSQL 18 for integration/conformance evidence |

Do not use a production PostgreSQL database for tests. Use a disposable PostgreSQL 18 instance.

## Installation

```bash
npm install @epicquest-studios/tenant-db@0.2.0-alpha.0
```

Pin exact pre-release versions. The package is standards ESM and includes type declarations. Its SQLite/PostgreSQL migration paths embed the pinned schema-reconciler `0.11.0` runtime in `dist/vendor/schema-reconciler/`, so consumers do not need to configure the schema-reconciler static registry. The remaining runtime dependencies are ordinary npm packages pinned in `package.json`.

## Package layout

Canonical subpath exports are:

- `@epicquest-studios/tenant-db` — identifiers, canonical JSON, records, errors, call options, artifact envelopes, SPI/ports;
- `/sqlite` — SQLite execution backend, handles, transactions, lifecycle, backup/restore, metadata, logical export;
- `/postgres` — PostgreSQL runtime/control/migration/artifact/privacy/registry implementations;
- `/ownership`, `/placement`, `/routing` — ownership validation, placement geometry/resolution, authenticated whole-request forwarding primitives;
- `/transfer` — streaming artifact transports, object storage, key-provider utilities;
- `/reconciler` — schema-reconciler integration boundary;
- `/controlplane` — composition roots, tenant directory/registry, lifecycle, movement, redistribution, failover, and recovery services;
- `/testing` — shared-vector TCK runner and deterministic test hooks;
- `/k8s` and `/adapters/litestream` — optional integrations that embedded applications do not need.

## SQLite quick start

The standalone composition root wires the durable embedded control-plane registry, local artifact transport, ownership validation, and SQLite runtime for the `standalone-single-process` profile:

```typescript
import { parseTenantId, type InstanceId } from "@epicquest-studios/tenant-db";
import { createStandaloneSqliteRuntime } from "@epicquest-studios/tenant-db/controlplane";

const standalone = createStandaloneSqliteRuntime({
  storageRoot: "./tenantdb-data",
  instanceId: "standalone-instance" as InstanceId,
  executionMode: "direct", // use the default worker/process-lane mode for serving traffic
  maxOpenDatabases: 16,
});

const tenantId = parseTenantId("tenant-alpha");

try {
  await standalone.runtime.provisionTenant({
    tenantId,
    actorRef: "my-application",
    reason: "initial tenant provisioning",
    targetSchemaVersion: 1n,
    desiredSchemaSql: `
      CREATE TABLE items(
        id INTEGER PRIMARY KEY,
        name TEXT NOT NULL UNIQUE
      );
    `,
  }, "provision-tenant-alpha-v1");

  const rows = await standalone.runtime.withTenant(tenantId, async (db) => {
    return db.transaction(async (tx) => {
      await tx.execute("INSERT OR IGNORE INTO items(name) VALUES (?)", ["alpha"]);
      return tx.query("SELECT id, name FROM items ORDER BY id");
    });
  });

  console.log(rows);
} finally {
  await standalone.runtime.close();
}
```

A complete runnable version is in [`../examples/standalone/`](../examples/standalone/README.md).

### SQLite execution modes

- `worker` is the serving default. Each open tenant database receives a dedicated terminable OS-process lane, preserving per-database serialization and providing a hard cancellation/drain boundary for synchronous `node:sqlite` work. The lane count is bounded by `maxOpenDatabases`; raw SQLite driver objects never cross lane boundaries.
- `direct` runs synchronously in the caller process/thread and is appropriate for tests, CLIs, low-concurrency embedding, and examples. It cannot preempt a blocked native SQLite call on the caller thread.

Important defaults include `maxOpenDatabases: 128`, idle close after five minutes, 32 cached statements per database, a process-wide statement-cache cap of 2048, 30-second maximum read/write transaction durations, WAL mode, `synchronous=FULL`, busy behavior bounded to five seconds, and `cache_size=-1024` per connection. Treat these as correctness/resource starting points, not free capacity promises; see [`../docs/capacity-guidance.md`](../docs/capacity-guidance.md).

## PostgreSQL usage

PostgreSQL is independent of SQLite ownership and movement. Every tenant-scoped operation — including a single-statement read — executes inside a transaction on a pinned connection with strict lifecycle admission and transaction-local tenant context.

```typescript
import { parseTenantId, type TenantKey } from "@epicquest-studios/tenant-db";
import { createPostgresTenantRuntime } from "@epicquest-studios/tenant-db/postgres";

// Provisioning is control-plane work completed before this data-plane example.
declare const provision: {
  readonly tenant: {
    readonly tenantKey: TenantKey;
  };
};

const tenantId = parseTenantId("tenant-alpha");

const pg = createPostgresTenantRuntime({
  connection: {
    url: process.env.TENANTDB_PG_URL!,
    applicationName: "my-application",
    maxConnections: 4,
    statementTimeoutMs: 15_000,
    lockTimeoutMs: 5_000,
    idleInTransactionSessionTimeoutMs: 30_000,
  },
  isolation: "postgres-query",
});

try {
  await pg.withTenant({
    tenantId,
    tenantKey: provision.tenant.tenantKey, // canonical UUIDv7 TenantKey from control-plane provisioning
    authenticatedPrincipalRef: "user-or-service-principal",
  }, async (db) => {
    await db.execute(
      "INSERT INTO items(tenant_id, name) VALUES (nullif(current_setting('tenantdb.tenant_key', true), '')::uuid, $1)",
      ["alpha"],
    );
  });
} finally {
  await pg.close();
}
```

The `provision` declaration represents an already completed application/control-plane provisioning result; it is not a shortcut past PostgreSQL provisioning. This snippet shows the data-plane shape after the PostgreSQL control schema, roles, tenant lifecycle row, RLS policy, and schema migration have been provisioned. PostgreSQL operational requirements are substantial and normative: role/grant separation, `FORCE ROW LEVEL SECURITY`, strict lifecycle admission, session reset discipline, pooler compatibility, connection budgeting, schema-state scheduling, and privacy controls. Read `SPEC.md` §18 before composing a production deployment.

Strong isolation is the default. Weakening SQL admission or reset behavior requires explicit unsafe configuration and is outside the strong-isolation conformance profile.

## Lifecycle, artifacts, and privacy

The TypeScript control plane implements idempotent provisioning, archive/export/download grants, staged restore, deletion/purge, erasure suppression, artifact encryption/compression, local/object artifact transport, movement, redistribution, failover policy, and registry recovery. Large artifacts stream as `AsyncIterable<Uint8Array>`; plaintext key material remains behind `KeyProvider` boundaries.

Privacy APIs provide evidence and suppression primitives, not automatic legal compliance. Applications remain responsible for subject discovery, lawful basis, proportionality, controller/processor decisions, and delivered export copies. See [`../docs/gdpr-operations.md`](../docs/gdpr-operations.md).

## Verification

From the repository root:

```bash
cd typescript
npm ci
npm run typecheck
npm run build
TENANTDB_PG_URL=postgres://postgres:postgres@127.0.0.1:55432/tenantdb npm test
npm run check:boundaries
cd ..
node scripts/check-module-dag.mjs
```

`npm test` itself builds first and compiles the test tree. `TENANTDB_PG_URL` must point at a disposable PostgreSQL 18 database. PostgreSQL-dependent tests require that variable; do not use production data.

## Benchmarks

```bash
cd typescript
npm run build
TENANTDB_PG_URL=postgres://postgres:postgres@127.0.0.1:55432/tenantdb \
  TENANTDB_BENCHMARK_JSON_OUT=/tmp/tenantdb-ts-phase1-benchmark.json \
  TENANTDB_PHASE6_BENCHMARK_JSON_OUT=/tmp/tenantdb-ts-phase6-benchmark.json \
  npm run bench
```

The two output paths must be distinct. Results are single-environment measurements, not service-level objectives. Current consolidated measurements, exact hardware/runtime metadata, and limitations are in [`../docs/benchmarks.md`](../docs/benchmarks.md).

## Additional documentation

- Normative TypeScript API binding: [`BINDING.md`](BINDING.md)
- Shared specification: [`../SPEC.md`](../SPEC.md)
- Conformance vectors and report contract: [`../spec/conformance/README.md`](../spec/conformance/README.md)
- TypeScript benchmark harness notes: [`benchmarks/README.md`](benchmarks/README.md)
- Deployment examples: [`../examples/`](../examples/standalone/README.md)
- Release procedure: [`../docs/RELEASING.md`](../docs/RELEASING.md)
- License: [`LICENSE`](LICENSE)
