# tenant-db

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![CI](https://github.com/EpicQuest-Studios/tenant-db/actions/workflows/ci.yml/badge.svg)](https://github.com/EpicQuest-Studios/tenant-db/actions/workflows/ci.yml)
[![Docs](https://github.com/EpicQuest-Studios/tenant-db/actions/workflows/pages.yml/badge.svg)](https://epicquest-studios.github.io/tenant-db/)
[![npm](https://img.shields.io/npm/v/%40epicquest-studios%2Ftenant-db?label=npm)](https://www.npmjs.com/package/@epicquest-studios/tenant-db)
[![Go module](https://pkg.go.dev/badge/github.com/EpicQuest-Studios/tenant-db/go.svg)](https://pkg.go.dev/github.com/EpicQuest-Studios/tenant-db/go)

`tenant-db` is a multi-tenant database runtime with native TypeScript and Go implementations. It combines embedded SQLite tenant databases, PostgreSQL tenant isolation modes, schema reconciliation, lifecycle/artifact management, ownership and movement control, privacy workflows, and shared cross-language conformance evidence.

The repository is pre-1.0 alpha software. It is useful for evaluation and integration work, but APIs and formats must not be treated as stable compatibility promises yet.

## What it provides

- **Embedded SQLite per tenant (`sqlite-database`)** with bounded handles, WAL durability defaults, transaction scoping, provisioning, backup, archive/export/restore, deletion, purge, and crash recovery.
- **SQLite shared-table mode (`sqlite-query`)** for physically grouped tenant rows, with honest restrictions around raw SQL, export, erasure, and shared-file forensic remnants.
- **PostgreSQL row isolation (`postgres-query`)** using strict transaction admission, transaction-local tenant context, and database-enforced `ENABLE` + `FORCE ROW LEVEL SECURITY` in the strong profile.
- **PostgreSQL schema isolation (`postgres-schema`)** using provisioned tenant schemas and hardened transaction-local `search_path`, documented honestly as namespace/lifecycle isolation rather than a database privilege boundary.
- **schema-reconciler integration** for declarative schema convergence, version/fingerprint tracking, object filtering, fan-out scheduling, and movement-time schema freezes.
- **Ownership, movement, and redistribution** for SQLite database files: exactly one active owner, epoch fencing, drain/freeze/close discipline, post-freeze complete-copy activation, same-machine handoff, copy movement, restore-based failover, and redistribution barriers.
- **Portable multi-machine distribution** without mandatory Kubernetes: embedded/local registries for small profiles and a PostgreSQL-backed registry plus object-storage artifact transport for multi-machine deployments.
- **Privacy/GDPR primitives** including lifecycle separation, tenant/data-subject erasure workflows, propagation evidence, legal holds, restore-after-erasure suppression, minimized audit records, and streaming encrypted `tdba1` artifacts.
- **TypeScript/Go parity** through one language-neutral specification, canonical control-plane records, shared conformance vectors, stable error codes, and cross-language artifact compatibility.

`tenant-db` is deliberately **not** a general ORM, a remote SQL server, a distributed database, a consensus system, or a Kubernetes operator. SQL executes locally on the owning instance; only whole application requests may be forwarded.

## Architecture overview

```text
application request
        |
        v
authenticated tenant context
        |
        +-----------------------------+
        | routing/placement primitives |  whole-request forwarding when remote
        +-----------------------------+
                        |
                owning application instance
                        |
        +---------------+----------------+
        |                                |
   SQLite data plane              PostgreSQL data plane
   local tenant file(s)           ordinary client/server access
   exactly one active owner       strict lifecycle + RLS/SCHEMA modes
        |                                |
        +---------------+----------------+
                        |
                control plane
   tenant directory, lifecycle records, ownership epochs,
   placement, movement state, artifact catalog, schema units,
   privacy tombstones, audit/observability hooks
                        |
        +---------------+----------------+
        |               |                |
   local registry   PostgreSQL      artifact transport
   / embedded       registry        local FS or object storage
```

Architectural invariants are specified rather than implied:

1. SQLite WAL files live only on local machine storage; active use over network filesystems is forbidden.
2. A SQLite movement unit has exactly one active owner. Registry loss never rescinds existing ownership, but new activation/movement pauses fail closed.
3. Prefetch copies are optimizations only. The activation artifact is a complete post-freeze copy created after write, schema, and replication barriers.
4. PostgreSQL does not use SQLite ownership, routing, or movement machinery; application instances connect directly within an explicit connection budget.
5. Kubernetes is optional. Core and embedded artifacts compile without Kubernetes, cloud, etcd, or orchestrator dependencies.
6. Erasure is not the same as archive retention or deletion. Suppression/tombstones and finite backup/PITR retention evidence are explicit.

The authoritative contract is [`SPEC.md`](SPEC.md). Its final section also preserves the architectural evidence and build-versus-reuse rationale behind these decisions.

## Quick start

Install exact pre-release versions while the project is pre-1.0:

```bash
npm install @epicquest-studios/tenant-db@0.2.0-alpha.0
# or
go get github.com/EpicQuest-Studios/tenant-db/go@v0.2.0-alpha.0
```

### TypeScript: standalone SQLite tenant

Requirements: Node.js `>=24.15.0` (Node 26 LTS preferred).

```typescript
import { parseTenantId, type InstanceId } from "@epicquest-studios/tenant-db";
import { createStandaloneSqliteRuntime } from "@epicquest-studios/tenant-db/controlplane";

const standalone = createStandaloneSqliteRuntime({
  storageRoot: "./tenantdb-data",
  instanceId: "standalone-instance" as InstanceId,
  executionMode: "direct", // production serving normally uses worker/process-lane mode
  maxOpenDatabases: 16,
});

const tenantId = parseTenantId("tenant-alpha");

try {
  await standalone.runtime.provisionTenant({
    tenantId,
    actorRef: "my-application",
    reason: "initial provisioning",
    targetSchemaVersion: 1n,
    desiredSchemaSql: "CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE);",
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

Run the complete example:

```bash
cd typescript
npm ci
npm run build
cd ../examples/standalone
node standalone.mjs
```

More TypeScript usage, driver notes, benchmark commands, and verification details: [`typescript/README.md`](typescript/README.md) and [`typescript/BINDING.md`](typescript/BINDING.md).

### Go: standalone SQLite tenant

Requirements: Go 1.26 or newer.

```go
package main

import (
    "context"

    "github.com/EpicQuest-Studios/tenant-db/go/controlplane"
    "github.com/EpicQuest-Studios/tenant-db/go/sqlite"
)

func run() error {
    ctx := context.Background()
    app, err := controlplane.OpenStandalone(ctx, controlplane.StandaloneConfig{
        StorageRoot: "./tenantdb-data",
        InstanceID:  "standalone-instance",
    })
    if err != nil {
        return err
    }
    defer func() { _ = app.Close(context.Background()) }()

    provisioned, err := app.ProvisionTenant(ctx, controlplane.ProvisionRequest{
        TenantID:            "tenant-alpha",
        TargetSchemaVersion: 1,
        DesiredSchemaSQL:    "CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE);",
        IdempotencyKey:      "provision-tenant-alpha-v1",
        ActorRef:            "my-application",
        Reason:              "initial provisioning",
    })
    if err != nil {
        return err
    }

    db, err := app.OpenTenantDatabase(ctx, provisioned.Tenant.TenantKey)
    if err != nil {
        return err
    }
    defer func() { _ = db.Close() }()

    return db.Transaction(ctx, sqlite.TxOptions{}, func(tx *sqlite.Tx) error {
        _, err := tx.Exec(ctx, "INSERT OR IGNORE INTO items(name) VALUES (?)", "alpha")
        return err
    })
}
```

More Go usage, driver notes, benchmark commands, conformance reports, and verification details: [`go/README.md`](go/README.md) and [`go/BINDING.md`](go/BINDING.md).

## Deployment profiles

| Profile | What it demonstrates | Example | Runbook |
|---|---|---|---|
| `standalone` / `standalone-single-process` | One process, local tenant files, durable embedded registry, local artifacts | [`examples/standalone/`](examples/standalone/README.md) | [`docs/runbooks/standalone.md`](docs/runbooks/standalone.md) |
| `local-multi-process` | Multiple processes on one machine, shared local control-plane registry, owner resolution, authenticated forwarding | [`examples/local-multi-process/`](examples/local-multi-process/README.md) | [`docs/runbooks/local-multi-process.md`](docs/runbooks/local-multi-process.md) |
| `multi-vm-compose` / `multi-vm-portable` | PostgreSQL registry, independent object-storage failure domain, multiple instance agents, real copy movement | [`examples/multi-vm-compose/`](examples/multi-vm-compose/README.md) | [`docs/runbooks/multi-vm.md`](docs/runbooks/multi-vm.md) and [`docs/runbooks/docker-compose.md`](docs/runbooks/docker-compose.md) |
| `kubernetes` (optional) | StatefulSet identity, per-pod RWOP storage, PostgreSQL registry/object storage wiring, termination/drain contract | [`examples/kubernetes/`](examples/kubernetes/README.md) | [`docs/runbooks/kubernetes.md`](docs/runbooks/kubernetes.md) |

Examples are executable reference shapes, not production certification. Production forwarding/RPC boundaries, secrets, TLS/authentication, object-store policies, PostgreSQL roles, backup retention, and capacity budgets remain deployment responsibilities.

## Documentation index

### Normative and language documentation

- [`SPEC.md`](SPEC.md) — single authoritative shared specification: core contracts, SQLite engine, PostgreSQL engine, ownership/movement/redistribution, multi-machine distribution, privacy/GDPR, security, deployment, conformance, acceptance invariants, and design rationale.
- [`typescript/README.md`](typescript/README.md) — TypeScript orientation, API usage, runtime/driver notes, verification, and benchmarks.
- [`typescript/BINDING.md`](typescript/BINDING.md) — normative TypeScript API and representation binding.
- [`go/README.md`](go/README.md) — Go orientation, API usage, runtime/driver notes, verification, and benchmarks.
- [`go/BINDING.md`](go/BINDING.md) — normative Go API and representation binding.
- [`spec/conformance/README.md`](spec/conformance/README.md) — vector format, applicability matrix, deterministic concurrency rules, and report contract.
- [`spec/conformance/traceability.md`](spec/conformance/traceability.md) — specification-section-to-stable-test-ID matrix.

### Operations and evidence

- [`docs/benchmarks.md`](docs/benchmarks.md) — consolidated measured TypeScript and Go benchmark evidence with environment metadata and future-target separation.
- [`docs/capacity-guidance.md`](docs/capacity-guidance.md) — SQLite handle/memory/file-descriptor, PostgreSQL connection, and artifact-storage budgeting.
- [`docs/gdpr-operations.md`](docs/gdpr-operations.md) — controller responsibilities versus tenant-db privacy primitives.
- [`docs/versioning-policy.md`](docs/versioning-policy.md) — version planes, upgrade/downgrade rules, and compatibility evidence requirements.
- [`docs/residual-risks.md`](docs/residual-risks.md) — risks that remain even when conformance is green.
- [`docs/traceability-matrix.md`](docs/traceability-matrix.md) — implementation-to-conformance evidence summary.
- [`docs/runbooks/`](docs/runbooks/standalone.md) — deployment-specific operational runbooks.
- [`CHANGELOG.md`](CHANGELOG.md) — release notes and compatibility-relevant changes.
- [`docs/RELEASING.md`](docs/RELEASING.md) — exact npm, Go module, GitHub Release, and documentation-site release procedure.
- [`CONTRIBUTING.md`](CONTRIBUTING.md) — development setup, verification expectations, and repository invariants.
- [`SECURITY.md`](SECURITY.md) — private vulnerability reporting and supported-version policy.

## Repository layout

```text
SPEC.md                  authoritative shared specification
typescript/              TypeScript implementation, tests, benchmarks, binding docs
go/                      Go implementation, tests, benchmarks, binding docs
spec/conformance/        shared vector schemas, vectors, and traceability
scripts/                 repository-wide module-boundary, markdown, documentation, and release checks
examples/                deployment-profile examples
docs/                    operations, capacity, privacy, risks, versioning, benchmarks
```

## Verification

Use disposable databases only. PostgreSQL tests and benchmarks must never point at production data.

### Repository module DAG

```bash
node scripts/check-module-dag.mjs
```

### TypeScript

```bash
cd typescript
npm ci
npm run build
TENANTDB_PG_URL=postgres://postgres:postgres@127.0.0.1:55432/tenantdb npm test
```

Additional strict checks:

```bash
npm run typecheck
npm run check:boundaries
```

### Go

```bash
cd go
go build ./...
go vet ./...
TENANTDB_PG_URL=postgres://postgres:postgres@127.0.0.1:55433/tenantdb go test -race -count=1 ./...
```

### Benchmarks

TypeScript:

```bash
cd typescript
npm run build
TENANTDB_PG_URL=postgres://postgres:postgres@127.0.0.1:55432/tenantdb \
  TENANTDB_BENCHMARK_JSON_OUT=/tmp/tenantdb-ts-phase1-benchmark.json \
  TENANTDB_PHASE6_BENCHMARK_JSON_OUT=/tmp/tenantdb-ts-phase6-benchmark.json \
  npm run bench
```

Go:

```bash
cd go
go test ./benchmarks -run '^$' -bench . -benchtime=20x
go test -bench=. -benchmem -benchtime=500ms ./sqlite ./controlplane ./routing
TENANTDB_PG_URL=postgres://postgres:postgres@127.0.0.1:55433/tenantdb \
  go test -bench=. -benchmem -benchtime=500ms ./postgres
```

Measured results and their limitations are consolidated in [`docs/benchmarks.md`](docs/benchmarks.md).

## Security and privacy posture

tenant-db minimizes observability data by design: raw tenant IDs, SQL text, bind values, row payloads, artifact bytes, and key material do not belong in logs, metrics, traces, errors, object keys, or download URLs. It supplies encryption, key-custody, audit, erasure-suppression, retention, and evidence primitives. It does not by itself make an application GDPR-compliant or replace application authorization, subject discovery, legal review, secret management, TLS/RPC policy, backup governance, or provider controls.

## Release status

This is Draft/alpha software (`0.2.0-alpha.0` in TypeScript, pre-1.0 in Go). Kubernetes is optional and is not required by core or embedded artifacts. Deployment, compatibility, capacity, privacy, and failover claims require the executable evidence cited in the documentation; examples are not production certification.

Releases use synchronized primary `vX.Y.Z` tags and Go submodule `go/vX.Y.Z` tags. See [`CHANGELOG.md`](CHANGELOG.md) for release notes and [`docs/RELEASING.md`](docs/RELEASING.md) for the complete publication and verification procedure.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
