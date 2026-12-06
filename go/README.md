# tenant-db Go implementation

`github.com/EpicQuest-Studios/tenant-db/go` is the Go implementation of the shared tenant-db contract. It provides embedded SQLite tenant databases, PostgreSQL QUERY/SCHEMA tenant data access, lifecycle/artifact/privacy control-plane services, ownership and movement primitives, schema-reconciler integration, and shared conformance runners.

The behavioral source of truth is [`../SPEC.md`](../SPEC.md). The normative Go API mapping is [`BINDING.md`](BINDING.md). This README is the practical orientation and verification guide.

## Status and toolchain requirements

| Item | Current contract |
|---|---|
| Module | `github.com/EpicQuest-Studios/tenant-db/go` |
| Version | pre-1.0; no compatibility promise yet |
| Go minimum | Go 1.26 (`go.mod` uses `go 1.26.0`) |
| SQLite driver | `modernc.org/sqlite` behind the SQLite package |
| PostgreSQL driver | `github.com/jackc/pgx/v5` with `pgxpool` |
| PostgreSQL parser | `github.com/pganalyze/pg_query_go/v6` inside the PostgreSQL backend boundary |
| Compression adapter | `github.com/klauspost/compress/zstd` outside `core` |
| PostgreSQL reference | PostgreSQL 18 for integration/conformance evidence |

`core` itself uses only the Go standard library. Database drivers, schema-reconciler packages, compression, and optional adapters remain behind their module boundaries.

## Installation

Go releases use the repository submodule tag convention `go/vX.Y.Z`; the version query itself omits the `go/` prefix:

```bash
go get github.com/EpicQuest-Studios/tenant-db/go@v0.2.0-alpha.0
```

Pin exact pre-release versions. The Go module is pre-1.0 and does not yet make a compatibility promise.

## Package layout

- `core` — identifiers, canonical JSON, records, typed errors, call/page types, artifact envelopes, SPI/ports;
- `sqlite` — SQLite engine, handle lifecycle, transactions, backup, provisioning, metadata, logical export, local registry;
- `postgres` — PostgreSQL runtime/control/migrator adapters, RLS/SCHEMA enforcement, lifecycle/privacy/artifact operations, registry implementations;
- `ownership`, `placement`, `routing` — ownership validation/failover, placement geometry/resolution, authenticated whole-request forwarding primitives;
- `transfer` — local filesystem and S3-compatible artifact transports plus movement-state helpers;
- `reconciler` — schema-reconciler integration hooks;
- `controlplane` — standalone composition, lifecycle/archive/export/delete/restore/privacy, movement, redistribution, failover, registry recovery;
- `k8s` — optional Kubernetes adapter;
- `tck` and `conformance` — shared-vector runners, deterministic test hooks, package-boundary/security conformance tests;
- `benchmarks` — Go benchmark entry points and machine-readable benchmark output.

## SQLite quick start

`controlplane.OpenStandalone` wires the `standalone-single-process` profile: a durable embedded SQLite registry, ownership validation, local artifact transport, and the SQLite handle manager.

```go
package main

import (
    "context"
    "fmt"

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
        Reason:              "initial tenant provisioning",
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
        if _, err := tx.Exec(ctx, "INSERT OR IGNORE INTO items(name) VALUES (?)", "alpha"); err != nil {
            return err
        }
        return tx.Query(ctx, "SELECT id, name FROM items ORDER BY id", nil, func(rows *sqlite.Rows) error {
            for rows.Next() {
                var id int64
                var name string
                if err := rows.Scan(&id, &name); err != nil {
                    return err
                }
                fmt.Println(id, name)
            }
            return rows.Err()
        })
    })
}
```

SQLite tenant facades are lease-scoped. `Close` releases the typed lease; use after close fails before touching the driver. Transactions pin one connection, use `BEGIN IMMEDIATE` for read-write work, and implement nested logical transactions as savepoints. The initial correctness profile uses `MaxOpenConns(1)` and `MaxIdleConns(1)` per tenant database.

Default resource limits mirror the shared specification: at most 128 open databases, five-minute idle close, 32 cached statements per database and 2048 process-wide, 30-second maximum read/write transaction durations, WAL mode, `synchronous=FULL`, bounded busy behavior, and conservative memory settings. Capacity is explicit; see [`../docs/capacity-guidance.md`](../docs/capacity-guidance.md).

## PostgreSQL usage

PostgreSQL does not use SQLite ownership, routing, file movement, or local storage affinity. The Go `postgres` package composes runtime, control, and migrator roles. Every tenant operation pins a connection, starts a transaction, performs strict lifecycle admission with the transaction-scoped advisory lock, installs the transaction-local tenant key, and enforces the closed strong SQL profile by default.

The package-level shape is:

```go
cluster, err := postgres.OpenCluster(ctx, postgres.Config{
    RuntimeURL:  runtimeURL,
    ControlURL:  controlURL,
    MigratorURL: migratorURL,
    Isolation:   core.IsolationPostgresQuery,
    ReleaseMode: postgres.ReleaseStrict,
    PoolerMode:  postgres.PoolerDirect,
    Production:  true,
})
if err != nil {
    return err
}
defer func() { _ = cluster.Close() }()

runtime := cluster.Runtime()
// Use runtime with a provisioned TenantReference through the transaction APIs
// documented in BINDING.md and exercised by go/postgres integration tests.
```

This is intentionally not a complete provisioning example: production use first requires the control schema, role/grant matrix, lifecycle row, RLS policy, connection budget, and schema migration described normatively in `SPEC.md` §18. See `go/postgres/*_test.go` for executable end-to-end setup patterns against disposable databases.

Strong RLS-backed QUERY mode is the default conformance profile. SCHEMA mode is namespace/lifecycle isolation with hardened transaction-local `search_path`, not a database privilege boundary. Unsafe raw SQL, no-reset pooling, and transaction poolers are tightly restricted and fail closed when the selected profile cannot prove safety.

## Lifecycle, artifacts, and privacy

The Go control plane implements idempotent provisioning, backup/archive/export/download grants, staged restore, deletion/purge, erasure suppression, encrypted/compressed artifact streaming, movement, redistribution, failover, and registry recovery. Artifact payload APIs are `io.Reader`/`io.Writer` streams; key material remains behind `core.KeyProvider` custody boundaries.

Privacy APIs provide evidence and suppression primitives, not automatic legal compliance. Applications remain responsible for subject discovery, lawful basis, proportionality, controller/processor decisions, and delivered export copies. See [`../docs/gdpr-operations.md`](../docs/gdpr-operations.md).

## Verification

From the repository root:

```bash
cd go
go build ./...
go vet ./...
TENANTDB_PG_URL=postgres://postgres:postgres@127.0.0.1:55433/tenantdb go test -race -count=1 ./...
```

`TENANTDB_PG_URL` must reference a disposable PostgreSQL 18 database. PostgreSQL integration tests skip or fail according to their explicit guards when the variable is absent; never point them at production data.

Useful focused checks:

```bash
go test ./conformance -run TestModuleImportDAG -count=1
go test ./core ./sqlite ./controlplane ./routing -count=1
```

## Conformance reports

```bash
cd go
go run ./tck/cmd/core0report -out /tmp/go-core0-report.json ../spec/conformance/vectors/core
go run ./tck/cmd/sqlite1report -out /tmp/go-sqlite1-report.json ../spec/conformance/vectors/sqlite
go run ./tck/cmd/sqlite2report -out /tmp/go-sqlite2-report.json ../spec/conformance/vectors/sqlite2
go run ./tck/cmd/phase4report -out /tmp/go-phase4-report.json ../spec/conformance/vectors/phase4
go run ./tck/cmd/phase5report -out /tmp/go-phase5-report.json ../spec/conformance/vectors/phase5
TENANTDB_PG_URL=postgres://postgres:postgres@127.0.0.1:55433/tenantdb \
  go run ./tck/cmd/postgresreport -out /tmp/go-postgres-report.json ../spec/conformance/vectors/postgres
```

## Benchmarks

```bash
cd go
go test ./benchmarks -run '^$' -bench . -benchtime=20x
go test -bench=. -benchmem -benchtime=500ms ./sqlite ./controlplane ./routing
TENANTDB_PG_URL=postgres://postgres:postgres@127.0.0.1:55433/tenantdb \
  go test -bench=. -benchmem -benchtime=500ms ./postgres
```

Results are single-environment measurements, not service-level objectives. Consolidated TS/Go measurements, exact hardware/runtime metadata, and limitations are in [`../docs/benchmarks.md`](../docs/benchmarks.md); benchmark JSON details are in [`benchmarks/README.md`](benchmarks/README.md).

## Additional documentation

- Normative Go API binding: [`BINDING.md`](BINDING.md)
- Shared specification: [`../SPEC.md`](../SPEC.md)
- Conformance vectors and report contract: [`../spec/conformance/README.md`](../spec/conformance/README.md)
- Deployment examples: [`../examples/`](../examples/standalone/README.md)
