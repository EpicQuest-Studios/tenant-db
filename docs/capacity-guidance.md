# Production capacity guidance

Capacity is explicit configuration plus measured headroom, not an unlimited implementation promise. Phase 6 tests validate enforcement points in `typescript/test/integration/phase6-capacity.test.ts`; they do not establish a universal tenant count.

## SQLite memory, handles, and file descriptors

- Set `maxOpenDatabases` deliberately (default 128). When exhausted, new acquisitions fail with retryable `HANDLE_EXHAUSTED` rather than opening unbounded files.
- Every open SQLite database may consume a main file plus WAL/SHM sidecars, page cache memory, one mutex/generation record, and in worker mode one OS-process lane. Budget all three resources together.
- Use `idleCloseMs` to close idle handles. Do not rely on process garbage collection for file descriptors.
- Treat `worker` execution as process isolation, not a memory-free abstraction. Process count must be bounded by `maxOpenDatabases` and OS process/memory limits.
- The Phase 6 validation opens two tenants with `maxOpenDatabases: 1`, proves the second concurrent acquisition fails, and repeats 20 tiny open/write/close cycles while checking descriptor and heap growth. Production validation should repeat the same shape at expected tenant sizes.

## PostgreSQL connections

Compute server connection demand before deployment:

```text
sum(max application instances * sum(pool maxServerConnections))
+ reconciliationWorkers * connectionsPerReconcile
+ backgroundJobs + migrations + backupOperatorConnections + otherApplications
< maxConnections - superuserReservedConnections - headroom
```

Use `evaluatePostgresConnectionBudget` / `assertPostgresConnectionBudget` and periodically compare the declaration with `observePostgresConnectionUtilization`. Include autoscaling maxima, not normal replica counts. Pooler behavior depends on release mode; unsafe/no-reset modes are not production tenant-runtime defaults.

The Phase 6 test validates a passing declaration, an intentionally impossible declaration, and real PostgreSQL 18 observed utilization. Example: four autoscaled API instances x four runtime connections plus one worker x two connections, two reconciliation workers using two connections each, two background, one migration, two backup, and five other connections require 32 server connections before headroom.

## Artifact/object storage

Artifact bytes are streamed and immutable, but object-version retention, multipart staging, legal holds, and backup/PITR windows consume storage independently. Capacity plans must include artifact count, average compressed/uncompressed bytes, retained object versions, staging concurrency, and cleanup lag. Multipart part size must be at least 5 MiB; larger parts reduce request count but increase memory/retry granularity.

## Operational rule

A release or deployment is capacity-valid only when its measured p95/p99 utilization remains below configured handle, file-descriptor, memory, connection, storage, and object-version budgets with explicit headroom. Never convert the single-machine measurements in `docs/benchmarks.md` directly into production limits.
