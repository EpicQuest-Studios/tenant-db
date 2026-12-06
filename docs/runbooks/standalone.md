# Runbook: standalone single process

Use when one application process embeds `SqliteTenantRuntime` and owns local storage.

1. Choose a real local directory (never a symlink) for `storageRoot`; back it with durable storage.
2. Configure `instanceId`, `maxOpenDatabases`, `idleCloseMs`, `workerCount`/execution mode, artifact root, key provider, audit sink, and backup policy.
3. Start with `createStandaloneSqliteRuntime`; ensure startup registry bootstrap succeeds before serving.
4. Provision tenants with idempotency keys and explicit schema fingerprints/versions through schema-reconciler integration.
5. Monitor `poolReport()`, artifact failures, audit sink health, disk free space, file descriptors, memory, and process count.
6. Before shutdown stop admissions, drain leases, close the runtime, and verify `closeVerified` rather than exiting on a timer.
7. Backup/restore drills must include registry plus tenant/artifact data and must rehearse interrupted-operation recovery.

Failure handling: `HANDLE_EXHAUSTED` means capacity eviction could not free an idle database; reduce concurrency or increase a budgeted limit. Registry unavailability is fail-closed. Never copy a live SQLite data file outside the approved online-backup/artifact path.
