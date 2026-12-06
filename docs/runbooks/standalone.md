# Runbook: standalone-single-process

Reference implementation: `examples/standalone/standalone.mjs` and `createStandaloneSqliteRuntime`.

## Configuration shape

```js
createStandaloneSqliteRuntime({
  storageRoot: "/var/lib/tenantdb/standalone", // real local path, never a symlink
  instanceId: "standalone-instance",
  executionMode: "worker",                   // or "direct" for CLI/tests
  maxOpenDatabases: 64,
  artifactTransport, keyProvider, auditSink, // optional but production-recommended
})
```

Durable layout:

- control-plane registry: `<storageRoot>/controlplane/registry.db`
- tenant bytes/metadata: canonical SQLite shard paths under `<storageRoot>`
- artifact staging/publication: `<storageRoot>/artifacts` when the default local transport is used

## Startup order

1. Create/mount the storage filesystem and verify the real path is local durable storage.
2. Build the exact release (`cd typescript && npm ci && npm run build`).
3. Construct `createStandaloneSqliteRuntime` before serving application traffic.
4. Let the first operation start the runtime; treat registry/bootstrap failure as fatal and fail closed.
5. Provision tenants only with unique idempotency keys, explicit actor/reason, schema version, and schema SQL/fingerprint.
6. Enable application admissions only after one validation tenant operation succeeds.

Exact smoke command:

```sh
cd examples/standalone
node standalone.mjs
```

Healthy output contains `"ok": true`, `ownerInstanceId: "standalone-instance"`, a stable `dbt-...` database ID, and the inserted `alpha` row.

## Health/readiness criteria

- process is alive and the runtime close operation has not started;
- control-plane registry file exists and is writable by only the service identity;
- `poolReport()`/handle metrics show open databases below `maxOpenDatabases` and no monotonic descriptor growth;
- artifact operations do not accumulate unexplained `running` lifecycle operations;
- disk free space covers WAL growth plus one full artifact copy of the largest tenant.

## Failure decision tree

1. `HANDLE_EXHAUSTED`: stop admissions; inspect open/leased handles; reduce concurrency or raise a capacity-reviewed `maxOpenDatabases`. Do not kill the process as a first response.
2. `DATABASE_BUSY`: retry with bounded backoff after checking for a long callback transaction or backup contention.
3. Registry I/O/corruption error: stop admissions immediately. Restore registry plus tenant/artifact state from the same backup checkpoint; do not reconstruct ownership by guessing from file names.
4. Process crash during lifecycle work: restart with the same `storageRoot` and `instanceId`, call/enable lifecycle recovery before admissions, inspect lifecycle operations, and retry idempotently.
5. `DATABASE_CORRUPT`: quarantine the tenant, fail closed, restore from verified artifact backup, and preserve evidence for audit.

## Rollback/checkpoints

Before upgrade or destructive maintenance:

1. stop admissions;
2. complete or deliberately abort lifecycle operations;
3. export/backup required tenants and verify artifact digests;
4. record registry schema/version, application version, tenant IDs, database IDs, and artifact IDs;
5. drain/close the runtime and verify clean close.

Rollback only to the exact recorded checkpoint while writes remain stopped. Never copy a live SQLite database file outside the approved backup/artifact path.

## Shutdown validation

```sh
# Application-specific graceful stop, then:
node examples/standalone/standalone.mjs >/tmp/standalone-validation.json
node --input-type=module -e 'const x=require("/tmp/standalone-validation.json"); if(!x.ok) process.exit(1)'
```
