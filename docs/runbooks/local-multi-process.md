# Runbook: local-multi-process

Reference implementation: `examples/local-multi-process/`. It starts two real OS processes sharing one durable SQLite control-plane registry while using disjoint instance data roots and authenticated one-hop forwarding.

## Configuration shape

Each worker uses:

```js
openLocalSqliteControlPlaneRegistry({
  path: "<root>/controlplane/registry.db",
  selfInstanceId: "instance-a", // unique per process
})
new SqliteTenantRuntime({
  storageRoot: "<root>/instance-a",
  instanceId: "instance-a",
  tenantDirectory: registry.tenantDirectory,
  ownershipStore: registry.ownershipStore,
  executionMode: "worker",
})
```

Routing requires the same strong forwarding secret in every process, an additional application/authenticated RPC boundary, distinct instance endpoint URLs, and `CachedPlacementResolver` wired to the shared tenant/ownership/instance directories.

## Startup order

1. Create `<root>/controlplane` and instance-specific `<root>/<instanceId>` directories on real local storage.
2. Seed exactly one placement namespace in the shared registry (the example parent does this before spawning workers).
3. Start each worker process and bind its HTTP/RPC endpoint.
4. Register the instance with unique `instanceId`, fresh `incarnationId`, real `storageAffinity`, endpoint, and storage-identity metadata.
5. Verify `/health` on every process.
6. Provision tenants through the intended owner process using unique idempotency keys.
7. Enable client admissions only after placement resolution returns the expected owner.

Exact smoke command:

```sh
cd typescript && npm ci && npm run build
cd ../examples/local-multi-process
node local-multi-process.mjs
```

Healthy output contains `forwardedBy: "instance-b"`, `executedBy: "instance-a"`, and `markerValidated: true`.

## Health/readiness criteria

- every process has a distinct logical `instanceId` and live endpoint registration;
- `instance_records` contain no duplicate storage identity for two active incarnations;
- routed writes to a non-owner return/execute `forward-once`, never a second local write;
- HMAC forwarding failures are closed (`TENANT_UNAUTHORIZED`/`OWNER_MOVED`), never silently retried as a fresh write;
- replay-cache exhaustion returns `RESOURCE_EXHAUSTED` and blocks admission until capacity is reviewed.

## Failure decision tree

1. Non-owner receives SQL: resolve placement and forward once with tenant/endpoint-bound evidence. If already marked forwarded, fail `OWNER_MOVED` rather than loop.
2. Owner process crashes: stop dependent admissions. Do not declare death from heartbeat absence. Restart same logical instance or collect accepted high-assurance death evidence before failover.
3. Registry lock/busy: retry briefly; persistent lock means inspect process count and stale endpoints. Never copy or manually edit registry rows while writers are active.
4. Marker validation failure: treat as authentication/ownership attack or misconfiguration; revoke/rotate the forwarding secret if ownership is correct.
5. Storage identity mismatch: fail closed. Do not reuse the instance identity until the realpath/device/inode evidence is reconciled.

## Rollback/checkpoints

Before process upgrade: stop admissions, finish/abort movements, drain handles, record registry/tenant versions and endpoint/instance records, terminate one process at a time, and verify no `running` lifecycle operations. Roll back process binaries without changing logical instance identity only when storage identity is unchanged; otherwise follow failover/rebuild procedures.

## Validation commands

```sh
node examples/local-multi-process/local-multi-process.mjs | tee /tmp/local-multi-process.json
node --input-type=module -e 'import {readFileSync} from "node:fs"; const x=JSON.parse(readFileSync("/tmp/local-multi-process.json","utf8")); if(!x.ok||x.forwardedBy!=="instance-b"||x.executedBy!=="instance-a"||!x.markerValidated) process.exit(1)'
```
