# standalone-single-process example

This example runs the complete SQLite tenant runtime in one OS process. It uses the durable embedded SQLite control-plane registry at `<storageRoot>/controlplane/registry.db`, local tenant database files, and the local immutable artifact transport under `<storageRoot>/artifacts`.

## Prerequisites

```sh
cd ../../typescript
npm ci
npm run build
cd ../examples/standalone
```

Node.js 24.15+ or 26.x is required because the runtime uses `node:sqlite`.

## Run

```sh
node standalone.mjs
```

Expected output is a JSON object with `"ok": true`, the generated `databaseId`, `ownerInstanceId: "standalone-instance"`, and one row (`alpha`). The temporary root is deleted by default. To retain and inspect the state:

```sh
TENANTDB_ROOT=/tmp/tenantdb-standalone node standalone.mjs --keep
ls /tmp/tenantdb-standalone/controlplane/registry.db
TENANTDB_ROOT=/tmp/tenantdb-standalone node standalone.mjs
```

`TENANTDB_STANDALONE_ROOT` remains accepted as a backwards-compatible alias. The second invocation uses the same fixed idempotency key (`standalone-demo-provision-v1`) and returns the same tenant/database incarnation rather than duplicate-provisioning it; the example row insert is also idempotent, so both runs report exactly one `alpha` row.

## Validation commands

```sh
node standalone.mjs | tee /tmp/standalone-example.json
node -e 'const x=require("/tmp/standalone-example.json"); if(!x.ok||x.ownerInstanceId!=="standalone-instance") process.exit(1)'
```
