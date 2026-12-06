# local-multi-process forwarding example

This example starts **two independent Node.js OS processes** (`instance-a` and `instance-b`) on one machine. They share the durable SQLite control-plane registry (`<root>/controlplane/registry.db`) but have separate tenant data roots and separate HTTP endpoints.

The parent process seeds the placement namespace, starts both workers, provisions a tenant on `instance-a`, then sends SQL to `instance-b`. `instance-b` resolves placement as remote, mints a tenant/endpoint-bound HMAC forwarding marker with `OwnershipRouter`, and forwards once to `instance-a`. `instance-a` validates the marker and replay cache through `InProcessForwardingAdapter` before executing SQL locally. The output proves `forwardedBy: instance-b`, `executedBy: instance-a`, and `markerValidated: true`.

## Prerequisites

```sh
cd ../../typescript
npm ci
npm run build
cd ../examples/local-multi-process
```

## Run

```sh
node local-multi-process.mjs
```

Expected output contains `"ok": true`, `"route"` evidence in the worker flow, `"forwardedBy": "instance-b"`, `"executedBy": "instance-a"`, and the inserted row. To retain the shared registry and tenant files:

```sh
TENANTDB_MULTIPROCESS_ROOT=/tmp/tenantdb-multi node local-multi-process.mjs
```

The example internal token and forwarding secret are demonstration-only fixed strings. Production deployments must source both from a secret manager and terminate authenticated/TLS-protected RPC at the forwarding boundary.

## Validation command

```sh
node local-multi-process.mjs | tee /tmp/local-multi-process.json
node --input-type=module -e 'import {readFileSync} from "node:fs"; const x=JSON.parse(readFileSync("/tmp/local-multi-process.json","utf8")); if(!x.ok||x.forwardedBy!=="instance-b"||x.executedBy!=="instance-a"||!x.markerValidated) process.exit(1)'
```
