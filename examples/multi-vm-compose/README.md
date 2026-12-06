# multi-vm-portable Docker Compose example

This example demonstrates the Phase 5 portable multi-machine control-plane topology with stable service and volume names:

- `registry-postgres`: PostgreSQL 18 canonical ownership/tenant/instance registry
- `object-store`: S3-compatible artifact object storage endpoint
- `tenantdb-a`, `tenantdb-b`, `tenantdb-c`: independent tenant-db instance processes with distinct durable storage-affinity volumes

Run from this directory:

```sh
docker compose up --build
```

Each tenant-db container migrates the shared PostgreSQL registry schema idempotently, registers its instance identity and storage affinity, persists incarnation evidence on its own named volume, and heartbeats through the PostgreSQL `InstanceDirectory`. Object artifact bytes are intentionally not written by this bootstrap example; Phase 5 artifact publication uses the object-storage transport boundary and the `object-store` service is the stable external substrate for an S3-compatible backend implementation.

The example is a portability/topology demonstration, not a production deployment: credentials are example-only, no application data plane is exposed, and failover remains manual/operator-approved.
