# multi-vm-portable Docker Compose example

This example is an operational end-to-end demonstration of the Phase 5 `multi-vm-portable` composition:

- `registry-postgres`: PostgreSQL 18 canonical tenant/ownership/instance registry shared by all nodes
- `object-store`: digest-pinned RustFS `1.0.7` S3-compatible object store (the Docker Hub `minio/minio` repository is no longer pullable)
- `tenantdb-a`, `tenantdb-b`, `tenantdb-c`: independent tenant-db instance processes, each with its own durable SQLite storage-affinity volume and target-agent HTTP endpoint

Run from this directory:

```sh
docker compose up --build
```

`tenantdb-a` acts as the demo leader. It:

1. creates/migrates the shared PostgreSQL control-plane registry;
2. creates the `tenantdb-artifacts` RustFS bucket;
3. provisions a real SQLite tenant database on instance A;
4. runs a durable copy movement to instance B;
5. freezes writes, creates a real canonical `tdba1` movement-final artifact through the dependency-free TypeScript SigV4 S3 backend, publishes immutable bytes at `artifacts/{artifactId}.tdba` plus the manifest sidecar `artifacts/{artifactId}.manifest.json`;
6. asks instance B's target-local agent over HTTP to stage, independently verify, and publish the restored SQLite image only after the PostgreSQL ownership commit; and
7. validates that the placement is active on instance B and emits a machine-readable `demo-complete` log.

Inspect the result with:

```sh
docker compose logs tenantdb-a | grep demo-complete
docker compose logs tenantdb-a | grep copy-movement-complete
```

The artifact locator emitted in `copy-movement-complete` is the flat cross-language object-storage locator (`transport`, `artifactId`, `key`, `versionId`, `manifestKey`, `manifestVersionId`). TypeScript additionally retains compatibility metadata in the same locator object.

Security and production posture: the Compose credentials are example-only, target-agent HTTP is plaintext inside the isolated Compose network, and the demo does not expose an application SQL endpoint. A production multi-machine deployment must place the target-agent boundary behind authenticated RPC/TLS and provision object-store/database credentials through its secret manager.
