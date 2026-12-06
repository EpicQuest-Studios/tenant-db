# kubernetes StatefulSet example

`tenantdb-statefulset.yaml` contains the tested control-plane shape required for the optional Kubernetes deployment profile:

- a headless `Service` (`clusterIP: None`) so each pod has a stable DNS name;
- a three-replica `StatefulSet` with stable pod identities (`tenantdb-0`, `tenantdb-1`, `tenantdb-2`);
- one `volumeClaimTemplate` per pod using `ReadWriteOncePod` (RWOP), which prevents another pod from concurrently attaching a tenant data volume;
- ordered rolling replacement and TCP readiness/liveness probes for the target-agent port;
- the PostgreSQL registry, object-storage, storage-affinity, incarnation, and peer environment contract read by `examples/multi-vm-compose/instance.mjs`.

The manifest intentionally does **not** embed PostgreSQL, object storage, or production secrets. Those are external dependencies of the portable control plane.

## Validate the manifest

Client-side syntax/schema validation used for this example:

```sh
kubectl apply --dry-run=client --validate=false -f tenantdb-statefulset.yaml
```

For a cluster with the RWOP feature and storage class available, server-side dry run is stronger:

```sh
kubectl apply --dry-run=server -f tenantdb-statefulset.yaml
```

## Build and load a local image

From this directory:

```sh
docker build -f ../multi-vm-compose/Dockerfile -t tenantdb-example:local ../..
# minikube users:
minikube image load tenantdb-example:local
```

## Required ConfigMap and Secret

Example-only local values (replace them for any real deployment):

```sh
kubectl create configmap tenantdb-deployment \
  --from-literal=object-store-endpoint=http://object-store.default.svc.cluster.local:9000 \
  --from-literal=object-store-bucket=tenantdb-artifacts \
  --from-literal=object-store-region=us-east-1
kubectl create secret generic tenantdb-deployment \
  --from-literal=postgres-url='postgres://postgres:postgres@postgres.default.svc.cluster.local:5432/tenantdb' \
  --from-literal=object-store-access-key='example-access-key' \
  --from-literal=object-store-secret-key='example-secret-key'
```

The PostgreSQL database must be reachable by all pods and the S3-compatible bucket must either exist or be creatable by the first instance. The target-agent listener is plaintext in this minimal example; production clusters must put authenticated TLS/RPC policy around it (service mesh, mTLS, or an authenticated application protocol).

## Environment contract

`instance.mjs` requires these variables at startup:

| Variable | StatefulSet value |
|---|---|
| `TENANTDB_INSTANCE_ID` | `$(POD_NAME)`, giving stable logical instance identities `tenantdb-0` through `tenantdb-2` |
| `TENANTDB_INCARNATION_ID` | seeded from `$(POD_NAME)-$(POD_UID)`; the container entrypoint appends a nanosecond start timestamp so each process restart uses a fresh incarnation |
| `TENANTDB_STORAGE_AFFINITY` | `file:///tenantdb-data/$(POD_NAME)`, a pod-specific directory on that pod's exclusive PVC |
| `TENANTDB_PG_URL` | `postgres-url` from the `tenantdb-deployment` Secret |

The manifest also explicitly configures the optional variables needed by this topology: `TENANTDB_REGISTRY_SCHEMA`, `TENANTDB_AGENT_PORT`, `TENANTDB_PEER_URLS`, `TENANTDB_OBJECT_STORE_ENDPOINT`, `TENANTDB_OBJECT_STORE_BUCKET`, `TENANTDB_OBJECT_STORE_REGION`, `TENANTDB_OBJECT_STORE_ACCESS_KEY`, and `TENANTDB_OBJECT_STORE_SECRET_KEY`.

The PVC is mounted at `/tenantdb-data`. The per-instance child directory in `TENANTDB_STORAGE_AFFINITY` matches the `/tenantdb-data/<instance>` target-storage layout used by `instance.mjs`. `TENANTDB_STORAGE_PATH` and `TENANTDB_S3_*` are not read by `instance.mjs` and are intentionally not used.

`TENANTDB_PEER_URLS` must be changed if the replica count, StatefulSet name, or headless Service name changes. `TENANTDB_DEMO_LEADER` and `TENANTDB_DEMO_TARGET` are optional Compose-demonstration controls; they are deliberately unset in this StatefulSet so pods boot as data-plane instances rather than running the one-shot movement demo.

## Install and inspect

```sh
kubectl apply -f tenantdb-statefulset.yaml
kubectl rollout status statefulset/tenantdb
kubectl get pods -l app.kubernetes.io/name=tenantdb -o wide
kubectl get pvc -l app.kubernetes.io/name=tenantdb
kubectl get pvc tenant-data-tenantdb-0 -o jsonpath='{.spec.accessModes}{"\n"}'
```

Expected healthy state:

1. every pod is `Ready` and has a stable `tenantdb-N` name;
2. every PVC is `Bound` and its access mode is exactly `ReadWriteOncePod`;
3. `tenantdb-0.tenantdb-headless`, `tenantdb-1.tenantdb-headless`, and `tenantdb-2.tenantdb-headless` resolve inside the cluster;
4. logs show registry connection, bucket initialization, and an `instance-ready` event for the pod-specific `TENANTDB_INSTANCE_ID` and fresh `TENANTDB_INCARNATION_ID`.

## Recovery notes

- If a pod is deleted, Kubernetes recreates it with the same name and reattaches only its own RWOP PVC. The new process registers a fresh incarnation before it can accept ownership recovery work.
- If a PVC is `Pending`, inspect `kubectl describe pvc tenant-data-tenantdb-0`; do not force-attach it to another pod.
- If a node is lost, follow `docs/runbooks/kubernetes.md`; do not delete the StatefulSet or PVCs as a first response.
