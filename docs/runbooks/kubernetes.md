# Runbook: optional Kubernetes deployment

Reference manifest: `examples/kubernetes/tenantdb-statefulset.yaml`. Kubernetes is optional; no core or embedded artifact depends on it.

## Startup order

1. Provision external PostgreSQL and S3-compatible object storage first.
2. Create the deployment `ConfigMap` and `Secret` exactly as shown in `examples/kubernetes/README.md`; use real secret management outside demos.
3. Build and load/push the image under test.
4. Validate and apply the headless Service/StatefulSet.
5. Wait for ordered rollout and inspect per-pod registry/object-store initialization logs.
6. Confirm stable pod identity, endpoint DNS, RWOP PVC binding, and instance registration before admissions.

Exact validation/install commands:

```sh
cd examples/kubernetes
kubectl apply --dry-run=client --validate=false -f tenantdb-statefulset.yaml
kubectl apply -f tenantdb-statefulset.yaml
kubectl rollout status statefulset/tenantdb
kubectl get pods,pvc -l app.kubernetes.io/name=tenantdb
```

## Configuration shape

Important pod environment values are:

- `POD_NAME` and `POD_UID` from the downward API;
- `TENANTDB_INSTANCE_ID=$(POD_NAME)` for stable logical instance identity;
- a fresh `TENANTDB_INCARNATION_ID` derived from pod identity plus process-start evidence;
- `TENANTDB_STORAGE_AFFINITY=file:///tenantdb-data/$(POD_NAME)` on that pod's exclusive PVC, which is mounted at `/tenantdb-data`;
- `TENANTDB_PG_URL` and `TENANTDB_REGISTRY_SCHEMA` for shared control-plane authority;
- `TENANTDB_OBJECT_STORE_ENDPOINT`, `TENANTDB_OBJECT_STORE_BUCKET`, `TENANTDB_OBJECT_STORE_REGION`, `TENANTDB_OBJECT_STORE_ACCESS_KEY`, and `TENANTDB_OBJECT_STORE_SECRET_KEY` for artifact transport;
- `TENANTDB_AGENT_PORT=8080` and `TENANTDB_PEER_URLS` for target-agent communication behind the headless service.

Production deployments must additionally configure authenticated/TLS target-agent communication and forwarding secrets through Kubernetes Secrets/external KMS.

## Health/readiness criteria

1. `kubectl rollout status statefulset/tenantdb` succeeds.
2. Every pod is Ready; TCP readiness means the process is listening, but operators must also inspect logs for registry and object-store initialization.
3. `kubectl get pvc` shows one Bound PVC per pod; access mode is exactly `ReadWriteOncePod`.
4. `tenantdb-N.tenantdb-headless` resolves inside the cluster.
5. No two pods register the same logical instance/storage identity.

## Recovery decision tree

1. Pod crash/restart: Kubernetes restarts same pod identity/PVC. The process must use a fresh incarnation and runtime recovery before admissions.
2. Pod deletion: allow StatefulSet recreation. Do not manually attach its PVC elsewhere.
3. Node loss: RWOP prevents concurrent attachment, but blockage is preferable to unsafe failover. Follow Kubernetes storage/orchestrator evidence and only then use accepted death attestation workflows.
4. PVC Pending: inspect storage class/capacity with `kubectl describe pvc`; do not weaken RWOP to RWX to force startup.
5. Registry or object store unavailable: stop admissions/movements; correctness decisions fail closed until authority is restored.
6. Ambiguous movement outcome: block for operator resolution using recorded movement/no-commit evidence. Pod disappearance alone never proves no-commit.

## Rollback checkpoints

Before image upgrade: stop admissions, complete/abort movements, record image digest, registry version/backup, object versions, owner epochs, placement generations, PVC names, and artifact IDs. Use rolling update only after the first canary pod passes readiness and validation. Rollback to the prior image digest with writes stopped if control-plane schema compatibility is not explicitly forward/backward certified.

## Validation commands

```sh
kubectl apply --dry-run=client --validate=false -f examples/kubernetes/tenantdb-statefulset.yaml
kubectl get statefulset/tenantdb -o yaml
kubectl get pvc tenant-data-tenantdb-0 -o jsonpath='{.spec.accessModes}{"\n"}'
kubectl logs tenantdb-0 --tail=100
```
