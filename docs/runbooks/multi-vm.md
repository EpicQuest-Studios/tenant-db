# Runbook: multi-vm-portable

The multi-VM profile uses a shared high-assurance control-plane registry, immutable artifact transport, distinct storage identity per VM, and authenticated routing/target-agent endpoints. `examples/multi-vm-compose/` is the executable local representation of this topology.

## Startup order per VM

1. Provision the VM identity, durable local disk, network endpoint, instance ID, and credentials independently.
2. Initialize or connect to the canonical shared PostgreSQL control-plane registry.
3. Configure the object-store artifact transport/bucket and verify immutable create-only publication permissions.
4. Start the tenant-db process before registering active ownership eligibility.
5. Register instance identity with fresh incarnation, endpoint, storage affinity, and verified storage identity.
6. Verify registry visibility from all peers and target-agent connectivity through authenticated RPC/TLS.
7. Enable admissions/placement eligibility only after one non-destructive probe tenant movement or equivalent staging validation succeeds.

Required environment/config shape is demonstrated by `examples/multi-vm-compose/docker-compose.yml` and `instance.mjs`: PostgreSQL URL/schema, instance ID/incarnation, storage path/affinity, target-agent port, object endpoint/region/bucket, object credentials, and internal authentication material. Do not commit production values.

## Health/readiness criteria

- registry ownership/placement records are visible and monotonic at every instance;
- exactly one active incarnation owns each instance identity;
- artifact PUT/GET/verify succeeds for a test object with digest validation;
- PostgreSQL observed/declared connection utilization remains below budget with headroom;
- no movement remains in a nonterminal state without an operator-visible recovery plan.

## Recovery decision tree

1. Movement crash before final copy: rerun the durable movement with the same movement ID; the state machine resumes idempotently.
2. Crash after final-copy but before commit: resume or abort only through recorded no-commit evidence. If commit outcome is ambiguous, block and require operator resolution.
3. Target staging failure: clean/quarantine only target staging; never mutate source ownership.
4. Source failure: heartbeat loss is insufficient. Require accepted storage-detached, orchestrator-deleted, power-loss, or operator-approved attestation before failover.
5. Registry loss: stop all admissions/movements and restore registry plus object/tenant evidence from coordinated checkpoints.

## Rollback checkpoints

Record application/schema versions, registry backup/LSN or export, object bucket versions, movement IDs, placement generations, owner epochs, and artifact IDs. Stop writes before rollback. Do not roll back registry metadata independently of object/tenant bytes when movement metadata may reference newer artifacts.

## Validation commands

```sh
cd examples/multi-vm-compose
docker compose up --build
# In another shell:
docker compose logs tenantdb-a | grep demo-complete
docker compose logs tenantdb-a | grep copy-movement-complete
```

A valid drill ends with placement active on instance B, immutable artifact object plus manifest present, and no duplicate tenant activation.
