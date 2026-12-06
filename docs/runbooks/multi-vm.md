# Runbook: multi-VM deployment

1. Provision instance identity, network endpoint, storage identity, and internal credentials independently for every VM.
2. Deploy control-plane registry/ownership infrastructure according to the selected profile; local embedded registries do not become multi-VM authority merely because files are visible.
3. Configure placement/routing endpoints and internal authentication. Forward at most once and preserve tenant/endpoint-bound evidence.
4. Configure object-storage artifact transport with immutable versions, create-only publication, lifecycle retention, and legal-hold integration.
5. Budget PostgreSQL connections across maximum autoscaled application instances, migration/reconciliation workers, background jobs, backups, and headroom.
6. Rehearse movement commit, abort, crash recovery, and restore failover in a nonproduction partition drill. Ambiguous commit outcome must block for operator resolution, not guess.
7. For a dead-source failover collect high-assurance storage/power/orchestrator evidence. Record the attestation hash and operator identity.

Rollback requires the versioning policy in `docs/versioning-policy.md`; do not roll back across incompatible registry/artifact metadata while writes are active.
