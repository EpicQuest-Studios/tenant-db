# Runbook: docker-compose orchestrated demo

Reference implementation: `examples/multi-vm-compose/`. Compose is a reproducible local orchestration of the multi-VM profile, not production HA certification.

## Startup order

1. Build TypeScript in the image context; the Compose build uses the pinned Node base image and committed lockfile.
2. Start PostgreSQL and the object store dependency services.
3. Start tenantdb instance containers only after dependencies accept connections.
4. Let `tenantdb-a` run the deterministic demo leader flow: registry migration, bucket creation, tenant provision, copy movement, target verification, ownership commit, validation.
5. Inspect logs before treating the environment as ready.

Exact commands:

```sh
cd examples/multi-vm-compose
docker compose up --build
# separate terminal:
docker compose logs tenantdb-a | grep demo-complete
docker compose logs tenantdb-a | grep copy-movement-complete
```

## Configuration shape

The compose file wires these required values explicitly: per-instance `TENANTDB_INSTANCE_ID`, storage volume mount, agent port, PostgreSQL URL/schema, object endpoint/bucket/credentials, and demo leader selection. Local credentials are example-only. In any shared environment use a secrets mechanism and authenticated/TLS target-agent transport.

## Health/readiness criteria

- all three instance containers are running and registered in PostgreSQL;
- `demo-complete` is present exactly once;
- copy movement evidence names immutable object and manifest keys/version IDs;
- tenant placement is active on the target instance and source/target activation is not duplicated;
- repeated `docker compose logs` shows no retry loop or ambiguous commit blocker.

## Failure decision tree

1. Dependency container fails: stop the demo, fix dependency, recreate only disposable demo state.
2. Movement failure: inspect `tenantdb-a` and target logs; do not manually copy SQLite files. Rerun using the same movement/idempotency evidence only through the control-plane API.
3. Object-store failure: movement cannot commit safely; abort/cleanup target staging and restore object availability.
4. PostgreSQL failure: all ownership decisions fail closed. Restore database before admitting writes.
5. Container kill drill: restart the same service identity and inspect durable recovery; do not attach its volume to another container without accepted death/storage evidence.

## Rollback/reset checkpoints

For disposable demos, `docker compose down` is the normal stop. Volume deletion is destructive and requires explicit operator intent:

```sh
docker compose down
# ONLY for disposable demo data:
docker compose down -v
```

For non-disposable data, first record registry backup, object versions, placement state, and artifact IDs. Never use `-v` as a recovery shortcut.

## Validation commands

```sh
docker compose ps
docker compose logs tenantdb-a | grep demo-complete
docker compose logs tenantdb-a | grep copy-movement-complete
```
