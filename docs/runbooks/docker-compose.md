# Runbook: Docker Compose / local orchestrated example

The repository example is `examples/multi-vm-compose/`; inspect its current compose files before copying commands. Compose is a reproducible development/demo topology, not proof of production HA.

```bash
cd examples/multi-vm-compose
ls
# follow the compose file/service-specific commands printed by the example configuration
```

Operational requirements:

- Use named volumes or explicitly controlled bind mounts; do not use symlinked storage roots.
- Set distinct instance IDs/endpoints and internal forwarding secrets through a secrets mechanism, not committed files.
- PostgreSQL examples must expose a throwaway local port such as the documented `127.0.0.1:55432` test database and must initialize canonical roles/control schema.
- Validate cleanup with `docker compose down` only for disposable demo data. Do not run destructive volume removal against data you need.
- Record image digests and environment in release evidence. Compose orchestration does not replace ownership fencing or artifact integrity checks.
