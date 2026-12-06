# Runbook: local multi-process deployment

Use when several cooperating OS processes on one host act as separate instances.

- Give each process a distinct durable `instanceId`; never reuse logical identities.
- Share only the control-plane/registry topology explicitly supported by the deployment. Independent embedded registries do not coordinate ownership.
- Bind routing endpoints before enabling forwarding. Internal authentication is mandatory. Phase 6 forwarding markers are HMAC-authenticated and bound to tenant and endpoint; legacy unbound markers are rejected unless explicitly enabled for migration.
- Use disjoint tenant storage roots unless a same-storage handoff has verified realpath/device/inode compatibility. Otherwise copy movement is required.
- Budget file descriptors, process lanes, memory, disk IO, and SQLite `maxOpenDatabases` across the host, not per process alone.
- Test failover only with real fencing/attestation evidence. Heartbeat absence is not death evidence.

Shutdown one process at a time, drain movement work, verify zero incomplete movements or document blocked ambiguity, then terminate.
