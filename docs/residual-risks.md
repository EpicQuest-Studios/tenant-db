# Residual risks for the release candidate

These seven risks remain even when all conformance evidence is green. They require deployment/application controls and honest user-facing disclosure.

1. **False death attestation.** Restore/failover can depend on an operator/orchestrator attesting that a source instance is dead. A false attestation can create divergent authority if the source is actually writable. Mitigation: high-assurance fencing, human approval, immutable attestation evidence, and fail-closed ambiguity handling.
2. **Duplicate logical instance identity.** Two independently initialized runtimes using the same logical instance/endpoint identity can confuse ownership and routing. Mitigation: unique provisioned instance identity, durable instance directory bootstrap, deployment inventory, and duplicate-active-incarnation rejection where embedded registries are shared.
3. **Best-effort physical erasure.** Erasure suppression prevents logical restoration, but physical bytes may persist in filesystem blocks, snapshots, replicas, object versions, or backups until retention expiry. Mitigation: crypto-shredding where appropriate, retention schedules, provider deletion evidence, and honest copy-class reporting.
4. **Partition/copy divergence.** During network partition or crash windows, source/target copies may diverge or commit outcome may be ambiguous. Mitigation: owner epochs, durable write fences, post-freeze final-copy evidence, no-commit proofs, blocked-state operator resolution, and never activating on heartbeat inference alone.
5. **Shared-file forensic remnants.** SQLite QUERY/shared physical files and forensic artifact construction can leave traces of rows or other tenants in free pages, WAL remnants, or unexported structures. Mitigation: DATABASE isolation for stronger separation, VACUUM/rebuild procedures where specified, privacy inventory, and explicit export scope validation.
6. **Immutable backup/PITR windows.** Backups, object versions, and database PITR windows intentionally retain pre-erasure data until expiry. Mitigation: documented retention windows, access restriction, legal-hold review, and erasure propagation reporting by stable copy class.
7. **Delivered export copies.** Once a controller/user downloads an export, tenant-db cannot delete or supervise that copy. Mitigation: short-lived grants, encryption, requester authentication, contractual controls, and controller-side data inventory.

None of these risks is a license to weaken fencing, activation evidence, artifact integrity, privacy suppression, or fail-closed behavior.
