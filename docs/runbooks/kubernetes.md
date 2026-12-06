# Runbook: optional Kubernetes deployment

Kubernetes is optional. Core, embedded, SQLite, PostgreSQL, routing, movement, and artifact functionality do not require Kubernetes. The `k8s` module is an adapter boundary only.

When Kubernetes is used:

1. Use one stable instance identity per logical tenant-db instance; do not let pod names silently redefine logical identity.
2. Use RWO volumes with verified exclusive attachment for SQLite ownership. The adapter validates RWOP/exclusive-storage evidence; do not weaken that check.
3. Configure termination/sidecar or orchestrator evidence carefully. Pod deletion is not automatically high-assurance death evidence for data authority.
4. Use Secrets or an external KMS for keys and forwarding/internal authentication material. Never commit them.
5. Set resource requests/limits for memory, CPU, ephemeral storage, and process counts; align them with `maxOpenDatabases`, artifact staging, and PostgreSQL pool budgets.
6. Use PodDisruptionBudgets and ordered rollout only as availability controls. They are not correctness fencing.
7. Before upgrade/drain, stop admissions, complete/abort movements, drain leases, close runtime handles, and verify shutdown evidence.

A Kubernetes deployment claim is valid only for the exact manifests/helm values tested. The core portable modules must remain free of Kubernetes dependencies, enforced by `node scripts/check-module-dag.mjs`.
