# Changelog

All notable changes to tenant-db are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html). tenant-db remains pre-1.0: APIs, wire formats, compatibility guarantees, and operational contracts may change in a minor or patch release until the first stable release, and every such change must be documented here.

## [0.2.0-alpha.0] - 2026-12-06

Initial public release candidate for evaluation and integration feedback.

### Added

- A language-neutral specification covering tenant identity, lifecycle, SQLite and PostgreSQL isolation modes, schema reconciliation, ownership, movement, redistribution, portable multi-machine distribution, artifacts, privacy/GDPR workflows, security boundaries, deployment profiles, conformance evidence, and residual-risk disclosure.
- A TypeScript implementation published as `@epicquest-studios/tenant-db` with standards-ESM subpath exports for core contracts, SQLite, PostgreSQL, ownership, placement, transfer, routing, reconciliation, control-plane composition, testing, Kubernetes, and Litestream adapter boundaries.
- A Go implementation published as the `github.com/EpicQuest-Studios/tenant-db/go` module with matching core, SQLite, PostgreSQL, ownership, placement, transfer, routing, reconciliation, control-plane, Kubernetes, TCK, and benchmark packages.
- Embedded SQLite tenant databases with bounded handles, WAL durability defaults, transaction scoping, provisioning, backup, archive/export/restore, deletion, purge, crash recovery, and schema-reconciler convergence.
- PostgreSQL QUERY and SCHEMA tenant isolation implementations with strict transaction admission, transaction-local tenant context, connection budgets, lifecycle admission, schema-state scheduling, and strong RLS-oriented defaults.
- Ownership, movement, redistribution, failover, registry recovery, portable artifact transport, object-storage transport, privacy tombstones, legal holds, erasure propagation evidence, and streaming encrypted artifact primitives.
- Shared cross-language conformance vectors, machine-readable reports, report comparison tooling, artifact-exchange checks, module-boundary checks, deployment examples, operational runbooks, capacity guidance, benchmark evidence, and traceability documentation.
- Open-source release infrastructure: Apache-2.0 license text, contribution and security policies, documentation-site publishing, package publication checks, and an executable release procedure.

### Notes

- This alpha release candidate is intended for evaluation, integration experiments, and feedback. It is not a stable compatibility promise and is not production certification.
- The TypeScript package embeds the pinned schema-reconciler `0.11.0` runtime used by its SQLite and PostgreSQL migration paths, so consumers do not need to configure the schema-reconciler static registry. The remaining public npm runtime dependencies are pinned in `typescript/package.json`.
- PostgreSQL integration evidence requires PostgreSQL 18 and disposable databases only. Never point tests, examples, or benchmarks at production data.

[0.2.0-alpha.0]: https://github.com/EpicQuest-Studios/tenant-db/releases/tag/v0.2.0-alpha.0
