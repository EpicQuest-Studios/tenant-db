# Contributing to tenant-db

Thank you for helping improve tenant-db. This repository contains one language-neutral contract and two implementations, so most behavioral changes must keep the specification, TypeScript implementation, Go implementation, conformance evidence, and documentation in sync.

## Before you start

- Read [`SPEC.md`](SPEC.md), [`typescript/BINDING.md`](typescript/BINDING.md), and [`go/BINDING.md`](go/BINDING.md) for the area you are changing.
- Check [`docs/residual-risks.md`](docs/residual-risks.md) and [`docs/versioning-policy.md`](docs/versioning-policy.md) before changing lifecycle, artifact, privacy, ownership, movement, PostgreSQL isolation, or compatibility behavior.
- For substantial changes, open an issue or design discussion first. Cross-language invariants are easier to adjust before implementation than after it.
- Never use production databases, production object storage, real tenant data, real personal data, or real secrets in tests or examples.

## Development environment

Required tools:

- Node.js `>=24.15.0` (Node 26 preferred)
- npm 11 or newer
- Go 1.26 or newer
- PostgreSQL 18 for integration tests, pointed at disposable databases only

Install TypeScript dependencies once:

```bash
cd typescript
npm ci
```

The TypeScript workspace uses exact, locked dependencies. schema-reconciler development dependencies are resolved through the pinned static registry configured in `typescript/.npmrc`; the published tenant-db package embeds that pinned runtime and does not require consumers to configure a custom registry.

## Verification commands

Run the checks relevant to your change. For cross-language or release-impacting work, run all of them.

### Repository module DAG and markdown links

```bash
node scripts/check-module-dag.mjs
node scripts/check-markdown-links.mjs
```

### TypeScript

```bash
cd typescript
npm run typecheck
npm run build
TENANTDB_PG_URL=postgres://postgres:postgres@127.0.0.1:55432/tenantdb npm test
npm run check:boundaries
```

`TENANTDB_PG_URL` must reference a disposable PostgreSQL 18 database. PostgreSQL-dependent tests are allowed to be strict; do not weaken isolation or security checks merely to make them pass against a convenient database.

### Go

```bash
cd go
go build ./...
go vet ./...
TENANTDB_PG_URL=postgres://postgres:postgres@127.0.0.1:55433/tenantdb go test -race -count=1 ./...
```

### Documentation site

Install the root documentation-tool dependency once, then build the exact static site used for GitHub Pages:

```bash
npm ci
npm run docs:preview
```

The preview output is written to `/tmp/tenantdb-pages-preview` and is validated for missing generated pages, broken local links, and broken local anchors. Remove the preview directory when finished.

## Repository invariants

- Keep the implementation module DAG acyclic and within the boundaries enforced by `scripts/check-module-dag.mjs`.
- Do not leak SQLite or PostgreSQL driver dependencies outside their owning backend modules.
- Keep core and embedded artifacts free of Kubernetes, cloud, etcd, and orchestrator dependencies.
- Do not log tenant SQL, bind values, row payloads, artifact bytes, key material, raw tenant identifiers in unsafe observability contexts, or secrets.
- Keep canonical record codecs explicit and versioned. Do not silently mutate existing conformance IDs, artifact formats, registry schemas, metadata versions, or privacy semantics.
- Treat examples as executable reference shapes, not production certification. Document every remaining deployment responsibility honestly.

## Change checklist

A complete behavioral change normally updates some or all of:

1. `SPEC.md` and the affected language binding document;
2. TypeScript source and tests;
3. Go source and tests;
4. shared conformance vectors or report normalization;
5. operational documentation, capacity/privacy/risk notes, examples, or runbooks;
6. `CHANGELOG.md` for user-visible changes;
7. `docs/RELEASING.md` when release mechanics change.

## Commits and pull requests

- Keep commits focused and explain the behavioral or operational reason for the change.
- Do not commit `node_modules`, `dist`, `.test-dist`, `.pages-dist`, local databases, benchmark output, packed tarballs, `.env` files, credentials, or temporary files.
- Include verification output or a concise checklist in the pull request description, especially for PostgreSQL integration and cross-language conformance evidence.
- Small documentation corrections are welcome without a design discussion. Specification and conformance changes need stronger justification because they affect both implementations.

## Security reports

Do not open public issues for exploitable vulnerabilities. Use the private reporting process in [`SECURITY.md`](SECURITY.md).
