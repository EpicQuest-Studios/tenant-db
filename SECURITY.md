# Security policy

## Reporting a vulnerability

Please report suspected security vulnerabilities privately through GitHub Security Advisories:

<https://github.com/EpicQuest-Studios/tenant-db/security/advisories/new>

Do not open a public issue, pull request, or discussion for a report that could expose users to attack. Include enough detail for a maintainer to reproduce and assess the issue:

- affected version or commit;
- affected implementation (TypeScript, Go, shared specification, examples, or release infrastructure);
- the tenant isolation, ownership, artifact, privacy, or deployment boundary involved;
- reproduction steps or a proof of concept;
- impact and any relevant logs, with secrets and tenant data redacted;
- whether the issue requires a particular PostgreSQL, SQLite, filesystem, object-storage, or Kubernetes configuration.

If private vulnerability reporting is not enabled for the repository, contact the repository owners through the GitHub organization profile rather than posting exploit details publicly.

## Supported versions

tenant-db is currently pre-1.0. Security fixes are applied to the current development line and documented in release notes; older alpha versions may not receive backports. Users should pin exact versions for reproducibility and upgrade deliberately after reading [`CHANGELOG.md`](CHANGELOG.md) and [`docs/versioning-policy.md`](docs/versioning-policy.md).

| Version line | Support status |
|---|---|
| `0.2.x` pre-releases | Current evaluation line; fixes land in subsequent pre-releases |
| Older pre-releases | Not supported |

## Scope and deployment responsibilities

tenant-db implements tenant isolation, ownership, movement, artifact, privacy, and schema-reconciliation primitives. The security boundary depends on correct deployment. In particular:

- SQLite active data files must remain on local machine storage; active use over network filesystems is outside the safety model.
- PostgreSQL strong isolation requires the documented role/grant separation, lifecycle admission, transaction-local tenant context, `FORCE ROW LEVEL SECURITY` profile, session reset discipline, and connection budgeting.
- PostgreSQL SCHEMA mode is namespace/lifecycle isolation, not a database privilege boundary equivalent to strong RLS isolation.
- Forwarding/RPC authentication, TLS, authorization, secret custody, object-store policy, backup retention, operator access, and application-side session management remain deployment responsibilities.
- Examples use development credentials and simplified networking where documented; they are executable reference shapes, not production certification.
- Tests and reproductions must use disposable databases and synthetic data only.

## Sensitive data in reports and tests

Never include real tenant data, personal data, passwords, private keys, access tokens, object-store credentials, database credentials, or unredacted production URLs in a report or test case. Create synthetic identifiers and redact secrets before attaching logs or artifacts.

## Coordinated disclosure

Maintainers will investigate reports, determine severity and affected versions, prepare a fix or mitigation, and document the resolution in release notes when appropriate. Public disclosure should be coordinated so users have a reasonable opportunity to upgrade. Reporters who wish to be credited can be acknowledged in release notes after the fix is available.
