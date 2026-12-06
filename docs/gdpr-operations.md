# GDPR and privacy operations

`tenant-db` provides privacy primitives and evidence. The application/controller remains responsible for lawful basis, data-subject identity mapping, consent, retention schedules, processor contracts, DPIAs, breach handling, and deciding which records belong to a data subject.

## Responsibility split

| Responsibility | Application/controller | tenant-db primitive |
|---|---|---|
| Identify subject and affected tenant data | Yes | No semantic knowledge of subject identity |
| Authorize/export requests | Yes | Export/archive/download-grant mechanisms and audit evidence |
| Delete source rows in tenant tables | Yes, through application schema/data operations | Tenant lifecycle, erasure suppression, artifact propagation controls |
| Retention/legal-hold decision | Yes | Legal-hold and retention enforcement primitives |
| Honest propagation limits | Yes, interpret and disclose them | Copy-class propagation evidence and suppression/tombstones |
| Keys outside service boundary | Custody policy and KMS choice | `KeyProvider` wrapping/destruction hooks |

## Export/access workflow

1. Authenticate and authorize the requester in the application.
2. Confirm the tenant is in an exportable lifecycle state and inventory is present.
3. Produce a purpose-scoped export artifact; use encryption keys with controlled custody.
4. Issue a short-lived download grant. Treat delivered bytes as controller copies outside tenant-db custody.
5. Audit only minimized references and evidence hashes, never row payloads, raw SQL, bind values, data keys, or raw tenant identifiers by default.

## Erasure workflow

1. The controller determines erasure scope and exceptions.
2. Remove or transform subject rows using application-aware data operations.
3. Invoke tenant-db erasure suppression/tombstone workflows so restore/provisioning cannot silently resurrect the tenant identity.
4. Record retention exceptions and expiry evidence explicitly. Honest erasure may suppress restores before physical bytes disappear everywhere.
5. Destroy retired data keys only when key destruction does not make legally required encrypted copies unreadable.

## Archival and legal holds

Archival preserves tenant bytes for a declared retention purpose. Legal holds block destructive cleanup/deletion where implemented. They do not themselves prove legal compliance; the controller must decide scope, duration, and review cadence. Deletion requests must fail closed while an applicable hold/retention exception exists.

## Required honesty caveats

- SQLite shared QUERY-mode artifacts can include structural or forensic remnants of other tenants unless the exported artifact is tenant-scoped and verified; use the privacy inventory/export matrix.
- Physical erasure is best-effort in the presence of filesystem snapshots, immutable object versions, backup/PITR windows, replicas, and delivered export copies.
- Audit/metrics/logs are minimized by the implementation, but deployment log aggregation and application telemetry remain controller responsibilities.
