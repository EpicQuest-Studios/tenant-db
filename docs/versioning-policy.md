# Versioning, upgrade, and downgrade policy

Draft 0.2.0 is pre-1.0. Wire formats and conformance IDs are nevertheless designed for explicit version negotiation rather than silent mutation.

## Version planes

| Plane | Current policy |
|---|---|
| Package/API | `0.2.0-alpha.0`; pre-1.0 APIs may change only in a new documented phase/release note |
| Canonical control-plane records | version-1 codecs reject unknown fields and preserve exact canonical field names |
| SQLite metadata | metadata v1; exact cross-language schema bytes are conformance-checked |
| Embedded registry | canonical cross-language schema tables; startup validates and uses transactional migrations |
| Artifact envelope | `tdba1` magic/versioned header; malformed/truncated/tampered/oversized inputs fail closed |
| Table bundle profile | deterministic `tdbtar1`; invalid ordering/type/name/padding/trailer rejected |
| PostgreSQL control schema | bootstrapped/migrated transactionally and verified before tenant activation |
| Conformance IDs | stable IDs are never reused; tightened only with specification tightening |

## Upgrade rules

1. Upgrade binaries before introducing records or artifacts that only the new binary can interpret.
2. Run control-plane bootstrap/migration as a transactionally safe, idempotent step.
3. Complete or explicitly abort/recover active movements before upgrade. Recovery is registry-authoritative.
4. Verify conformance and artifact-exchange evidence after upgrade.
5. Do not downgrade after writing a newer metadata/artifact/registry format unless the release notes explicitly declare that format unchanged and backward readable.

## Downgrade rules

A downgrade is permitted only when every version plane written by the newer release is documented as readable by the older release. Otherwise restore a pre-upgrade backup into a controlled environment. Tombstones, erasure suppression, legal holds, and artifact lineage must never be bypassed to make a downgrade convenient.

## Compatibility evidence

Compatibility claims must cite executable evidence: shared-vector reports, cross-language report diffs, artifact-open/restore exchange checks, and migration/recovery tests. Documentation statements without current evidence are informational, not conformance claims.
