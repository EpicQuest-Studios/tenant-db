import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { createHash } from "node:crypto";
import { TenantDbError } from "../../src/core/errors.js";
import { createUuidV7, parseDatabaseId, parseTenantKey } from "../../src/core/ids.js";
import { assertAuditEventPrivacy, assertLogRecordPrivacy, assertMetricLabelsPrivacy, redactPrivacyValue, scanPrivacyValue } from "../../src/core/privacy.js";
import { encodeTdba1Envelope } from "../../src/core/tdba1.js";
import { epochMillisecondsToTimestamp } from "../../src/core/timestamps.js";
import { DeterministicKeyProvider } from "../../src/transfer/key-provider.js";
import { LocalFileArtifactTransport } from "../../src/transfer/local-artifact-transport.js";

function auditEvent(reason: string) {
  return { eventId: createUuidV7(), eventType: "test", actorRef: "actor", outcome: "success" as const, reason, createdAt: epochMillisecondsToTimestamp(0), privacyClass: "control-plane-confidential" as const };
}

test("privacy scan and redaction reject or remove tenant, subject, SQL payload, and secret material", () => {
  assert.equal(scanPrivacyValue({ tenantId: "tenant-1" }).some((finding) => finding.kind === "raw-tenant-id-field"), true);
  assert.equal(scanPrivacyValue({ note: "contact a@example.com" }).some((finding) => finding.kind === "email-like"), true);
  assert.equal(scanPrivacyValue({ note: "INSERT INTO t VALUES('x')" }).some((finding) => finding.kind === "raw-sql-like"), true);
  assert.deepEqual(redactPrivacyValue({ tenantId: "tenant-1", nested: { email: "a@example.com" } }), { tenantId: "[redacted]", nested: { email: "[redacted]" } });
  assert.throws(() => assertAuditEventPrivacy(auditEvent("write a@example.com") as never), (error) => error instanceof TenantDbError && error.code === "ARTIFACT_ACCESS_DENIED");
  assert.throws(() => assertLogRecordPrivacy({ level: "info", message: "ok", fields: { sql: "DELETE FROM items" } } as never), TenantDbError);
  assert.throws(() => assertMetricLabelsPrivacy({ tenant: "raw-tenant" }), TenantDbError);
  assert.doesNotThrow(() => assertAuditEventPrivacy(auditEvent("operator-approved lifecycle transition") as never));
});

test("local key provider wrap/unwrap authenticates data keys and destruction suppresses unwrap", async () => {
  const provider = new DeterministicKeyProvider();
  const dataKey = new Uint8Array(32).fill(9);
  const wrapped = await provider.wrapDataKey("tenant-key", dataKey);
  assert.deepEqual(await provider.unwrapDataKey("tenant-key", wrapped), dataKey);
  const tampered = new Uint8Array(wrapped);
  tampered[tampered.length - 1]! ^= 1;
  await assert.rejects(() => provider.unwrapDataKey("tenant-key", tampered), (error) => error instanceof TenantDbError && error.code === "ARTIFACT_CORRUPT");
  const trailing = new Uint8Array(wrapped.length + 1);
  trailing.set(wrapped, 0);
  await assert.rejects(() => provider.unwrapDataKey("tenant-key", trailing), (error) => error instanceof TenantDbError && error.code === "ARTIFACT_CORRUPT");
  await provider.destroyKey("tenant-key", { test: true });
  await assert.rejects(() => provider.unwrapDataKey("tenant-key", wrapped), (error) => error instanceof TenantDbError && error.code === "ARTIFACT_ACCESS_DENIED");
});

test("local artifact transport publishes, verifies, detects corruption, and deletes immutable artifacts", async () => {
  const root = mkdtempSync(path.join(tmpdir(), "tenant-db-transport-test-"));
  try {
    const transport = new LocalFileArtifactTransport({ root });
    const artifactId = createUuidV7();
    const payload = new TextEncoder().encode("payload");
    const sha256 = createHash("sha256").update(payload).digest("hex");
    const header = {
      formatVersion: 1 as const, envelope: "tdba1" as const, artifactId, purpose: "export" as const, artifactKind: "sqlite-database-image" as const,
      engine: "sqlite" as const, isolation: "sqlite-database" as const, tenantKey: parseTenantKey(createUuidV7()), databaseId: parseDatabaseId(`dbt-${createUuidV7().replaceAll("-", "")}`),
      coverage: "export-snapshot" as const, payloadMediaType: "application/octet-stream", compression: "none" as const,
      payloadByteLength: BigInt(payload.length), payloadSha256: sha256, createdAt: epochMillisecondsToTimestamp(0),
    };
    const encoded = encodeTdba1Envelope(header, payload);
    const manifest = { ...header, storedByteLength: BigInt(encoded.bytes.length), storedSha256: createHash("sha256").update(encoded.bytes).digest("hex") };
    const locator = await transport.putArtifact(manifest, (async function* () { yield encoded.bytes; })());
    assert.equal((await transport.verifyArtifact(locator, manifest)).valid, true);
    const objectPath = new URL(locator.uri!);
    const bytes = readFileSync(objectPath);
    bytes[bytes.length - 1] = (bytes[bytes.length - 1]! ^ 1) & 0xff;
    writeFileSync(objectPath, bytes);
    assert.equal((await transport.verifyArtifact(locator, manifest)).valid, false);
    assert.equal((await transport.deleteArtifact(locator, { reason: "test purge" })).state, "deleted");
    await assert.rejects(() => transport.getArtifact(locator), (error) => error instanceof TenantDbError && error.code === "ARTIFACT_NOT_FOUND");
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});
