import assert from "node:assert/strict";
import { chmodSync, mkdirSync, mkdtempSync, rmSync, statSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { TenantDbError } from "../../src/core/errors.js";
import { assertAuditEventPrivacy, assertLogRecordPrivacy, redactPrivacyValue } from "../../src/core/privacy.js";
import { postgresRoleMigrationStatements, postgresTenantTableGrantStatements, verifyPostgresObjectGovernance } from "../../src/postgres/roles.js";
import { POSTGRES_CONTROL_SCHEMA_SQL } from "../../src/postgres/control.js";
import { postgresRlsPolicyStatements } from "../../src/postgres/rls.js";
import { canonicalDatabaseFileSet, canonicalStorageRoot, stagingDatabaseFileSet } from "../../src/sqlite/path-safety.js";
import { LocalKeyProvider } from "../../src/transfer/key-provider.js";
import { InMemoryObjectStoreBackend, ObjectStorageArtifactTransport } from "../../src/transfer/object-artifact-transport.js";
import { OwnershipRouter, InProcessForwardingAdapter } from "../../src/routing/index.js";
import type { TenantContext } from "../../src/core/ports.js";

function codeOf(error: unknown): string {
  assert.ok(error instanceof TenantDbError);
  return error.code;
}
async function rejectsCode(fn: () => unknown | Promise<unknown>, code: string): Promise<void> {
  await assert.rejects(async () => fn(), (error) => codeOf(error) === code);
}

test("phase6 forwarding markers are tenant/endpoint-bound, constant-scope, replay-protected, and legacy markers are opt-in", async () => {
  const secret = "phase6-forwarding-secret-material";
  const resolver = { async resolveTenant(): Promise<never> { throw new Error("not used"); }, async resolvePlacement(): Promise<never> { throw new Error("not used"); }, async invalidate(): Promise<void> {} };
  const router = new OwnershipRouter({ resolver, forwardingSecret: secret });
  const tenant: TenantContext = { tenantId: "tenant-security" as never, tenantKey: "018cc251-f400-7000-8000-0000000000aa" as never, authenticatedPrincipalRef: "security-test" };
  const requestMeta = { requestId: "req-security-1", channel: "data", metadata: { operation: "read" } };
  const minted = router.markForwardedForRequest(tenant, "endpoint-a", requestMeta);
  const calls: string[] = [];
  const adapter = new InProcessForwardingAdapter({
    forwardingSecret: secret,
    authenticate: () => { calls.push("authenticated"); },
    handlers: { "endpoint-a": async () => ({ status: 200, metadata: { ok: true } }), "endpoint-b": async () => ({ status: 200, metadata: { ok: true } }) },
  });
  const request = { targetEndpoint: "endpoint-a", tenantContext: tenant, requestMeta: minted };
  assert.equal((await adapter.forwardOnce(request)).status, 200);
  assert.deepEqual(calls, ["authenticated"]);
  await rejectsCode(() => adapter.forwardOnce(request), "OWNER_MOVED");

  // Mutation cases are deliberately independent single-field substitutions.
  // In particular endpoint/tenant mutations retain exactly the same requestId
  // and evidence, so a failure cannot be attributed to request-id drift.
  const singleFieldMutations = [
    { ...request, targetEndpoint: "endpoint-b" },
    { ...request, tenantContext: { ...tenant, tenantKey: "018cc251-f400-7000-8000-0000000000ab" } },
    { ...request, requestMeta: { ...minted, requestId: "req-security-2" } },
  ];
  for (const mutated of singleFieldMutations) {
    await rejectsCode(() => adapter.forwardOnce(mutated as never), "TENANT_UNAUTHORIZED");
  }

  const legacyMeta = router.markForwarded({ requestId: "legacy-1", channel: "data" });
  await rejectsCode(() => adapter.forwardOnce({ targetEndpoint: "endpoint-a", tenantContext: tenant, requestMeta: legacyMeta }), "TENANT_UNAUTHORIZED");
  const compatibilityAdapter = new InProcessForwardingAdapter({
    forwardingSecret: secret,
    allowLegacyUnboundMarkers: true,
    authenticate: () => undefined,
    handlers: { "endpoint-a": async () => ({ status: 200, metadata: {} }) },
  });
  assert.equal((await compatibilityAdapter.forwardOnce({ targetEndpoint: "endpoint-a", tenantContext: tenant, requestMeta: legacyMeta })).status, 200);
});

test("phase6 forwarding replay cache exhaustion fails closed without evicting consumed markers", async () => {
  const secret = "phase6-forwarding-secret-material";
  const resolver = { async resolveTenant(): Promise<never> { throw new Error("not used"); }, async resolvePlacement(): Promise<never> { throw new Error("not used"); }, async invalidate(): Promise<void> {} };
  const router = new OwnershipRouter({ resolver, forwardingSecret: secret });
  const tenant: TenantContext = { tenantId: "tenant-cache" as never, tenantKey: "018cc251-f400-7000-8000-0000000000ac" as never, authenticatedPrincipalRef: "security-test" };
  let executions = 0;
  const adapter = new InProcessForwardingAdapter({
    forwardingSecret: secret,
    maxReplayCacheEntries: 1,
    authenticate: () => undefined,
    handlers: { "endpoint-a": async () => { executions += 1; return { status: 200, metadata: {} }; } },
  });
  const firstMeta = router.markForwardedForRequest(tenant, "endpoint-a", { requestId: "cache-1", channel: "data" });
  const first = { targetEndpoint: "endpoint-a", tenantContext: tenant, requestMeta: firstMeta };
  assert.equal((await adapter.forwardOnce(first)).status, 200);
  assert.equal(executions, 1);

  const secondMeta = router.markForwardedForRequest(tenant, "endpoint-a", { requestId: "cache-2", channel: "data" });
  await rejectsCode(() => adapter.forwardOnce({ targetEndpoint: "endpoint-a", tenantContext: tenant, requestMeta: secondMeta }), "RESOURCE_EXHAUSTED");
  assert.equal(executions, 1);
  await rejectsCode(() => adapter.forwardOnce(first), "OWNER_MOVED");
  assert.equal(executions, 1);
});

test("phase6 PostgreSQL role, grant, and RLS templates enforce least privilege and fail closed", () => {
  const roles = postgresRoleMigrationStatements({ tenantdbRuntime: "runtime-secret", tenantdbControl: "control-secret" }).join("\n");
  assert.match(roles, /tenantdb_runtime[\s\S]*NOBYPASSRLS/);
  assert.match(roles, /tenantdb_runtime[\s\S]*NOSUPERUSER/);
  assert.match(roles, /tenantdb_control[\s\S]*BYPASSRLS/);
  assert.match(roles, /REVOKE tenantdb_owner FROM tenantdb_runtime/);
  assert.match(roles, /CREATE ROLE "tenantdb_runtime" LOGIN NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE NOREPLICATION/);

  const grants = postgresTenantTableGrantStatements('tenant_schema"; DROP ROLE tenantdb_runtime; --', "items");
  assert.ok(grants.every((statement) => statement.includes('"tenant_schema""; DROP ROLE tenantdb_runtime; --"')));
  assert.ok(grants.some((statement) => statement.startsWith("REVOKE TRUNCATE, REFERENCES, TRIGGER")));
  assert.ok(!grants.some((statement) => statement.includes("GRANT ALL")));

  const rls = postgresRlsPolicyStatements("public", "tenant_items").join("\n");
  assert.match(rls, /ENABLE ROW LEVEL SECURITY/);
  assert.match(rls, /FORCE ROW LEVEL SECURITY/);
  assert.match(rls, /current_setting\('tenantdb\.tenant_key', true\)/);
  assert.match(rls, /nullif\(current_setting/);
  assert.match(rls, /WITH CHECK/);
});

test("phase6 PostgreSQL security-definer governance verifies the reviewed control function and rejects unapproved definers", async () => {
  const controlSql = POSTGRES_CONTROL_SCHEMA_SQL.join("\n");
  assert.match(controlSql, /SET search_path = tenantdb_control, pg_catalog/);
  assert.match(controlSql, /ALTER FUNCTION tenantdb_control\.observed_connection_utilization\(\) OWNER TO tenantdb_admin/);

  const canonical = {
    schema_name: "tenantdb_control",
    function_name: "observed_connection_utilization",
    args: "",
    owner: "tenantdb_admin",
    security_definer: true,
    config: "search_path=tenantdb_control, pg_catalog",
    language: "sql",
    volatility: "s",
    runtime_execute: true,
    control_execute: true,
    migrator_execute: true,
    auditor_execute: false,
    public_execute: false,
  };
  const fakeConnection = (functionRows: Record<string, unknown>[]) => ({
    async query(text: string): Promise<readonly Record<string, unknown>[]> {
      if (text.includes("p.prosecdef")) return functionRows;
      if (text.includes("pg_default_acl")) return [{ present: true }];
      if (text.includes("pg_extension")) return [];
      if (text.includes("UNION ALL")) return [];
      if (text.includes("c.relkind IN") || text.includes("c.relkind='S'") || text.includes("runtime_execute")) return [];
      throw new Error(`unexpected governance query: ${text}`);
    },
    async execute(): Promise<bigint> { return 0n; },
    async copyToStdout(): Promise<never> { throw new Error("not used"); },
    async copyFromStdin(): Promise<void> { throw new Error("not used"); },
    async *cursor(): AsyncIterable<never> {},
    async *cursorBatches(): AsyncIterable<readonly never[]> {},
    release(): void {},
    async close(): Promise<void> {},
  });

  const valid = await verifyPostgresObjectGovernance(fakeConnection([canonical]) as never, { schemaNames: ["public"] });
  assert.equal(valid.valid, true, valid.findings.join(";"));
  assert.deepEqual(valid.securityDefinerFunctions, ["tenantdb_control.observed_connection_utilization()"]);

  const unapproved = { ...canonical, schema_name: "tenantdb_control", function_name: "unapproved_probe" };
  const withUnapproved = await verifyPostgresObjectGovernance(fakeConnection([canonical, unapproved]) as never, { schemaNames: ["public"] });
  assert.equal(withUnapproved.valid, false);
  assert.ok(withUnapproved.findings.some((finding) => finding === "security-definer:tenantdb_control.unapproved_probe()"));

  for (const mutation of [
    { owner: "postgres" },
    { config: "search_path=pg_catalog" },
    { runtime_execute: false },
    { public_execute: true },
    { volatility: "i" },
  ]) {
    const report = await verifyPostgresObjectGovernance(fakeConnection([{ ...canonical, ...mutation }]) as never, { schemaNames: ["public"] });
    assert.equal(report.valid, false, JSON.stringify(mutation));
    assert.ok(report.findings.some((finding) => finding.startsWith("security-definer-")), report.findings.join(";"));
  }
});

test("phase6 TDKW1 wrapping is authenticated, key-id bound, file-protected, and destruction suppresses unwrap", async () => {
  const root = mkdtempSync(path.join(tmpdir(), "tenantdb-p6-keys-"));
  try {
    const keyFile = path.join(root, "master.key");
    const stateFile = path.join(root, "states.json");
    const provider = new LocalKeyProvider({ keyFile, stateFile });
    const plaintext = new Uint8Array(32).fill(9);
    const wrappedA = await provider.wrapDataKey("tenant/key-a", plaintext);
    assert.deepEqual(await provider.unwrapDataKey("tenant/key-a", wrappedA), plaintext);
    await rejectsCode(() => provider.unwrapDataKey("tenant/key-b", wrappedA), "ARTIFACT_CORRUPT");
    const tampered = new Uint8Array(wrappedA);
    tampered[tampered.length - 1]! ^= 1;
    await rejectsCode(() => provider.unwrapDataKey("tenant/key-a", tampered), "ARTIFACT_CORRUPT");
    await rejectsCode(() => provider.wrapDataKey("../escape", plaintext), "ARTIFACT_ACCESS_DENIED");
    assert.equal(statSync(keyFile).mode & 0o777, 0o600);
    await provider.destroyKey("tenant/key-a", { reason: "phase6 security validation" });
    await rejectsCode(() => provider.unwrapDataKey("tenant/key-a", wrappedA), "ARTIFACT_ACCESS_DENIED");
    const reloaded = new LocalKeyProvider({ keyFile, stateFile });
    await rejectsCode(() => reloaded.unwrapDataKey("tenant/key-a", wrappedA), "ARTIFACT_ACCESS_DENIED");
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("phase6 SQLite paths and object keys reject traversal and symlink substitution", async () => {
  const root = mkdtempSync(path.join(tmpdir(), "tenantdb-p6-paths-"));
  try {
    const real = path.join(root, "real");
    mkdirSync(real);
    const linked = path.join(root, "linked");
    symlinkSync(real, linked, "dir");
    assert.throws(() => canonicalStorageRoot(linked), (error) => codeOf(error) === "TRANSFER_FAILED");
    assert.throws(() => stagingDatabaseFileSet(real, "backup", "../escape", "dbt-018cc251f40070008000000000000001" as never), (error) => codeOf(error) === "TRANSFER_FAILED");
    const paths = canonicalDatabaseFileSet(real, "dbt-018cc251f40070008000000000000001" as never, 0 as never);
    mkdirSync(path.dirname(paths.databasePath), { recursive: true });
    writeFileSync(paths.databasePath, "");
    chmodSync(paths.databasePath, 0o600);
    assert.equal(paths.databasePath.startsWith(canonicalStorageRoot(real)), true);

    const transport = new ObjectStorageArtifactTransport({ bucket: "phase6-security", backend: new InMemoryObjectStoreBackend() });
    const artifactId = "018cc251-f400-7000-8000-0000000000cc";
    for (const key of ["../outside.tdba", `artifacts/../${artifactId}.tdba`, `artifacts/${artifactId}/../../x.tdba`]) {
      await rejectsCode(() => transport.getArtifact({ kind: "object-storage", artifactId, key } as never), "ARTIFACT_ACCESS_DENIED");
    }
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("phase6 audit and error redaction rejects tenant payloads, SQL text, keys, and secret material", () => {
  const clean = {
    eventId: "018cc251-f400-7000-8000-0000000000dd",
    eventType: "tenant-exported",
    actorRef: "security-test",
    tenantKey: "018cc251-f400-7000-8000-0000000000ee",
    outcome: "success",
    evidenceHash: "0".repeat(64),
    createdAt: "2026-01-01T00:00:00.000Z",
    privacyClass: "operational",
  };
  assertAuditEventPrivacy(clean as never);
  assert.throws(() => assertAuditEventPrivacy({ ...clean, tenantId: "raw-tenant", payload: "row bytes" } as never), (error) => codeOf(error) === "ARTIFACT_ACCESS_DENIED");
  assert.throws(() => assertLogRecordPrivacy({ message: "INSERT INTO users VALUES('alice@example.com')", fields: {} } as never), (error) => codeOf(error) === "ARTIFACT_ACCESS_DENIED");
  const redacted = redactPrivacyValue({ tenantId: "raw-tenant", nested: { dataKey: "secret", note: "contact alice@example.com" } }) as { tenantId: string; nested: { dataKey: string; note: string } };
  assert.equal(redacted.tenantId, "[redacted]");
  assert.equal(redacted.nested.dataKey, "[redacted]");
  assert.equal(redacted.nested.note, "contact [redacted-email]");
  const err = new TenantDbError("MIGRATION_FAILED", { op: "phase6", retryable: false, message: "strong tenant SQL rejected", details: { statementClass: "DDL" } });
  assert.equal(JSON.stringify(err.toWire()).includes("INSERT INTO"), false);
  assert.equal(JSON.stringify(err.toWire()).includes("alice@example.com"), false);
});
