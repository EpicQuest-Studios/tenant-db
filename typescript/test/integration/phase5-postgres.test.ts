import assert from "node:assert/strict";
import test from "node:test";
import postgres, { type Sql } from "postgres";
import { createHash, randomBytes } from "node:crypto";
import { createPostgresControlPlaneRegistry, type PostgresControlPlaneRegistry } from "../../src/postgres/control-plane-registry.js";
import { epochMillisecondsToTimestamp } from "../../src/core/timestamps.js";
import { createUuidV7, parseDatabaseId, parseTenantId, parseTenantKey, type DatabaseId, type InstanceId, type TenantKey, type VirtualShardId } from "../../src/core/ids.js";
import { artifactRecordCodec, type ArtifactRecord, type InstanceRecord, type TenantArtifactManifest } from "../../src/core/records.js";
import { OperatorFailoverPolicy, type RpoEvidence } from "../../src/controlplane/failover-policy.js";
import { RestoreFailoverCoordinator, type RestoreFailoverDataPlane } from "../../src/controlplane/restore-failover.js";
import { RegistryRecoveryWorkflow, type RegistryScanObservation } from "../../src/controlplane/registry-recovery.js";
import { InMemoryObjectStoreBackend, ObjectStorageArtifactTransport } from "../../src/transfer/object-artifact-transport.js";

const databaseUrl = process.env.TENANTDB_PG_URL;
const ts = () => epochMillisecondsToTimestamp(1_700_000_000_000);
const tenantKey = "018cc251-f400-7000-8000-000000000001" as TenantKey;
const databaseId = "db-p5-it" as DatabaseId;
const source = "instance-a" as InstanceId;
const target = "instance-b" as InstanceId;
const shardId = 0 as VirtualShardId;
const artifactId = "018cc251-f400-7000-8000-000000000621";
const movementId = "018cc251-f400-7000-8000-000000000622";
const schemaFreezeId = "018cc251-f400-7000-8000-000000000623";
const digest = "b".repeat(64);

async function isolatedRegistry(t: test.TestContext): Promise<{ registry: PostgresControlPlaneRegistry; schema: string; admin: Sql }> {
  const schema = `itest_${randomBytes(6).toString("hex")}`;
  const admin = postgres(databaseUrl!, { max: 1, prepare: false, onnotice: () => undefined });
  const sql = postgres(databaseUrl!, { max: 4, prepare: false, onnotice: () => undefined });
  const registry = await createPostgresControlPlaneRegistry({ sql, schema });
  t.after(async () => {
    await registry.close().catch(() => undefined);
    await admin.unsafe(`DROP SCHEMA IF EXISTS ${schema} CASCADE`).catch(() => undefined);
    await admin.end().catch(() => undefined);
  });
  return { registry, schema, admin };
}

async function seed(registry: PostgresControlPlaneRegistry): Promise<void> {
  for (const id of [source, target]) {
    await registry.instanceDirectory.registerInstance({ instanceId: id, incarnationId: `inc-${id}`, state: "active", storageAffinity: `file:///${id}`, startedAt: ts(), recordVersion: 1n } as InstanceRecord);
  }
  await registry.ownershipStore.createPlacement({ databaseId, tenantKey, shardId, ownerInstanceId: source, ownerEpoch: 1n, state: "active", dataReadiness: "local-ready", storageUri: "file:///source/db.sqlite", recordVersion: 1n, updatedAt: ts() } as never, "placement");
  await registry.tenantDirectory.putArtifactRecord({
    artifactId, tenantKey, databaseId, purpose: "backup", state: "available",
    locator: { kind: "object-storage", uri: "s3://phase5/artifact", objectVersion: "v1", metadata: { coverage: "consistent-snapshot", artifactKey: "artifact", manifestKey: "manifest" } },
    manifestSha256: digest, retentionClass: "test", createdAt: ts(), validatedAt: ts(), recordVersion: 1n,
  } satisfies ArtifactRecord);
}

test("PG artifact rows written in Go shape decode through registry-core and ownership commit", { skip: databaseUrl === undefined ? "TENANTDB_PG_URL is unset" : false, timeout: 30000 }, async (t) => {
  const { registry, admin, schema } = await isolatedRegistry(t);
  await seed(registry);
  const goArtifactId = "018cc251-f400-7000-8000-000000000634";
  const goMovementId = "018cc251-f400-7000-8000-000000000635";
  const writeFenceId = "018cc251-f400-7000-8000-000000000636";
  const storedSha256 = "c".repeat(64);
  const goDocument = {
    artifactId: goArtifactId,
    tenantKey,
    databaseId,
    purpose: "movement-final",
    coverage: "complete-post-freeze",
    state: "available",
    locator: {
      transport: "object-storage",
      backend: "s3",
      artifactId: goArtifactId,
      key: `artifacts/${goArtifactId}.tdba`,
      versionId: "object-version-1",
      manifestKey: `artifacts/${goArtifactId}.manifest.json`,
      manifestVersionId: "manifest-version-1",
      metadata: {
        purpose: "movement-final",
        coverage: "complete-post-freeze",
        movementId: goMovementId,
        writeFenceId,
        writeFenceSequence: "1",
      },
    },
    manifestSha256: digest,
    storedByteLength: "128",
    storedSha256,
    retentionClass: "movement",
    createdAt: ts(),
    validatedAt: ts(),
    recordVersion: "1",
  };
  await admin.unsafe(
    `INSERT INTO ${schema}.canonical_records(record_table,record_key,document,record_version) VALUES('artifact_records',$1,$2::jsonb,1)`,
    [goArtifactId, JSON.stringify(goDocument)],
  );

  const decoded = await registry.canonicalStore.transaction(async (tx) => {
    const record = await tx.readRecord("artifact_records", goArtifactId, artifactRecordCodec, true);
    if (record === undefined) throw new Error("inserted Go-shaped artifact row is missing");
    return record;
  });
  assert.equal(decoded.coverage, "complete-post-freeze");
  assert.equal(decoded.storedByteLength, 128n);
  assert.equal(decoded.storedSha256, storedSha256);

  const placement = await registry.ownershipStore.getPlacement(databaseId);
  await registry.ownershipStore.compareAndSwapPlacement(databaseId, placement.recordVersion, {
    kind: "state-transition",
    actorRef: "phase5-postgres-test",
    reason: "arrange Go artifact commit",
    expectedState: "active",
    targetState: "quiesced",
    patch: { activeMovementId: goMovementId, targetInstanceId: target, schemaFreezeId, writeFenceId, writeFenceSequence: "1" },
  });
  await registry.ownershipStore.createMovement({
    movementId: goMovementId,
    idempotencyKey: "go-shaped-artifact-commit",
    databaseId,
    shardId,
    kind: "operator-move",
    sourceInstanceId: source,
    targetInstanceId: target,
    sourceOwnerEpoch: 1n,
    sourceParticipation: "participating-source",
    state: "switching",
    schemaFreezeId,
    writeFenceId,
    finalArtifactId: goArtifactId,
    evidence: { finalArtifactCompletePostFreeze: true, targetVerificationComplete: true, finalArtifactSha256: digest },
    createdAt: ts(),
    updatedAt: ts(),
    recordVersion: 1n,
  }, "go-shaped-artifact-commit");
  const arranged = await registry.ownershipStore.getPlacement(databaseId);
  const committed = await registry.ownershipStore.commitMovement({
    movementId: goMovementId,
    expectedMovementRecordVersion: 1n,
    expectedPlacementRecordVersion: arranged.recordVersion,
    targetState: "active",
    targetDataReadiness: "copy-verified",
    finalArtifactId: goArtifactId,
    finalManifestSha256: digest,
    schemaFreezeId,
    writeFenceId,
    writeFenceSequence: 1n,
  });
  assert.equal(committed.movement.state, "completed");
  assert.equal(committed.placement.ownerInstanceId, target);
  assert.equal((await registry.tenantDirectory.getArtifactRecord(goArtifactId)).storedByteLength, 128n);
});

test("PG tenant creation serializes concurrent same-tenant incarnations with distinct tenant keys", { skip: databaseUrl === undefined ? "TENANTDB_PG_URL is unset" : false, timeout: 30000 }, async (t) => {
  const { registry, admin, schema } = await isolatedRegistry(t);
  const tenantId = parseTenantId(`race-${randomBytes(4).toString("hex")}`);
  const makeRecord = (tenantKeyValue: string) => ({
    tenantId, tenantKey: parseTenantKey(tenantKeyValue), isolation: "sqlite-database" as const, state: "provisioning" as const,
    databaseId: parseDatabaseId(`dbt-${randomBytes(16).toString("hex")}`),
    lifecycleGeneration: 1n, createdAt: ts(), updatedAt: ts(), recordVersion: 1n,
  });
  const attempts = await Promise.allSettled([
    registry.tenantDirectory.createTenant(makeRecord(createUuidV7()), `race-a-${tenantId}`),
    registry.tenantDirectory.createTenant(makeRecord(createUuidV7()), `race-b-${tenantId}`),
    registry.tenantDirectory.createTenant(makeRecord(createUuidV7()), `race-c-${tenantId}`),
    registry.tenantDirectory.createTenant(makeRecord(createUuidV7()), `race-d-${tenantId}`),
  ]);
  assert.equal(attempts.filter((attempt) => attempt.status === "fulfilled").length, 1, attempts.map((attempt) => attempt.status === "rejected" ? String(attempt.reason) : "ok").join(","));
  const rows = await admin.unsafe(
    `SELECT count(*)::int AS count FROM ${schema}.canonical_records WHERE record_table='tenant_records' AND document->>'tenantId'=$1 AND COALESCE(document->>'state','') NOT IN ('purged','erased')`,
    [tenantId],
  );
  assert.equal(rows[0]?.count, 1);
});

class FakeRestoreDataPlane implements RestoreFailoverDataPlane {
  async validateArtifact(_movement: never, artifact: ArtifactRecord) { return { artifactId: artifact.artifactId, manifestSha256: artifact.manifestSha256, byteLength: 128n, coverage: String(artifact.locator.metadata?.coverage ?? "consistent-snapshot") }; }
  async stageRestore() { return { staged: true }; }
  async verifyRestoredTarget() { return { verified: true, schemaCompatible: true }; }
  async publishRestoredTarget() { return { published: true }; }
  async cleanupFailedRestore() {}
}

function scan(ownerEpoch: bigint, generation: bigint, suffix: string, digestSuffix = "x", instanceId: InstanceId = source): RegistryScanObservation {
  return {
    databaseId, tenantKey, instanceId, storageUri: "file:///source/db.sqlite", ownerEpoch, placementGeneration: generation,
    shardId, artifactIds: [artifactId], catalogDigest: digestSuffix, evidenceRef: `evidence-${suffix}`, scannedAt: ts(),
  };
}

test("PG ownership store executes restore-failover atomically and retries completed commit idempotently", { skip: databaseUrl === undefined ? "TENANTDB_PG_URL is unset" : false, timeout: 30000 }, async (t) => {
  const { registry } = await isolatedRegistry(t);
  await seed(registry);
  let sequence = 0;
  const coordinator = new RestoreFailoverCoordinator({
    ownershipStore: registry.ownershipStore,
    tenantDirectory: registry.tenantDirectory,
    instanceDirectory: registry.instanceDirectory,
    dataPlane: new FakeRestoreDataPlane(),
    policy: new OperatorFailoverPolicy({ now: () => Date.parse(ts()) }),
    now: ts,
    id: () => sequence++ === 0 ? movementId : schemaFreezeId,
  });
  const rpo: RpoEvidence = {
    artifactId, artifactCreatedAt: ts(), artifactCoverage: "consistent-snapshot", acceptedRpo: { maximumLossNanoseconds: "60000000000" },
    acknowledgedBy: "operator:test", acknowledgedAt: ts(), acknowledgedRpoLoss: true,
  };
  const started = await coordinator.startRestoreFailover({
    movementId, databaseId, tenantKey, targetInstanceId: target, artifactId, mode: "manual-operator-approval",
    attestationEvidence: { kind: "operator-approved", authorityRef: "operator:test", proofRef: "proof:source-decommissioned", createdAt: ts(), reversible: false },
    rpoEvidence: rpo, operatorApprovalRef: "approval-1", reason: "postgres integration failover",
  }, "restore-valid");
  const beforeCommit = await registry.ownershipStore.getMovement(started.movementId);
  const completed = await coordinator.runRestoreFailover(started.movementId);
  assert.equal(completed.state, "completed");
  const placement = await registry.ownershipStore.getPlacement(databaseId);
  assert.equal(placement.ownerInstanceId, target);
  assert.equal(placement.ownerEpoch, 2n);
  assert.equal(placement.dataReadiness, "restore-verified");
  const sourceRecord = await registry.instanceDirectory.getInstance(source);
  assert.equal(sourceRecord.state, "decommissioned");
  assert.equal((sourceRecord.metadata?.decommissionAttestation as { kind?: unknown } | undefined)?.kind, "operator-approved");
  const retry = await registry.ownershipStore.commitMovement({ movementId, expectedMovementRecordVersion: beforeCommit.recordVersion, expectedPlacementRecordVersion: 1n, targetState: "active", targetDataReadiness: "restore-verified", finalArtifactId: artifactId, finalManifestSha256: digest, schemaFreezeId: completed.schemaFreezeId! });
  assert.equal(retry.terminal, true);
  assert.equal(retry.placement.ownerEpoch, 2n);
});

test("PG registry rebuild advances owner epochs, quarantines ambiguity, and requires conformance before resume", { skip: databaseUrl === undefined ? "TENANTDB_PG_URL is unset" : false, timeout: 30000 }, async (t) => {
  const { registry } = await isolatedRegistry(t);
  await seed(registry);
  const observations = [scan(3n, 4n, "one")];
  const marked: string[] = [];
  const workflow = new RegistryRecoveryWorkflow({
    ownershipStore: registry.ownershipStore,
    scanner: { scan: async () => observations },
    markInstanceRecovering: async (instanceId) => { marked.push(instanceId); },
    now: ts,
  });
  const report = await workflow.rebuildRegistry();
  assert.equal(report.rebuiltCount, 1);
  assert.deepEqual(marked, [source]);
  let placement = await registry.ownershipStore.getPlacement(databaseId);
  assert.equal(placement.ownerEpoch, 4n);
  assert.equal(placement.placementGeneration, 5n);
  assert.equal(placement.state, "quarantined");
  assert.equal(placement.dataReadiness, "unknown");
  await assert.rejects(() => workflow.completeRecovery(databaseId, { passed: false, vectorSet: "phase5" }));
  const resumed = await workflow.completeRecovery(databaseId, { passed: true, vectorSet: "phase5" });
  assert.equal(resumed.state, "active");

  observations.splice(0, observations.length, scan(5n, 6n, "left", "left-digest"), scan(5n, 6n, "right", "right-digest", target));
  const ambiguous = await workflow.rebuildRegistry();
  assert.equal(ambiguous.quarantinedCount, 1);
  placement = await registry.ownershipStore.getPlacement(databaseId);
  assert.equal(placement.state, "quarantined");
  assert.equal(placement.ownerEpoch, 6n);
  assert.equal(placement.placementGeneration, 7n);
  const resolved = await workflow.resolveAmbiguity(databaseId, "evidence-right", "operator:test");
  assert.equal(resolved.ownerEpoch, 7n);
  assert.equal(resolved.placementGeneration, 8n);
  assert.equal(resolved.state, "quarantined");
});

test("PG registry rebuild durably creates quarantined placement for ambiguity after registry loss", { skip: databaseUrl === undefined ? "TENANTDB_PG_URL is unset" : false, timeout: 30000 }, async (t) => {
  const { registry } = await isolatedRegistry(t);
  const observations = [scan(5n, 6n, "left", "left-digest"), scan(5n, 6n, "right", "right-digest", target)];
  const workflow = new RegistryRecoveryWorkflow({
    ownershipStore: registry.ownershipStore,
    scanner: { scan: async () => observations },
    markInstanceRecovering: async () => undefined,
    now: ts,
  });
  const report = await workflow.rebuildRegistry();
  assert.equal(report.quarantinedCount, 1);
  const placement = await registry.ownershipStore.getPlacement(databaseId);
  assert.equal(placement.state, "quarantined");
  assert.equal(placement.dataReadiness, "unknown");
  assert.equal(placement.recoveryEvidence?.kind, "registry-rebuild-ambiguity");
  const resolved = await workflow.resolveAmbiguity(databaseId, "evidence-right", "operator:test");
  assert.equal(resolved.state, "quarantined");
  assert.equal(resolved.ownerEpoch, 7n);
});

test("object storage lifecycle publishes immutable versions, cleans incomplete multipart, blocks legal hold, and erases all versions", { skip: databaseUrl === undefined ? "TENANTDB_PG_URL is unset" : false, timeout: 30000 }, async (t) => {
  const { registry } = await isolatedRegistry(t);
  const backend = new InMemoryObjectStoreBackend({ now: () => 1000 });
  const transport = new ObjectStorageArtifactTransport({ backend, bucket: "phase5it", multipartPartSizeBytes: 5 * 1024 * 1024 });
  const objectArtifactId = "018cc251-f400-7000-8000-000000000624";
  const payload = new Uint8Array(5 * 1024 * 1024 + 9); payload.fill(9);
  const hash = createHash("sha256").update(payload).digest("hex");
  const manifest: TenantArtifactManifest = {
    formatVersion: 1, envelope: "tdba1", artifactId: objectArtifactId, purpose: "backup", artifactKind: "sqlite-database-image", engine: "sqlite", isolation: "sqlite-database",
    tenantKey, databaseId, coverage: "consistent-snapshot", payloadMediaType: "application/octet-stream", compression: "none",
    payloadByteLength: BigInt(payload.length), payloadSha256: hash, createdAt: ts(), storedByteLength: BigInt(payload.length), storedSha256: hash,
  };
  const locator = await transport.putArtifact(manifest, (async function* () { yield payload.subarray(0, 5 * 1024 * 1024); yield payload.subarray(5 * 1024 * 1024); })());
  assert.equal(locator.transport, "object-storage");
  assert.equal(locator.key, `artifacts/${objectArtifactId}.tdba`);
  assert.equal(locator.manifestKey, `artifacts/${objectArtifactId}.manifest.json`);
  assert.equal(typeof locator.versionId, "string");
  assert.equal((await transport.verifyArtifact(locator, manifest)).valid, true);
  await registry.tenantDirectory.putArtifactRecord({
    artifactId: objectArtifactId, tenantKey, databaseId, purpose: "backup", state: "available", locator, manifestSha256: hash,
    retentionClass: "test", createdAt: ts(), validatedAt: ts(), recordVersion: 1n,
  } satisfies ArtifactRecord);
  const artifactKey = String(locator.metadata?.artifactKey);
  await backend.putObject({ key: artifactKey, body: new Uint8Array([1]) });
  const orphan = await backend.createMultipartUpload("staging/orphan/envelope.tdba");
  await backend.uploadPart("staging/orphan/envelope.tdba", orphan.uploadId, 1, new Uint8Array([1]));
  assert.equal((await transport.purgeIncompleteMultipartUploads(1001, 0)).abortedUploadIds.length, 1);
  const blocked = await transport.deleteArtifact(locator, { reason: "erase", legalHoldId: "hold-1", includeVersions: true });
  assert.equal(blocked.state, "blocked");
  const deleted = await transport.deleteArtifact(locator, { reason: "erase", includeVersions: true });
  assert.equal(deleted.state, "deleted");
  assert.equal((await backend.listObjectVersions(artifactKey)).filter((version) => version.key === artifactKey).length, 0);
});

test("PG ownership store atomically validates direct-provision barriers and rejects non-final artifact lineage", { skip: databaseUrl === undefined ? "TENANTDB_PG_URL is unset" : false, timeout: 30000 }, async (t) => {
  const { registry } = await isolatedRegistry(t);
  await seed(registry);
  const namespace = { namespaceId: "default", virtualShardCount: 256, queryPhysicalShardGroupSize: 4, hashAlgorithm: "sha256-first8be-mod-v" as const, hashVersion: 1 as const, state: "active" as const, createdAt: ts(), recordVersion: 1n };
  await registry.ownershipStore.createPlacementNamespace(namespace, "ns");
  const batchId = "018cc251-f400-7000-8000-000000000631";
  const planId = "018cc251-f400-7000-8000-000000000632";
  await registry.ownershipStore.initializeShardAssignment({ namespaceId: "default", shardId, ownerInstanceId: source, state: "redistributing", generation: 1n, targetInstanceId: target, activeBatchId: batchId, updatedAt: ts(), recordVersion: 1n }, "assign");
  await registry.ownershipStore.createRedistributionPlan({ planId, namespaceId: "default", state: "executing", membershipSnapshot: { eligible: [source, target] }, batchIds: [batchId], reason: "phase5 pg test", createdAt: ts(), updatedAt: ts(), recordVersion: 1n } as never, "plan");
  await registry.ownershipStore.createShardMovementBatch({ batchId, planId, firstShardId: shardId, shardCount: 1, sourceInstanceId: source, targetInstanceId: target, assignmentGeneration: 1n, state: "executing", items: [], createdAt: ts(), updatedAt: ts(), recordVersion: 1n }, "batch");
  const directDatabaseId = "db-p5-direct" as DatabaseId;
  const direct = await registry.ownershipStore.createDirectProvisionedPlacement({ databaseId: directDatabaseId, tenantKey, shardId, ownerInstanceId: target, ownerEpoch: 1n, state: "inactive", dataReadiness: "local-ready", activationBarrierBatchId: batchId, storageUri: "file:///target/direct.sqlite", recordVersion: 1n, updatedAt: ts() } as never, "direct");
  assert.equal(direct.batch.items.length, 1);
  const retry = await registry.ownershipStore.createDirectProvisionedPlacement({ databaseId: directDatabaseId, tenantKey, shardId, ownerInstanceId: target, ownerEpoch: 1n, state: "inactive", dataReadiness: "local-ready", activationBarrierBatchId: batchId, storageUri: "file:///target/direct.sqlite", recordVersion: 1n, updatedAt: ts() } as never, "direct");
  assert.equal(retry.batch.items.length, 1);
  const completing = await registry.ownershipStore.compareAndSwapShardMovementBatch(batchId, retry.batch.recordVersion, { kind: "state-transition", actorRef: "test", reason: "complete", expectedState: "executing", targetState: "completing" });
  const assignment = await registry.ownershipStore.getShardAssignment("default", shardId);
  const committed = await registry.ownershipStore.commitShardBatch({ batchId, expectedBatchRecordVersion: completing.recordVersion, expectedAssignmentRecordVersion: assignment.recordVersion, completedItems: completing.items as never });
  assert.equal(committed.batch.state, "committed");
  assert.equal(committed.assignment.ownerInstanceId, target);
  assert.equal((await registry.ownershipStore.getPlacement(directDatabaseId)).activationBarrierBatchId, undefined);

  const invalidMovementId = "018cc251-f400-7000-8000-000000000633";
  const invalidArtifactId = artifactId;
  const placement = await registry.ownershipStore.getPlacement(databaseId);
  await registry.ownershipStore.compareAndSwapPlacement(databaseId, placement.recordVersion, { kind: "state-transition", actorRef: "test", reason: "arrange invalid commit", expectedState: "active", targetState: "quiesced", patch: { activeMovementId: invalidMovementId, targetInstanceId: target, schemaFreezeId: schemaFreezeId, writeFenceId: schemaFreezeId, writeFenceSequence: "1" } as never });
  await registry.ownershipStore.createMovement({ movementId: invalidMovementId, idempotencyKey: "invalid-movement", databaseId, shardId, kind: "operator-move", sourceInstanceId: source, targetInstanceId: target, sourceOwnerEpoch: 1n, sourceParticipation: "participating-source", state: "switching", schemaFreezeId, writeFenceId: schemaFreezeId, finalArtifactId: invalidArtifactId, evidence: { finalArtifactCompletePostFreeze: true, targetVerificationComplete: true, finalArtifactSha256: digest }, createdAt: ts(), updatedAt: ts(), recordVersion: 1n } as never, "invalid-movement");
  const arranged = await registry.ownershipStore.getPlacement(databaseId);
  await assert.rejects(
    () => registry.ownershipStore.commitMovement({ movementId: invalidMovementId, expectedMovementRecordVersion: 1n, expectedPlacementRecordVersion: arranged.recordVersion, targetState: "active", targetDataReadiness: "copy-verified", finalArtifactId: invalidArtifactId, finalManifestSha256: digest, schemaFreezeId, writeFenceId: schemaFreezeId, writeFenceSequence: 1n }),
    (error: unknown) => error instanceof Error && ("code" in error ? (error as { code?: string }).code === "TRANSFER_FAILED" || (error as { code?: string }).code === "MOVEMENT_BLOCKED" : false),
  );
  const after = await registry.ownershipStore.getPlacement(databaseId);
  assert.equal(after.ownerInstanceId, source);
  assert.equal(after.ownerEpoch, 1n);
  assert.equal((await registry.ownershipStore.getMovement(invalidMovementId)).state, "switching");
});

test("PG control-plane registry migration is idempotent under concurrent multi-instance bootstrap", { skip: databaseUrl === undefined ? "TENANTDB_PG_URL is unset" : false, timeout: 30000 }, async (t) => {
  const schema = `itest_${randomBytes(6).toString("hex")}`;
  const admin = postgres(databaseUrl!, { max: 1, prepare: false, onnotice: () => undefined });
  t.after(async () => {
    await admin.unsafe(`DROP SCHEMA IF EXISTS ${schema} CASCADE`).catch(() => undefined);
    await admin.end().catch(() => undefined);
  });
  await Promise.all(Array.from({ length: 4 }, async () => {
    const sql = postgres(databaseUrl!, { max: 2, prepare: false, onnotice: () => undefined });
    const registry = await createPostgresControlPlaneRegistry({ sql, schema });
    await registry.close();
  }));
  const rows = await admin.unsafe(`SELECT schema_version FROM ${schema}.registry_meta WHERE singleton=true`);
  assert.equal(Number((rows[0] as { schema_version?: unknown }).schema_version), 1);
});
