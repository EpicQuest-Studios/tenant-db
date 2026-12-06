import assert from "node:assert/strict";
import { existsSync, mkdirSync, mkdtempSync, readdirSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import test from "node:test";
import { TenantDbError } from "../../src/core/errors.js";
import { createUuidV7, parseTenantId, type DatabaseId, type InstanceId, type TenantKey } from "../../src/core/ids.js";
import { assertPlacementActivation } from "../../src/core/lifecycle-validation.js";
import { instanceRecordCodec, type PlacementRecord } from "../../src/core/records.js";
import { InProcessForwardingAdapter, OwnershipRouter } from "../../src/routing/index.js";
import { stagingDatabaseFileSet } from "../../src/sqlite/path-safety.js";
import { createPhase4RealTestContext, type Context } from "../../src/testing/phase4-tck.js";

function sourcePath(placement: PlacementRecord): string { return fileURLToPath(placement.storageUri); }
function targetPathFor(c: Context, placement: PlacementRecord): string {
  return path.join(c.targetRoot, path.relative(c.sourceRoot, sourcePath(placement)));
}
async function cleanup(c: Context): Promise<void> {
  await c.runtime.close().catch(() => undefined);
  c.registry.close();
  rmSync(c.root, { recursive: true, force: true });
}
async function fixture(sameStorage = false): Promise<Context> {
  return createPhase4RealTestContext(mkdtempSync(path.join(tmpdir(), "tenant-db-phase4-real-")), sameStorage);
}

test("real Online Backup movement produces cataloged tdba1, publishes target after commit, and quarantines source", async () => {
  const c = await fixture();
  try {
    const before = await c.store.resolvePlacement(c.databaseId);
    const movement = await c.movements.startMovement({ databaseId: c.databaseId, tenantKey: before.tenantKey!, targetInstanceId: "instance-b" as InstanceId, kind: "operator-move", reason: "real integration" }, "real-copy");
    const done = await c.movements.runMovement(movement.movementId);
    assert.equal(done.state, "completed");
    assert.equal(done.evidence?.targetActivationComplete, true);
    const artifact = await c.registry.getArtifactRecord(done.finalArtifactId!);
    assert.equal(artifact.purpose, "movement-final");
    assert.equal(artifact.state, "available");
    assert.equal(artifact.databaseId, c.databaseId);
    assert.equal(artifact.locator.metadata?.coverage, "complete-post-freeze");
    assert.equal(artifact.locator.metadata?.backupMethod, "online-backup");
    assert.match(artifact.manifestSha256, /^[0-9a-f]{64}$/);
    assert.equal(existsSync(targetPathFor(c, before)), true);
    assert.equal(existsSync(sourcePath(before)), false);
    const shardDirectory = path.dirname(sourcePath(before));
    assert.equal(readdirSync(shardDirectory).some((name) => name.startsWith(".quarantined-postcommit-")), true);
    const after = await c.store.resolvePlacement(c.databaseId);
    assert.equal(after.ownerInstanceId, "instance-b");
    assert.equal(after.ownerEpoch, 2n);
    assert.equal(after.dataReadiness, "copy-verified");
  } finally { await cleanup(c); }
});

test("same storage affinity string falls back to copy when verified backing identities differ", async () => {
  const c = await fixture();
  try {
    const before = await c.store.resolvePlacement(c.databaseId);
    const sharedRoot = path.join(c.root, "same-affinity-different-backing");
    mkdirSync(sharedRoot, { recursive: true });
    const sharedAffinity = pathToFileURL(sharedRoot).href;
    const sourceInstanceId = "instance-a" as InstanceId;
    const targetInstanceId = "instance-b" as InstanceId;
    c.registry.persistence.transaction((transaction) => {
      for (const instanceId of [sourceInstanceId, targetInstanceId]) {
        const row = transaction.readRecord("instance_records", instanceId);
        assert.notEqual(row, undefined);
        const record = instanceRecordCodec.deserialize(row);
        const updated = instanceRecordCodec.serialize({ ...record, storageAffinity: sharedAffinity, recordVersion: record.recordVersion + 1n });
        assert.equal(transaction.updateRecordCas("instance_records", instanceId, record.recordVersion, updated), true);
      }
    });
    const sourceInstance = await c.registry.instanceDirectory.getInstance(sourceInstanceId);
    const targetInstance = await c.registry.instanceDirectory.getInstance(targetInstanceId);
    assert.equal(sourceInstance.storageAffinity, sharedAffinity);
    assert.equal(targetInstance.storageAffinity, sharedAffinity);
    const sourceIdentity = sourceInstance.metadata?.["tenantDb.localStorageIdentity"] as { realPath?: unknown; device?: unknown; inode?: unknown } | undefined;
    const targetIdentity = targetInstance.metadata?.["tenantDb.localStorageIdentity"] as { realPath?: unknown; device?: unknown; inode?: unknown } | undefined;
    assert.equal(typeof sourceIdentity?.realPath, "string");
    assert.equal(typeof targetIdentity?.realPath, "string");
    assert.ok(sourceIdentity !== undefined);
    assert.ok(targetIdentity !== undefined);
    assert.notEqual(sourceIdentity.realPath, targetIdentity.realPath);
    assert.notDeepEqual([sourceIdentity.device, sourceIdentity.inode], [targetIdentity.device, targetIdentity.inode]);
    assert.equal(await c.registry.instanceDirectory.isStorageCompatible(sourceInstanceId, targetInstanceId), false);

    const movement = await c.movements.startMovement({ databaseId: c.databaseId, tenantKey: before.tenantKey!, targetInstanceId, kind: "same-storage-handoff", reason: "unverified same-affinity backing" }, "real-same-affinity-different-backing");
    assert.equal(movement.kind, "operator-move");
    assert.equal(movement.evidence?.requestedKind, "same-storage-handoff");
    assert.equal(movement.evidence?.handoffDowngradedToCopy, true);
    assert.equal(movement.evidence?.storageCompatibilityVerified, false);
    assert.equal(movement.evidence?.storageCompatibilityEvidence, undefined);
    const done = await c.movements.runMovement(movement.movementId);
    assert.equal(done.state, "completed");
    assert.equal(done.evidence?.verifiedClose, undefined);
    assert.equal(done.evidence?.targetActivationComplete, true);
    const after = await c.store.resolvePlacement(c.databaseId);
    assert.equal(after.dataReadiness, "copy-verified");
    assert.equal(existsSync(targetPathFor(c, before)), true);
    assert.equal(existsSync(sourcePath(before)), false);
  } finally { await cleanup(c); }
});

test("abort cleanup reconstructs deterministic staging when crash precedes target staging CAS", async () => {
  const c = await fixture();
  try {
    const before = await c.store.resolvePlacement(c.databaseId);
    const movement = await c.movements.startMovement({ databaseId: c.databaseId, tenantKey: before.tenantKey!, targetInstanceId: "instance-b" as InstanceId, kind: "operator-move", reason: "pre-CAS staging crash" }, "real-pre-cas-staging-abort");
    for (let i = 0; i < 4; i += 1) await c.movements.advanceMovement(movement.movementId);
    const preCas = await c.store.getMovement(movement.movementId);
    assert.equal(preCas.state, "final-copying");
    assert.equal(preCas.evidence?.targetStaging, undefined);
    const staging = stagingDatabaseFileSet(c.targetRoot, "movement", movement.movementId, c.databaseId);
    mkdirSync(staging.shardDirectory, { recursive: true, mode: 0o700 });
    writeFileSync(staging.databasePath, Buffer.from("staged bytes written before the movement CAS"));
    writeFileSync(staging.walPath, Buffer.from("wal"));
    writeFileSync(staging.shmPath, Buffer.from("shm"));
    assert.equal(existsSync(staging.databasePath), true);
    const aborting = await c.movements.abortMovement(movement.movementId, "crash-window abort");
    const aborted = await c.movements.finishAbort(aborting);
    assert.equal(aborted.state, "aborted");
    assert.equal(existsSync(staging.databasePath), false);
    assert.equal(existsSync(staging.walPath), false);
    assert.equal(existsSync(staging.shmPath), false);
    assert.equal(existsSync(sourcePath(before)), true, "source bytes must remain authoritative after no-commit abort");
    assert.equal(c.released, true);
  } finally { await cleanup(c); }
});

test("abort after target staging removes staged bytes and releases the real write fence", async () => {
  const c = await fixture();
  try {
    const before = await c.store.resolvePlacement(c.databaseId);
    const movement = await c.movements.startMovement({ databaseId: c.databaseId, tenantKey: before.tenantKey!, targetInstanceId: "instance-b" as InstanceId, kind: "operator-move", reason: "abort integration" }, "real-abort");
    for (let i = 0; i < 5; i += 1) await c.movements.advanceMovement(movement.movementId);
    const stagedMovement = await c.store.getMovement(movement.movementId);
    assert.equal(stagedMovement.state, "verifying");
    const stagedPath = (stagedMovement.evidence?.targetStaging as { stagedDatabasePath?: string } | undefined)?.stagedDatabasePath;
    assert.equal(typeof stagedPath, "string");
    assert.equal(existsSync(stagedPath!), true);
    const aborting = await c.movements.abortMovement(movement.movementId, "integration abort");
    const aborted = await c.movements.finishAbort(aborting);
    assert.equal(aborted.state, "aborted");
    assert.equal(existsSync(stagedPath!), false);
    assert.equal(existsSync(sourcePath(before)), true, "source bytes must remain authoritative after no-commit abort");
    assert.equal(c.released, true);
  } finally { await cleanup(c); }
});

test("post-commit recovery is idempotent when target publication evidence is missing after crash", async () => {
  const c = await fixture();
  try {
    const before = await c.store.resolvePlacement(c.databaseId);
    const movement = await c.movements.startMovement({ databaseId: c.databaseId, tenantKey: before.tenantKey!, targetInstanceId: "instance-b" as InstanceId, kind: "operator-move", reason: "recovery integration" }, "real-recovery");
    const done = await c.movements.runMovement(movement.movementId);
    assert.equal(done.state, "completed");
    const evidence = { ...(done.evidence ?? {}) };
    delete evidence.targetActivationComplete;
    delete evidence.targetPublication;
    delete evidence.sourceQuarantineComplete;
    const crashed = await c.store.compareAndSwapMovement(done.movementId, done.recordVersion, { kind: "evidence-update", expectedState: "completed", targetState: "completed", evidence, actorRef: "phase4-real", reason: "simulate post-commit activation evidence loss" });
    const recovered = await c.movements.recoverMovement(crashed.movementId);
    assert.equal(recovered.state, "completed");
    assert.equal(recovered.evidence?.targetActivationComplete, true);
    assert.equal(existsSync(targetPathFor(c, before)), true);
  } finally { await cleanup(c); }
});

test("unreachable source owner blocks movement instead of fabricating quiescence", async () => {
  const c = await fixture();
  try {
    const before = await c.store.resolvePlacement(c.databaseId);
    const close = await c.runtime.handles.closeAndVerify(c.databaseId);
    assert.equal(close.closeVerified, true);
    const movement = await c.movements.startMovement({ databaseId: c.databaseId, tenantKey: before.tenantKey!, targetInstanceId: "instance-b" as InstanceId, kind: "operator-move", reason: "source unavailable" }, "real-unreachable");
    await assert.rejects(c.movements.runMovement(movement.movementId), (error: unknown) => error instanceof TenantDbError && ["MOVEMENT_BLOCKED", "TRANSFER_FAILED"].includes(error.code));
    const after = await c.store.resolvePlacement(c.databaseId);
    assert.equal(after.ownerInstanceId, "instance-a");
    assert.equal(after.ownerEpoch, 1n);
  } finally { await cleanup(c); }
});

test("minimal scale-out and drain redistribution execute real movements and direct-provision barriers clear atomically", async () => {
  const c = await fixture();
  try {
    for (const tenantId of ["tenant-red-a", "tenant-red-b"]) {
      await c.runtime.provisionTenant({ tenantId: parseTenantId(tenantId), actorRef: "phase4-real", reason: "redistribution unit", targetSchemaVersion: 1n, desiredSchemaSql: "CREATE TABLE items(id INTEGER PRIMARY KEY);" }, `provision-${tenantId}`);
    }
    mkdirSync(path.join(c.root, "target-c"), { recursive: true });
    const targetCRoot = realpathSync(path.join(c.root, "target-c"));
    c.targetStorageRoots.set("instance-c", targetCRoot);
    await c.registry.instanceDirectory.registerInstance({
      instanceId: "instance-c" as InstanceId,
      incarnationId: "inc-c",
      state: "active",
      storageAffinity: pathToFileURL(targetCRoot).href,
      startedAt: new Date().toISOString() as never,
      recordVersion: 1n,
    } as never);
    const plan = await c.redistribution.createPlan({ namespaceId: "default", reason: "scale out integration" }, "redistribution-scale-out");
    assert.equal(plan.batchIds.length, 2, "three database units across three eligible instances require exactly two minimal movements");
    const firstBatch = await c.store.getShardMovementBatch(plan.batchIds[0]!);
    const directDatabaseId = "db-direct" as DatabaseId;
    const direct = await c.redistribution.createDirectProvisionedPlacement({
      databaseId: directDatabaseId,
      tenantKey: createUuidV7() as TenantKey,
      shardId: firstBatch.firstShardId,
      ownerEpoch: 1n,
      dataReadiness: "local-ready",
      storageUri: pathToFileURL(path.join(c.targetRoot, "sqlite", "shards", String(firstBatch.firstShardId), "db-direct.db")).href,
    } as never, "direct-provision-real");
    assert.equal(direct.activationBarrierBatchId, firstBatch.batchId);
    assert.throws(() => assertPlacementActivation(direct, firstBatch.targetInstanceId, "phase4-real"), (error: unknown) => error instanceof TenantDbError && error.code === "PROVISIONING_BLOCKED");
    const batchWithDirect = await c.store.getShardMovementBatch(firstBatch.batchId);
    assert.equal(batchWithDirect.items.some((item) => item.databaseId === directDatabaseId && item.directProvisioned), true, "placement creation and batch item update are atomic");
    const completed = await c.redistribution.executePlan(plan.planId);
    assert.equal(completed.state, "completed");
    const directAfter = await c.store.resolvePlacement(directDatabaseId);
    assert.equal(directAfter.activationBarrierBatchId, undefined);
    const placements = await c.store.listPlacements({}, { limit: 100 });
    const owners = new Set(placements.items.filter((p) => p.databaseId !== directDatabaseId).map((p) => p.ownerInstanceId));
    assert.equal(owners.size >= 2, true, "scale-out redistributed real database units across multiple owners");

    const drainPlan = await c.redistribution.createPlan({ namespaceId: "default", reason: "drain integration", drainInstanceIds: ["instance-a" as InstanceId] }, "redistribution-drain");
    await c.redistribution.executePlan(drainPlan.planId);
    const remaining = await c.store.listPlacements({ ownerInstanceId: "instance-a" }, { limit: 100 });
    assert.equal(remaining.items.filter((p) => p.state === "active").length, 0);
  } finally { await cleanup(c); }
});

test("forwarding requires internal auth, valid tamper-evident marker, and consumes markers at most once", async () => {
  const secret = "phase4-forwarding-secret";
  const router = new OwnershipRouter({ resolver: {} as never, forwardingSecret: secret });
  const tenant = { tenantId: "tenant-forwarding", tenantKey: "018cc251-f400-7000-8000-0000000000ff", authenticatedPrincipalRef: "test" } as never;
  const meta = router.markForwardedForRequest(tenant, "local", { requestId: "req-1", channel: "control" });
  assert.equal(meta.forwarded, true);
  let authenticated = 0;
  const adapter = new InProcessForwardingAdapter({
    forwardingSecret: secret,
    authenticate: () => { authenticated += 1; },
    handlers: { local: async () => ({ status: 200, metadata: {} }) },
  });
  const tenantContext = tenant;
  const request = { targetEndpoint: "local", tenantContext, requestMeta: meta };
  const response = await adapter.forwardOnce(request as never);
  assert.equal(response.status, 200);
  assert.equal(authenticated, 1);
  await assert.rejects(adapter.forwardOnce(request as never), (error: unknown) => error instanceof TenantDbError && error.code === "OWNER_MOVED");
  const tampered = { ...request, requestMeta: { ...meta, forwardingEvidence: { algorithm: "in-process-hmac-sha256", signature: "0".repeat(64) } } };
  await assert.rejects(adapter.forwardOnce(tampered as never), (error: unknown) => error instanceof TenantDbError && error.code === "TENANT_UNAUTHORIZED");
  assert.throws(() => new OwnershipRouter({ resolver: {} as never }).markForwarded({ requestId: "req-2", channel: "control" }), (error: unknown) => error instanceof TenantDbError && error.code === "TENANT_UNAUTHORIZED");
});
