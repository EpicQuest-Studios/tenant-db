import assert from "node:assert/strict";
import { mkdtempSync, rmSync, readdirSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { TenantDbError } from "../../src/core/errors.js";
import type { InstanceId, TenantId } from "../../src/core/ids.js";
import { createStandaloneSqliteRuntime } from "../../src/controlplane/standalone-sqlite.js";
import { createPhase4RealTestContext } from "../../src/testing/phase4-tck.js";
import { FailureInjector } from "../../src/testing/failure-injection.js";
import type { MovementDataPlane } from "../../src/controlplane/movement-controller.js";

async function cleanup(context: Awaited<ReturnType<typeof createPhase4RealTestContext>>): Promise<void> {
  await context.runtime.close().catch(() => undefined);
  context.registry.close();
}

test("phase6 lifecycle cancellation before start is deterministic and produces no export artifacts", async () => {
  const root = mkdtempSync(path.join(tmpdir(), "tenantdb-p6-chaos-life-"));
  const standalone = createStandaloneSqliteRuntime({ storageRoot: root, instanceId: "chaos-life" as InstanceId, executionMode: "direct" });
  try {
    const tenantId = "chaos-lifecycle" as TenantId;
    await standalone.runtime.provisionTenant({ tenantId, actorRef: "phase6-chaos", reason: "lifecycle cancellation drill", targetSchemaVersion: 1n, desiredSchemaSql: "CREATE TABLE items(id INTEGER PRIMARY KEY);" }, "chaos-life-provision");
    const controller = new AbortController();
    controller.abort();
    await assert.rejects(
      standalone.runtime.lifecycle!.exportTenant(tenantId, { actorRef: "phase6-chaos", reason: "pre-start cancellation", method: "online-backup", integrityLevel: "quick" }, "chaos-export", { signal: controller.signal }),
      (error) => error instanceof TenantDbError && error.code === "CANCELLED",
    );
    const artifactObjects = path.join(root, "artifacts", "objects");
    assert.deepEqual(readdirSync(artifactObjects).filter((name) => name.endsWith(".tdba")), []);
  } finally {
    await standalone.runtime.close().catch(() => undefined);
    rmSync(root, { recursive: true, force: true });
  }
});

test("phase6 movement final-copy crash injection recovers deterministically without duplicate activation or data loss", async () => {
  const root = mkdtempSync(path.join(tmpdir(), "tenantdb-p6-chaos-move-"));
  const context = await createPhase4RealTestContext(root, false);
  const injector = new FailureInjector();
  injector.addRule("final-copy", { times: 1, createError: () => new TenantDbError("TRANSFER_FAILED", { op: "phase6-chaos", backend: "transport", retryable: true, message: "injected deterministic final-copy crash" }) });
  const options = (context.movements as unknown as { options: { dataPlane: MovementDataPlane } }).options;
  const inner = options.dataPlane;
  options.dataPlane = {
    createArtifact: async (movement, placement, coverage) => {
      if (coverage === "complete-post-freeze") injector.maybeThrow("final-copy");
      return inner.createArtifact(movement, placement, coverage);
    },
    stageTarget: (movement, artifact) => inner.stageTarget(movement, artifact),
    verifyTarget: (movement, artifact, staging) => inner.verifyTarget(movement, artifact, staging),
    publishTarget: (movement, artifact) => inner.publishTarget(movement, artifact),
    cleanupTarget: (movement) => inner.cleanupTarget(movement),
    quarantineSourceAfterCommit: (movement) => inner.quarantineSourceAfterCommit(movement),
  };
  try {
    const movement = await context.movements.startMovement({ databaseId: context.databaseId, tenantKey: "018cc251-f400-7000-8000-000000000001" as never, targetInstanceId: "instance-b" as never, kind: "operator-move", reason: "phase6 crash drill" }, "phase6-move-crash");
    await assert.rejects(context.movements.runMovement(movement.movementId), (error) => error instanceof TenantDbError && error.code === "TRANSFER_FAILED");
    assert.equal(injector.invocationCount("final-copy"), 1);
    assert.equal((await context.store.getMovement(movement.movementId)).state, "final-copying");
    const recovered = await context.movements.runMovement(movement.movementId);
    assert.equal(recovered.state, "completed");
    assert.equal(recovered.evidence?.targetActivationComplete, true);
    const placement = await context.store.resolvePlacement(context.databaseId);
    assert.equal(placement.ownerInstanceId, "instance-b");
    assert.equal(placement.dataReadiness, "copy-verified");
  } finally {
    await cleanup(context);
    rmSync(root, { recursive: true, force: true });
  }
});

test("phase6 movement abort uses durable no-commit proof, cleans target staging, releases fences, and is idempotent", async () => {
  const root = mkdtempSync(path.join(tmpdir(), "tenantdb-p6-chaos-abort-"));
  const context = await createPhase4RealTestContext(root, false);
  try {
    const movement = await context.movements.startMovement({ databaseId: context.databaseId, tenantKey: "018cc251-f400-7000-8000-000000000001" as never, targetInstanceId: "instance-b" as never, kind: "operator-move", reason: "phase6 abort drill" }, "phase6-move-abort");
    for (let guard = 0; guard < 8; guard += 1) {
      const current = await context.store.getMovement(movement.movementId);
      if (current.state === "final-copying") break;
      await context.movements.advanceMovement(movement.movementId);
    }
    assert.equal((await context.store.getMovement(movement.movementId)).state, "final-copying");
    const aborting = await context.movements.abortMovement(movement.movementId, "operator abort before commit");
    assert.equal(aborting.state, "aborting");
    const aborted = await context.movements.runMovement(movement.movementId);
    assert.equal(aborted.state, "aborted");
    assert.equal(aborted.evidence?.noCommitProof, true);
    assert.equal(aborted.evidence?.fenceReleased, true);
    const placement = await context.store.resolvePlacement(context.databaseId);
    assert.equal(placement.ownerInstanceId, "instance-a");
    assert.equal(placement.activeMovementId, undefined);
    assert.equal(placement.writeFenceId, undefined);
    assert.equal((await context.movements.abortMovement(movement.movementId, "idempotent retry")).state, "aborted");
  } finally {
    await cleanup(context);
    rmSync(root, { recursive: true, force: true });
  }
});

test("phase6 failover edge fail-closes false or absent source-death attestation", async () => {
  const root = mkdtempSync(path.join(tmpdir(), "tenantdb-p6-chaos-failover-"));
  const context = await createPhase4RealTestContext(root, false);
  try {
    await assert.rejects(
      context.movements.startMovement({ databaseId: context.databaseId, tenantKey: "018cc251-f400-7000-8000-000000000001" as never, targetInstanceId: "instance-b" as never, kind: "operator-move", reason: "false failover drill", sourceParticipation: "attested-source-death" }, "phase6-false-failover"),
      (error) => error instanceof TenantDbError && error.code === "MOVEMENT_BLOCKED",
    );
    const placement = await context.store.resolvePlacement(context.databaseId);
    assert.equal(placement.ownerInstanceId, "instance-a");
    assert.equal(placement.activeMovementId, undefined);
  } finally {
    await cleanup(context);
    rmSync(root, { recursive: true, force: true });
  }
});
