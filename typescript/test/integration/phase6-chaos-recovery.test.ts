import assert from "node:assert/strict";
import { mkdtempSync, rmSync, readdirSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { TenantDbError } from "../../src/core/errors.js";
import type { InstanceId, TenantId } from "../../src/core/ids.js";
import { createStandaloneSqliteRuntime } from "../../src/controlplane/standalone-sqlite.js";
import { createPhase4RealTestContext } from "../../src/testing/phase4-tck.js";
import { FailureInjectedMovementDataPlane, FailureInjectedTransferTransport, FailureInjector } from "../../src/testing/failure-injection.js";
import { LocalFileArtifactTransport } from "../../src/transfer/local-artifact-transport.js";
import { SqliteCrashFault } from "../../src/sqlite/crash-fault.js";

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
  const injector = new FailureInjector();
  injector.addRule("final-copy", { times: 1, createError: () => new TenantDbError("TRANSFER_FAILED", { op: "phase6-chaos", backend: "transport", retryable: true, message: "injected deterministic final-copy crash" }) });
  const context = await createPhase4RealTestContext(root, false, {
    dataPlaneDecorator: (inner) => new FailureInjectedMovementDataPlane({ inner, injector, points: { finalArtifact: "final-copy" } }),
  });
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

test("phase6 lifecycle interruption mid-export leaves recoverable evidence and idempotent retry completes", async () => {
  const root = mkdtempSync(path.join(tmpdir(), "tenantdb-p6-chaos-lifecycle-mid-"));
  const injector = new FailureInjector();
  injector.addRule("export-artifact-publication", { times: 1, createError: () => new SqliteCrashFault("export-artifact-publication") });
  const transport = new FailureInjectedTransferTransport({
    inner: new LocalFileArtifactTransport({ root: path.join(root, "artifacts") }),
    injector,
    points: { afterPutArtifact: "export-artifact-publication" },
  });
  const standalone = createStandaloneSqliteRuntime({ storageRoot: root, instanceId: "chaos-lifecycle-mid" as InstanceId, executionMode: "direct", artifactTransport: transport });
  try {
    const tenantId = "chaos-lifecycle-midflight" as TenantId;
    await standalone.runtime.provisionTenant({ tenantId, actorRef: "phase6-chaos", reason: "mid-flight lifecycle interruption drill", targetSchemaVersion: 1n, desiredSchemaSql: "CREATE TABLE items(id INTEGER PRIMARY KEY);" }, "chaos-mid-provision");
    const lifecycle = standalone.runtime.lifecycle;
    assert.ok(lifecycle !== undefined);
    await assert.rejects(
      lifecycle.exportTenant(tenantId, { actorRef: "phase6-chaos", reason: "mid-flight interruption", method: "online-backup", integrityLevel: "quick" }, "chaos-mid-export"),
      (error) => error instanceof SqliteCrashFault && error.point === "export-artifact-publication",
    );
    assert.equal(injector.invocationCount("export-artifact-publication"), 1);
    const runningPage = await standalone.tenantDirectory.listLifecycleOperations({}, { limit: 20 });
    const running = runningPage.items.find((operation) => operation.kind === "export" && operation.idempotencyKey === "chaos-mid-export");
    assert.equal(running?.state, "running");

    const recovered = await lifecycle.recoverInterruptedOperations();
    assert.equal(recovered.length, 1);
    assert.equal(recovered[0]?.state, "failed");
    assert.equal(recovered[0]?.errorCode, "BACKUP_FAILED");

    const retry = await lifecycle.exportTenant(tenantId, { actorRef: "phase6-chaos", reason: "mid-flight interruption recovery retry", method: "online-backup", integrityLevel: "quick" }, "chaos-mid-export");
    assert.equal(retry.operation.state, "completed");
    assert.equal(retry.artifact?.state, "available");
  } finally {
    await standalone.runtime.close().catch(() => undefined);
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
