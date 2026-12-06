import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { createPhase4RealTestContext } from "../../src/testing/phase4-tck.js";
import { MovementController } from "../../src/controlplane/movement-controller.js";
import { DirectorySchemaReconciliationBarrier } from "../../src/controlplane/schema-reconciliation-barrier.js";
import { ObjectStorageSqliteMovementDataPlane, ObjectStorageSqliteTargetAgent } from "../../src/controlplane/object-storage-movement-data-plane.js";
import { InMemoryObjectStoreBackend, ObjectStorageArtifactTransport } from "../../src/transfer/object-artifact-transport.js";
import { SqliteOwnerOnlineBackupPort } from "../../src/sqlite/movement-backup.js";
import type { InstanceId } from "../../src/core/ids.js";

test("multi-machine copy movement uses object-storage artifacts and target-agent staging before atomic activation", { timeout: 60000 }, async () => {
  const root = mkdtempSync(path.join(tmpdir(), "tenant-db-p5-object-movement-"));
  const c = await createPhase4RealTestContext(root, false);
  try {
    const backend = new InMemoryObjectStoreBackend();
    const transport = new ObjectStorageArtifactTransport({ backend, bucket: "movementit", multipartPartSizeBytes: 5 * 1024 * 1024 });
    const backupPort = new SqliteOwnerOnlineBackupPort(c.runtime.handles, c.runtime.backend);
    const targetStorageUriForInstance = (instanceId: InstanceId, sourceStorageUri: string) => {
      const base = c.targetStorageRoots.get(instanceId) ?? c.sourceRoot;
      const sourcePath = sourceStorageUri.startsWith("file://") ? new URL(sourceStorageUri).pathname : sourceStorageUri;
      const relative = path.relative(c.sourceRoot, sourcePath);
      return new URL(`file://${path.join(base, relative)}`).href;
    };
    const targetAgent = new ObjectStorageSqliteTargetAgent({
      artifactRoot: path.join(root, "target-artifacts"), artifactCatalog: c.registry.tenantDirectory, backupPort,
      targetStorageUriForInstance, objectTransport: transport,
    });
    const dataPlane = new ObjectStorageSqliteMovementDataPlane({
      artifactRoot: path.join(root, "source-artifacts"), artifactCatalog: c.registry.tenantDirectory, backupPort,
      targetStorageUriForInstance, objectTransport: transport, targetAgent,
    });
    const controller = new MovementController({
      ownershipStore: c.store,
      lifecycle: c.lifecycle,
      dataPlane,
      instanceDirectory: c.registry.instanceDirectory,
      schemaReconciliationBarrier: new DirectorySchemaReconciliationBarrier(c.registry.tenantDirectory),
    });
    const started = await controller.startMovement({ databaseId: c.databaseId, tenantKey: "018cc251-f400-7000-8000-000000000001" as never, targetInstanceId: "instance-b" as InstanceId, kind: "operator-move", reason: "phase5 object storage integration" }, "object-copy");
    const completed = await controller.runMovement(started.movementId);
    assert.equal(completed.state, "completed");
    assert.equal(completed.evidence?.targetActivationComplete, true);
    const placement = await c.store.getPlacement(c.databaseId);
    assert.equal(placement.ownerInstanceId, "instance-b");
    assert.equal(placement.dataReadiness, "copy-verified");
    assert.equal(placement.ownerEpoch, 2n);
    assert.equal(completed.finalArtifactId !== undefined, true);
    const artifact = await c.registry.tenantDirectory.getArtifactRecord(completed.finalArtifactId!);
    assert.equal(artifact.locator.kind, "object-storage");
    const object = await transport.getArtifact(artifact.locator);
    assert.equal(object.manifest.movementId, completed.movementId);
    assert.equal(object.manifest.coverage, "complete-post-freeze");
    assert.equal((await transport.verifyArtifact(artifact.locator, object.manifest)).valid, true);
  } finally {
    await c.runtime.close().catch(() => undefined);
    c.registry.close();
    rmSync(root, { recursive: true, force: true });
  }
});
