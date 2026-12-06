import assert from "node:assert/strict";
import test from "node:test";
import type { JsonObject } from "../../src/core/canonical-json.js";
import { TenantDbError } from "../../src/core/errors.js";
import type { DatabaseId, InstanceId } from "../../src/core/ids.js";
import type { SafePath, WriteFence } from "../../src/core/ports.js";
import { epochMillisecondsToTimestamp } from "../../src/core/timestamps.js";
import { OperatorFailoverPolicy } from "../../src/controlplane/failover-policy.js";
import { LitestreamReplicationAdapter, type LitestreamObservedPosition, type LitestreamSupervisor } from "../../src/adapters/litestream/index.js";
import { KubernetesPlatformAdapter, type KubernetesClient } from "../../src/k8s/index.js";

const ts = () => epochMillisecondsToTimestamp(1_700_000_000_000);

test("operator failover policy rejects heartbeat suspicion and accepts high-assurance manual evidence", () => {
  const policy = new OperatorFailoverPolicy({ now: () => Date.parse(ts()) });
  const instance = { instanceId: "instance-b" as InstanceId, incarnationId: "inc", state: "active" as const, startedAt: ts(), recordVersion: 1n };
  const rpo = { artifactId: "artifact", artifactCreatedAt: ts(), artifactCoverage: "consistent-snapshot", acceptedRpo: { maximumLossNanoseconds: "1" }, acknowledgedBy: "op", acknowledgedAt: ts(), acknowledgedRpoLoss: true };
  const base = { mode: "manual-operator-approval" as const, targetInstance: instance as never, rpoEvidence: rpo, operatorApprovalRef: "approval" };
  assert.equal(policy.evaluateRestoreFailover({ ...base, attestation: { kind: "heartbeat-timeout-suspect", authorityRef: "monitor", createdAt: ts(), reversible: true } }).permitted, false);
  assert.equal(policy.evaluateRestoreFailover({ ...base, attestation: { kind: "operator-approved", authorityRef: "op", proofRef: "proof", createdAt: ts(), reversible: false } }).permitted, true);
});

function litestreamFixture(): { readonly positions: Map<string, LitestreamObservedPosition>; readonly supervisor: LitestreamSupervisor } {
  const positions = new Map<string, LitestreamObservedPosition>();
  const supervisor: LitestreamSupervisor = {
    startReplica: async (databaseId) => ({ process: "litestream", databaseId }),
    stopReplica: async () => ({ stopped: true }),
    position: async (databaseId) => positions.get(databaseId) ?? { generation: "g1", index: "0", updatedAt: ts() },
    checkpoint: async () => ({ checkpointed: true }),
    listObjects: async () => [],
    purgeObjects: async () => ({ purged: true }),
  };
  return { positions, supervisor };
}

function litestreamFence(databaseId: DatabaseId): WriteFence {
  return { fenceId: "018cc251-f400-7000-8000-000000000701", databaseId, ownerEpoch: 2n, fenceSequence: 7n, scope: "application-writes-and-tenantdb-content", state: "active", createdAt: ts() };
}

test("litestream adapter fails closed as uncertified out-of-band DR without conformance evidence", async () => {
  const { supervisor } = litestreamFixture();
  const adapter = new LitestreamReplicationAdapter(supervisor);
  const db = "db-litestream" as DatabaseId;
  const fence = litestreamFence(db);
  const ownershipConfig = { ownershipCommitEvidence: { committed: true, ownerEpoch: "2", generation: "g1" } };
  const operations: ReadonlyArray<readonly [string, () => Promise<unknown>]> = [
    ["enroll", () => adapter.enrollReplica(db, "/tmp/db" as SafePath, ownershipConfig)],
    ["position", () => adapter.getReplicaPosition(db)],
    ["barrier", () => adapter.waitForReplicaBarrier(db, fence)],
    ["pause", () => adapter.pauseReplica(db, "movement freeze")],
    ["resume", () => adapter.resumeReplica(db)],
    ["detach", () => adapter.detachReplica(db, fence)],
    ["purge", () => adapter.purgeReplica({ process: "litestream", databaseId: db }, "tenant")],
    ["checkpoint", () => adapter.checkpointReplicaAware(db, "passive")],
  ];
  for (const [operation, invoke] of operations) {
    await assert.rejects(invoke, (error: unknown) => {
      assert.ok(error instanceof TenantDbError);
      assert.equal(error.code, "REPLICATION_UNAVAILABLE");
      assert.equal(error.details?.operation, operation);
      assert.match(error.message, /uncertified out-of-band DR only/);
      return true;
    });
  }
  assert.throws(
    () => adapter.assertFinalBackupBoundary(db, { reached: false }),
    (error: unknown) => error instanceof TenantDbError && error.code === "REPLICATION_UNAVAILABLE" && /uncertified out-of-band DR only/.test(error.message),
  );
  assert.deepEqual((await adapter.ownedObjects("litestream-test")).objects, []);
});

test("certified litestream adapter enforces post-commit enrollment, generation uniqueness, and pause/detach barrier proof", async () => {
  const { positions, supervisor } = litestreamFixture();
  const certifiedConformanceEvidence: JsonObject = { certified: true, vectorSet: "phase5-litestream-replication", reportRef: "conformance/phase5-litestream.json" };
  const adapter = new LitestreamReplicationAdapter(supervisor, { certifiedConformanceEvidence });
  const db = "db-litestream" as DatabaseId;
  await assert.rejects(() => adapter.enrollReplica(db, "/tmp/db" as SafePath, {}), /post-commit ownership evidence/);
  await adapter.enrollReplica(db, "/tmp/db" as SafePath, { ownershipCommitEvidence: { committed: true, ownerEpoch: "2", generation: "g1" } });
  await assert.rejects(() => adapter.enrollReplica("db-other" as DatabaseId, "/tmp/other" as SafePath, { ownershipCommitEvidence: { committed: true, ownerEpoch: "3", generation: "g1" } }), /two owners/);
  const fence = litestreamFence(db);
  await assert.rejects(() => adapter.waitForReplicaBarrier(db, fence), /neither paused nor detached/);
  await adapter.pauseReplica(db, "movement freeze");
  const barrier = await adapter.waitForReplicaBarrier(db, fence);
  assert.equal(barrier.reached, false);
  assert.equal(barrier.evidence?.barrierMode, "pause-or-detach-proof");
  positions.set(db, { generation: "g1", index: "8", fenceSequence: "7", updatedAt: ts() });
  assert.equal((await adapter.waitForReplicaBarrier(db, fence)).reached, true);

  const enrollmentCertifiedAdapter = new LitestreamReplicationAdapter(supervisor);
  const enrollmentDb = "db-litestream-enrollment-evidence" as DatabaseId;
  await enrollmentCertifiedAdapter.enrollReplica(enrollmentDb, "/tmp/enrollment-db" as SafePath, {
    certifiedConformanceEvidence: { passed: true, vectorSet: "phase5-litestream-replication" },
    ownershipCommitEvidence: { committed: true, ownerEpoch: "2", generation: "g2" },
  });
  assert.equal((await enrollmentCertifiedAdapter.getReplicaPosition(enrollmentDb)).databaseId, enrollmentDb);
});

test("kubernetes adapter validates RWOP exclusive storage affinity and produces termination attestation", async () => {
  const pod: JsonObject = {
    metadata: { uid: "pod-uid", labels: { app: "tenantdb" } },
    spec: { nodeName: "node-a", serviceAccountName: "tenantdb", volumes: [{ persistentVolumeClaim: { claimName: "data" } }] },
    status: { phase: "Failed" },
  };
  const client: KubernetesClient = {
    readPod: async () => pod,
    listPods: async () => [pod],
    readPersistentVolumeClaim: async () => ({ metadata: { name: "data" }, spec: { accessModes: ["ReadWriteOncePod"], volumeName: "pv-data" } }),
  };
  const adapter = new KubernetesPlatformAdapter(client);
  const identity = await adapter.podIdentity("tenantdb", "instance-a");
  assert.equal(identity.uid, "pod-uid");
  const affinity = await adapter.validateRwopStorageAffinity("tenantdb", "instance-a", "data");
  assert.equal(affinity.rwop, true);
  const attestation = await adapter.attestPodTermination("tenantdb", "instance-a", "kubernetes-operator");
  assert.equal(attestation.kind, "orchestrator-deleted");
  assert.equal(attestation.reversible, false);
});
