import assert from "node:assert/strict";
import test from "node:test";
import type { JsonObject } from "../../src/core/canonical-json.js";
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

test("litestream adapter enforces post-commit enrollment, generation uniqueness, and pause/detach barrier proof", async () => {
  const positions = new Map<string, LitestreamObservedPosition>();
  const supervisor: LitestreamSupervisor = {
    startReplica: async (databaseId) => ({ process: "litestream", databaseId }),
    stopReplica: async () => ({ stopped: true }),
    position: async (databaseId) => positions.get(databaseId) ?? { generation: "g1", index: "0", updatedAt: ts() },
    checkpoint: async () => ({ checkpointed: true }),
    listObjects: async () => [],
    purgeObjects: async () => ({ purged: true }),
  };
  const adapter = new LitestreamReplicationAdapter(supervisor);
  const db = "db-litestream" as DatabaseId;
  await assert.rejects(() => adapter.enrollReplica(db, "/tmp/db" as SafePath, {}), /post-commit ownership evidence/);
  await adapter.enrollReplica(db, "/tmp/db" as SafePath, { ownershipCommitEvidence: { committed: true, ownerEpoch: "2", generation: "g1" } });
  await assert.rejects(() => adapter.enrollReplica("db-other" as DatabaseId, "/tmp/other" as SafePath, { ownershipCommitEvidence: { committed: true, ownerEpoch: "3", generation: "g1" } }), /two owners/);
  const fence: WriteFence = { fenceId: "018cc251-f400-7000-8000-000000000701", databaseId: db, ownerEpoch: 2n, fenceSequence: 7n, scope: "application-writes-and-tenantdb-content", state: "active", createdAt: ts() };
  await assert.rejects(() => adapter.waitForReplicaBarrier(db, fence), /neither paused nor detached/);
  await adapter.pauseReplica(db, "movement freeze");
  const barrier = await adapter.waitForReplicaBarrier(db, fence);
  assert.equal(barrier.reached, false);
  assert.equal(barrier.evidence?.barrierMode, "pause-or-detach-proof");
  positions.set(db, { generation: "g1", index: "8", fenceSequence: "7", updatedAt: ts() });
  assert.equal((await adapter.waitForReplicaBarrier(db, fence)).reached, true);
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
