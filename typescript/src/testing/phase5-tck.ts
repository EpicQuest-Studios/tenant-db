import { mkdtempSync, rmSync } from "node:fs";
import { readdir, readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { createHash } from "node:crypto";
import { canonicalJson, parseJsonWithDuplicateDetection, type JsonObject, type JsonValue } from "../core/canonical-json.js";
import { TenantDbError } from "../core/errors.js";
import type { DatabaseId, InstanceId, TenantKey, VirtualShardId } from "../core/ids.js";
import type { ArtifactRecord, InstanceRecord, TenantArtifactManifest } from "../core/records.js";
import { epochMillisecondsToTimestamp } from "../core/timestamps.js";
import { EmbeddedOwnershipStore } from "../ownership/embedded-ownership-store.js";
import { EmbeddedInstanceDirectory } from "../ownership/embedded-instance-directory.js";
import { openLocalSqliteControlPlaneRegistry } from "../controlplane/local-sqlite-registry.js";
import { OperatorFailoverPolicy, type RpoEvidence } from "../controlplane/failover-policy.js";
import { RestoreFailoverCoordinator, type RestoreFailoverDataPlane } from "../controlplane/restore-failover.js";
import { RegistryRecoveryWorkflow, type RegistryScanObservation } from "../controlplane/registry-recovery.js";
import { InMemoryObjectStoreBackend, ObjectStorageArtifactTransport } from "../transfer/object-artifact-transport.js";
import { machineReadableReportJson, type ConformanceVector, type MachineReadableTckReport, type TckResult, type VectorOutcome } from "./tck-runner.js";

function ok(value: JsonValue): TckResult { return { status: "ok", value }; }
function err(error: unknown): TckResult { return { status: "error", error: error instanceof TenantDbError ? { code: error.code } : { kind: "unexpected-error" } }; }
function eq(a: TckResult, b: TckResult): boolean { return canonicalJson(a as unknown as JsonValue) === canonicalJson(b as unknown as JsonValue); }
const ts = () => epochMillisecondsToTimestamp(1_700_000_000_000);
const tenantKey = "018cc251-f400-7000-8000-000000000001" as TenantKey;
const databaseId = "db-phase5" as DatabaseId;
const source = "instance-a" as InstanceId;
const target = "instance-b" as InstanceId;
const shardId = 0 as VirtualShardId;
const artifactId = "018cc251-f400-7000-8000-000000000601";
const movementId = "018cc251-f400-7000-8000-000000000602";
const schemaFreezeId = "018cc251-f400-7000-8000-000000000603";
const digest = "a".repeat(64);

const validAttestation = { kind: "operator-approved" as const, authorityRef: "operator:test", proofRef: "proof:source-decommissioned", createdAt: ts(), reversible: false };
const suspectAttestation = { ...validAttestation, kind: "heartbeat-timeout-suspect" as const };
const rpo: RpoEvidence = {
  artifactId, artifactCreatedAt: ts(), artifactCoverage: "consistent-snapshot",
  acceptedRpo: { maximumLossNanoseconds: "60000000000", measuredAt: ts() },
  acknowledgedBy: "operator:test", acknowledgedAt: ts(), acknowledgedRpoLoss: true,
};

class FakeRestoreDataPlane implements RestoreFailoverDataPlane {
  async validateArtifact(_movement: never, artifact: ArtifactRecord) { return { artifactId: artifact.artifactId, manifestSha256: artifact.manifestSha256, byteLength: 128n, coverage: String(artifact.locator.metadata?.coverage ?? "consistent-snapshot") }; }
  async stageRestore() { return { staged: true }; }
  async verifyRestoredTarget() { return { verified: true, schemaCompatible: true }; }
  async publishRestoredTarget() { return { published: true }; }
  async cleanupFailedRestore() {}
}

function artifactRecord(): ArtifactRecord {
  return {
    artifactId, tenantKey, databaseId, purpose: "backup", state: "available",
    locator: { kind: "object-storage", uri: "s3://phase5/artifact", objectVersion: "v1", metadata: { coverage: "consistent-snapshot", artifactKey: "artifact", manifestKey: "manifest" } },
    manifestSha256: digest, retentionClass: "test", createdAt: ts(), validatedAt: ts(), recordVersion: 1n,
  };
}

function manifest(id: string, payload: Uint8Array): TenantArtifactManifest {
  const hash = createHash("sha256").update(payload).digest("hex");
  return {
    formatVersion: 1, envelope: "tdba1", artifactId: id, purpose: "backup", artifactKind: "sqlite-database-image", engine: "sqlite", isolation: "sqlite-database",
    tenantKey, databaseId, coverage: "consistent-snapshot", payloadMediaType: "application/octet-stream", compression: "none",
    payloadByteLength: BigInt(payload.length), payloadSha256: hash, createdAt: ts(), storedByteLength: BigInt(payload.length), storedSha256: hash,
  };
}

export interface Phase5Context {
  root: string;
  registry: ReturnType<typeof openLocalSqliteControlPlaneRegistry>;
  store: EmbeddedOwnershipStore;
  restore: RestoreFailoverCoordinator;
  scanObservations: RegistryScanObservation[];
  markedRecovering: string[];
  recovery: RegistryRecoveryWorkflow;
}

async function context(root: string): Promise<Phase5Context> {
  const registry = openLocalSqliteControlPlaneRegistry({ path: path.join(root, "registry.sqlite") });
  const store = new EmbeddedOwnershipStore({ persistence: registry.persistence });
  const instances = new EmbeddedInstanceDirectory({ persistence: registry.persistence });
  for (const id of [source, target]) {
    await instances.registerInstance({ instanceId: id, incarnationId: `inc-${id}`, state: "active", storageAffinity: `file:///${id}`, startedAt: ts(), recordVersion: 1n } as InstanceRecord);
  }
  await store.createPlacement({ databaseId, tenantKey, shardId, ownerInstanceId: source, ownerEpoch: 1n, state: "active", dataReadiness: "local-ready", storageUri: "file:///source/db.sqlite", recordVersion: 1n, updatedAt: ts() } as never, "placement");
  await registry.tenantDirectory.putArtifactRecord(artifactRecord());
  let sequence = 0;
  const restore = new RestoreFailoverCoordinator({
    ownershipStore: store, tenantDirectory: registry.tenantDirectory, instanceDirectory: instances,
    dataPlane: new FakeRestoreDataPlane(), policy: new OperatorFailoverPolicy({ now: () => Date.parse(ts()) }),
    now: ts, id: () => sequence++ === 0 ? movementId : schemaFreezeId,
  });
  const scanObservations: RegistryScanObservation[] = [];
  const markedRecovering: string[] = [];
  const recovery = new RegistryRecoveryWorkflow({
    ownershipStore: store,
    scanner: { scan: async () => scanObservations },
    markInstanceRecovering: async (instanceId) => { markedRecovering.push(instanceId); },
    now: ts,
  });
  return { root, registry, store, restore, scanObservations, markedRecovering, recovery };
}

function scan(ownerEpoch: bigint, generation: bigint, suffix: string, digestSuffix = "x"): RegistryScanObservation {
  return {
    databaseId, tenantKey, instanceId: source, storageUri: "file:///source/db.sqlite", ownerEpoch, placementGeneration: generation,
    shardId, artifactIds: [artifactId], catalogDigest: digestSuffix, evidenceRef: `evidence-${suffix}`, scannedAt: ts(),
  };
}

async function execute(operation: JsonObject, c: Phase5Context): Promise<TckResult> {
  try {
    switch (operation.op) {
      case "partition-no-attestation-no-activation": {
        try {
          await c.restore.startRestoreFailover({ movementId, databaseId, tenantKey, targetInstanceId: target, artifactId, mode: "manual-operator-approval", reason: "partition test" }, "restore-partition");
          return ok({ unexpected: true });
        } catch (error) {
          const movement = await c.store.getMovement(movementId);
          const placement = await c.store.getPlacement(databaseId);
          return ok({ code: error instanceof TenantDbError ? error.code : "unexpected", movementState: movement.state, owner: placement.ownerInstanceId, activated: placement.ownerInstanceId === target, epoch: Number(placement.ownerEpoch) });
        }
      }
      case "heartbeat-suspect-no-activation": {
        try {
          await c.restore.startRestoreFailover({ movementId, databaseId, tenantKey, targetInstanceId: target, artifactId, mode: "manual-operator-approval", attestationEvidence: suspectAttestation, rpoEvidence: rpo, operatorApprovalRef: "approval-1", reason: "partition test" }, "restore-suspect");
          return ok({ unexpected: true });
        } catch (error) {
          const movement = await c.store.getMovement(movementId);
          const placement = await c.store.getPlacement(databaseId);
          return ok({ code: error instanceof TenantDbError ? error.code : "unexpected", movementState: movement.state, owner: placement.ownerInstanceId, activated: placement.ownerInstanceId === target, epoch: Number(placement.ownerEpoch) });
        }
      }
      case "restore-failover": {
        const started = await c.restore.startRestoreFailover({ movementId, databaseId, tenantKey, targetInstanceId: target, artifactId, mode: "manual-operator-approval", attestationEvidence: validAttestation, rpoEvidence: rpo, operatorApprovalRef: "approval-1", reason: "operator failover" }, "restore-valid");
        const done = await c.restore.runRestoreFailover(started.movementId);
        const placement = await c.store.getPlacement(databaseId);
        return ok({ state: done.state, owner: placement.ownerInstanceId, epoch: Number(placement.ownerEpoch), readiness: placement.dataReadiness, rpoAccepted: done.evidence?.rpoEvidence !== undefined, activation: done.evidence?.targetActivationComplete === true });
      }
      case "restore-failover-commit-retry": {
        const started = await c.restore.startRestoreFailover({ movementId, databaseId, tenantKey, targetInstanceId: target, artifactId, mode: "manual-operator-approval", attestationEvidence: validAttestation, rpoEvidence: rpo, operatorApprovalRef: "approval-1", reason: "operator failover" }, "restore-valid");
        const beforeCommit = await c.store.getMovement(started.movementId);
        const done = await c.restore.runRestoreFailover(started.movementId);
        const retry = await c.store.commitMovement({ movementId: done.movementId, expectedMovementRecordVersion: beforeCommit.recordVersion, expectedPlacementRecordVersion: 1n, targetState: "active", targetDataReadiness: "restore-verified", finalArtifactId: artifactId, finalManifestSha256: digest, schemaFreezeId: done.schemaFreezeId! });
        let conflictingRetryRejected = false;
        try {
          await c.store.commitMovement({ movementId: done.movementId, expectedMovementRecordVersion: beforeCommit.recordVersion, expectedPlacementRecordVersion: 1n, targetState: "active", targetDataReadiness: "restore-verified", finalArtifactId: "018cc251-f400-7000-8000-000000000699", finalManifestSha256: digest, schemaFreezeId: done.schemaFreezeId! });
        } catch (error) {
          conflictingRetryRejected = error instanceof TenantDbError && error.code === "REGISTRY_CONFLICT";
        }
        return ok({ state: retry.movement.state, terminal: retry.terminal, owner: retry.placement.ownerInstanceId, epoch: Number(retry.placement.ownerEpoch), idempotent: true, conflictingRetryRejected });
      }
      case "object-artifact-lifecycle": {
        const backend = new InMemoryObjectStoreBackend({ now: () => 1000 });
        const transport = new ObjectStorageArtifactTransport({ backend, bucket: "phase5", multipartPartSizeBytes: 5 * 1024 * 1024 });
        const objectArtifactId = "018cc251-f400-7000-8000-000000000611";
        const payload = new Uint8Array(5 * 1024 * 1024 + 17); payload.fill(7);
        const locator = await transport.putArtifact(manifest(objectArtifactId, payload), (async function* () { yield payload.subarray(0, 5 * 1024 * 1024); yield payload.subarray(5 * 1024 * 1024); })());
        const verification = await transport.verifyArtifact(locator, manifest(objectArtifactId, payload));
        await backend.putObject({ key: String(locator.metadata?.artifactKey), body: new Uint8Array([1]) });
        const versionsBefore = (await backend.listObjectVersions(String(locator.metadata?.artifactKey))).filter((v) => v.key === locator.metadata?.artifactKey).length;
        const upload = await backend.createMultipartUpload("tenant-db/artifacts/orphan/envelope.tdba");
        await backend.uploadPart("tenant-db/artifacts/orphan/envelope.tdba", upload.uploadId, 1, new Uint8Array([1]));
        const cleanup = await transport.purgeIncompleteMultipartUploads(1001, 0);
        const receipt = await transport.deleteArtifact(locator, { reason: "erasure-test", includeVersions: true, evidence: { erasureId: "erase-1" } });
        const versionsAfter = (await backend.listObjectVersions(String(locator.metadata?.artifactKey))).filter((v) => v.key === locator.metadata?.artifactKey).length;
        return ok({ verified: verification.valid, versionsBefore, versionsAfter, deleteState: receipt.state, multipartCleaned: cleanup.abortedUploadIds.length });
      }
      case "object-artifact-legal-hold-blocked": {
        const backend = new InMemoryObjectStoreBackend({ now: () => 1000 });
        const transport = new ObjectStorageArtifactTransport({ backend, bucket: "phase5", multipartPartSizeBytes: 5 * 1024 * 1024 });
        const objectArtifactId = "018cc251-f400-7000-8000-000000000612";
        const payload = new Uint8Array(5 * 1024 * 1024); payload.fill(3);
        const locator = await transport.putArtifact(manifest(objectArtifactId, payload), (async function* () { yield payload; })());
        const receipt = await transport.deleteArtifact(locator, { reason: "erase", legalHoldId: "hold-1", includeVersions: true });
        return ok({ state: receipt.state, versionsRemain: (await backend.listObjectVersions(String(locator.metadata?.artifactKey))).filter((v) => v.key === locator.metadata?.artifactKey).length });
      }
      case "registry-rebuild-advances-epoch": {
        c.scanObservations.push(scan(3n, 4n, "one"));
        const report = await c.recovery.rebuildRegistry();
        const placement = await c.store.getPlacement(databaseId);
        const resumed = await c.recovery.completeRecovery(databaseId, { passed: true, vectorSet: "phase5" });
        return ok({ rebuilt: report.rebuiltCount, quarantined: report.quarantinedCount, epoch: Number(placement.ownerEpoch), generation: Number(placement.placementGeneration ?? 0n), state: placement.state, readiness: placement.dataReadiness, marked: c.markedRecovering.length, resumedState: resumed.state });
      }
      case "registry-rebuild-ambiguity-quarantine": {
        c.scanObservations.push(scan(5n, 6n, "left", "left-digest"), { ...scan(5n, 6n, "right", "right-digest"), instanceId: target });
        const report = await c.recovery.rebuildRegistry();
        const placement = await c.store.getPlacement(databaseId);
        const resolved = await c.recovery.resolveAmbiguity(databaseId, "evidence-right", "operator:test");
        return ok({ quarantined: report.quarantinedCount, epoch: Number(placement.ownerEpoch), generation: Number(placement.placementGeneration ?? 0n), state: placement.state, resolvedEpoch: Number(resolved.ownerEpoch), resolvedGeneration: Number(resolved.placementGeneration ?? 0n), resolvedState: resolved.state, gate: report.conformanceGate });
      }
      default: throw new TypeError(`unknown phase5 operation ${String(operation.op)}`);
    }
  } catch (error) { if (process.env.TENANT_DB_PHASE5_DEBUG === "1") console.error("phase5 operation failure", operation.op, error); return err(error); }
}

export async function runPhase5Vector(vector: ConformanceVector): Promise<VectorOutcome> {
  const root = mkdtempSync(path.join(tmpdir(), "tenant-db-phase5-tck-"));
  const c = await context(root);
  const operations = [];
  try {
    for (let i = 0; i < vector.operations.length; i++) {
      const actual = await execute(vector.operations[i]!, c);
      const expected = (vector.expected.results as TckResult[])[i]!;
      operations.push({ index: i, operation: String(vector.operations[i]!.op), status: eq(actual, expected) ? "pass" as const : "fail" as const, actual, expected });
    }
  } finally { c.registry.close(); rmSync(root, { recursive: true, force: true }); }
  return { vectorId: vector.id, status: operations.every((o) => o.status === "pass") ? "pass" : "fail", operations };
}

export async function runPhase5VectorDirectory(directory: string): Promise<MachineReadableTckReport> {
  const outcomes: VectorOutcome[] = [];
  for (const name of (await readdir(directory)).filter((n) => n.endsWith(".json")).sort()) {
    const parsed = parseJsonWithDuplicateDetection(await readFile(path.join(directory, name), "utf8"));
    for (const document of Array.isArray(parsed) ? parsed : [parsed]) outcomes.push(await runPhase5Vector(document as unknown as ConformanceVector));
  }
  outcomes.sort((a, b) => a.vectorId.localeCompare(b.vectorId));
  const passed = outcomes.filter((o) => o.status === "pass").length;
  return { reportVersion: 1, phase: "phase5", status: passed === outcomes.length ? "pass" : "fail", vectorCount: outcomes.length, passed, failed: outcomes.length - passed, skipped: 0, outcomes };
}

export function phase5MachineReadableReportJson(report: MachineReadableTckReport): string { return machineReadableReportJson(report); }
