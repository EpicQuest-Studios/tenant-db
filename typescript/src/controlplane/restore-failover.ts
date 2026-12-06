import type { JsonObject } from "../core/canonical-json.js";
import { TenantDbError } from "../core/errors.js";
import { createUuidV7, type DatabaseId, type InstanceId, type TenantKey } from "../core/ids.js";
import { attestationEvidenceCodec, type ArtifactRecord, type MovementRecord, type MovementState } from "../core/records.js";
import type { InstanceDirectory, OwnershipStore, TenantDirectory } from "../core/ports.js";
import { epochMillisecondsToTimestamp, type UtcTimestamp } from "../core/timestamps.js";
import { assertMovementTransition, isNonterminalMovementState } from "../transfer/movement-state.js";
import { OperatorFailoverPolicy, type FailoverMode, type RpoEvidence } from "./failover-policy.js";
import type { AttestationEvidence } from "../core/records.js";

const opname = "controlplane.restoreFailover";
function nowIso(): UtcTimestamp { return epochMillisecondsToTimestamp(Date.now()); }
function blocked(message: string, retryable = false): TenantDbError { return new TenantDbError("MOVEMENT_BLOCKED", { op: opname, backend: "registry", retryable, message }); }
function transfer(message: string): TenantDbError { return new TenantDbError("TRANSFER_FAILED", { op: opname, backend: "transport", retryable: false, message }); }
function evidenceOf(movement: MovementRecord): JsonObject { return movement.evidence ?? {}; }

export interface RestoreFailoverArtifactEvidence {
  readonly artifactId: string;
  readonly manifestSha256: string;
  readonly byteLength?: bigint;
  readonly coverage: string;
}

export interface RestoreFailoverDataPlane {
  validateArtifact(movement: MovementRecord, artifact: ArtifactRecord): Promise<RestoreFailoverArtifactEvidence>;
  stageRestore(movement: MovementRecord, artifact: RestoreFailoverArtifactEvidence, artifactRecord: ArtifactRecord): Promise<JsonObject>;
  verifyRestoredTarget(movement: MovementRecord, artifact: RestoreFailoverArtifactEvidence, staging: JsonObject): Promise<JsonObject>;
  publishRestoredTarget(movement: MovementRecord, artifact: RestoreFailoverArtifactEvidence): Promise<JsonObject>;
  cleanupFailedRestore(movement: MovementRecord): Promise<void>;
}

export interface StartRestoreFailoverRequest {
  readonly movementId?: string;
  readonly databaseId: DatabaseId;
  readonly tenantKey: TenantKey;
  readonly targetInstanceId: InstanceId;
  readonly artifactId: string;
  readonly mode: FailoverMode;
  readonly attestationEvidence?: AttestationEvidence;
  readonly rpoEvidence?: RpoEvidence;
  readonly operatorApprovalRef?: string;
  readonly reason: string;
}

export interface RestoreFailoverCoordinatorOptions {
  readonly ownershipStore: OwnershipStore;
  readonly tenantDirectory: TenantDirectory;
  readonly instanceDirectory: InstanceDirectory;
  readonly dataPlane: RestoreFailoverDataPlane;
  readonly policy?: OperatorFailoverPolicy;
  readonly validateRestoreSuppression?: (artifact: ArtifactRecord) => Promise<void>;
  readonly now?: () => UtcTimestamp;
  readonly id?: () => string;
}

/** Durable restore-failover coordinator. It never activates a target when source death or accepted-RPO evidence is unproven. */
export class RestoreFailoverCoordinator {
  private readonly policy: OperatorFailoverPolicy;
  private readonly now: () => UtcTimestamp;
  private readonly id: () => string;

  constructor(private readonly options: RestoreFailoverCoordinatorOptions) {
    this.policy = options.policy ?? new OperatorFailoverPolicy();
    this.now = options.now ?? nowIso;
    this.id = options.id ?? createUuidV7;
  }

  private async artifact(artifactId: string): Promise<ArtifactRecord> {
    return await this.options.tenantDirectory.getArtifactRecord(artifactId);
  }

  private validateCatalogArtifact(movement: MovementRecord, artifact: ArtifactRecord): void {
    if (artifact.state !== "available") throw transfer("restore failover artifact is not validated and available");
    if (!["backup", "archive", "movement-final"].includes(artifact.purpose)) throw transfer("restore failover artifact purpose is not restorable backup/archive/final lineage");
    if (artifact.databaseId !== movement.databaseId) throw blocked("restore failover artifact database lineage does not match placement");
    if (artifact.tenantKey !== undefined && artifact.tenantKey !== movement.evidence?.tenantKey) throw blocked("restore failover artifact tenant lineage does not match placement");
    const coverage = artifact.locator.metadata?.coverage;
    if (!["consistent-snapshot", "archive-point", "complete-post-freeze"].includes(String(coverage ?? ""))) throw transfer("restore failover artifact coverage is not a validated restorable consistency point");
  }

  private async validateRestoreSuppression(artifact: ArtifactRecord): Promise<void> {
    if (this.options.validateRestoreSuppression !== undefined) {
      await this.options.validateRestoreSuppression(artifact);
      return;
    }
    if (artifact.tenantKey === undefined) return;
    const tombstones = await this.options.tenantDirectory.listErasureTombstones({ tenantKey: artifact.tenantKey }, { limit: 100 });
    const active = tombstones.items.filter((record) => !["cancelled", "failed"].includes(record.state));
    if (active.length > 0) {
      throw new TenantDbError("RESTORE_AFTER_ERASURE", { op: opname, backend: "registry", retryable: false, message: "restore artifact lineage is suppressed by an active/completed erasure record" });
    }
  }

  private validateEvidence(request: StartRestoreFailoverRequest, artifact: ArtifactRecord): JsonObject {
    if (request.attestationEvidence === undefined || request.rpoEvidence === undefined) {
      throw blocked("unreachable source is not proven dead and accepted-RPO evidence is missing; target activation is forbidden");
    }
    attestationEvidenceCodec.deserialize(attestationEvidenceCodec.serialize(request.attestationEvidence));
    if (request.rpoEvidence.artifactId !== artifact.artifactId) throw blocked("RPO evidence does not reference the restore artifact");
    const catalogCoverage = String(artifact.locator.metadata?.coverage ?? "");
    if (request.rpoEvidence.artifactCoverage !== catalogCoverage) throw blocked("RPO evidence coverage does not match the cataloged restore artifact");
    if (request.rpoEvidence.artifactCreatedAt !== artifact.createdAt) throw blocked("RPO evidence artifact creation time does not match catalog lineage");
    return {
      attestationEvidence: request.attestationEvidence as unknown as JsonObject,
      rpoEvidence: { ...(request.rpoEvidence as unknown as JsonObject), accepted: true },
      ...(request.operatorApprovalRef === undefined ? {} : { operatorApprovalRef: request.operatorApprovalRef }),
    };
  }

  async startRestoreFailover(request: StartRestoreFailoverRequest, idempotencyKey: string): Promise<MovementRecord> {
    const store = this.options.ownershipStore;
    const placement = await store.resolvePlacement(request.databaseId);
    if (placement.tenantKey !== request.tenantKey) throw blocked("tenant/database identity does not match placement");
    if (placement.activeMovementId !== undefined) throw blocked("placement already has an active movement", true);
    if (placement.activationBarrierBatchId !== undefined) throw blocked("activation-barred placement cannot fail over");
    if (!["active", "moving-out"].includes(placement.state)) throw blocked(`placement state ${placement.state} cannot start restore failover`);
    const created = this.now();
    const movement = await store.createMovement({
      movementId: request.movementId ?? this.id(),
      idempotencyKey,
      databaseId: request.databaseId,
      shardId: placement.shardId,
      kind: "restore-failover",
      sourceInstanceId: placement.ownerInstanceId,
      targetInstanceId: request.targetInstanceId,
      sourceOwnerEpoch: placement.ownerEpoch,
      sourceParticipation: "attested-source-death",
      state: "planned",
      evidence: {
        tenantKey: request.tenantKey,
        reason: request.reason,
        sourceStorageUri: placement.storageUri,
        requestedArtifactId: request.artifactId,
        mode: request.mode,
      },
      createdAt: created,
      updatedAt: created,
      recordVersion: 1n,
    } as MovementRecord, idempotencyKey);
    try {
      const artifact = await this.artifact(request.artifactId);
      this.validateCatalogArtifact({ ...movement, evidence: { ...evidenceOf(movement), tenantKey: request.tenantKey } } as MovementRecord, artifact);
      await this.validateRestoreSuppression(artifact);
      const target = await this.options.instanceDirectory.getInstance(request.targetInstanceId);
      const extraEvidence = this.validateEvidence(request, artifact);
      this.policy.assertRestoreFailoverPermitted({
        mode: request.mode,
        attestation: request.attestationEvidence!,
        targetInstance: target,
        rpoEvidence: request.rpoEvidence!,
        ...(request.operatorApprovalRef === undefined ? {} : { operatorApprovalRef: request.operatorApprovalRef }),
      }, opname);
      // Source-death evidence is control-plane durability, not merely a
      // movement-local claim. Persist it before admission evidence can advance;
      // the ownership commit later revalidates the instance record in the same
      // registry transaction that switches placement authority.
      await this.options.instanceDirectory.attestDecommissioned(placement.ownerInstanceId, request.attestationEvidence!);
      if (movement.evidence?.restoreAdmissionValidated === true) return movement;
      const admissionEvidence = { ...evidenceOf(movement), ...extraEvidence, finalArtifactSha256: artifact.manifestSha256, restoreAdmissionValidated: true };
      try {
        return await store.compareAndSwapMovement(movement.movementId, movement.recordVersion, {
          kind: "evidence-update", actorRef: "restore-failover-coordinator", reason: request.reason, expectedState: "planned", targetState: "planned",
          evidence: admissionEvidence,
        });
      } catch (error) {
        if (error instanceof TenantDbError && error.code === "REGISTRY_CONFLICT") {
          const latest = await store.getMovement(movement.movementId);
          if (latest.evidence?.restoreAdmissionValidated === true) return latest;
        }
        throw error;
      }
    } catch (error) {
      const latest = await store.getMovement(movement.movementId);
      if (latest.state === "planned") {
        await store.compareAndSwapMovement(latest.movementId, latest.recordVersion, {
          kind: "state-transition", actorRef: "restore-failover-coordinator", reason: request.reason, expectedState: "planned", targetState: "blocked",
          evidence: { ...evidenceOf(latest), blockedReason: error instanceof Error ? error.message : String(error), noTargetActivation: true },
        });
      }
      if (error instanceof TenantDbError) throw error;
      throw error;
    }
  }

  async runRestoreFailover(movementId: string): Promise<MovementRecord> {
    for (let guard = 0; guard < 32; guard += 1) {
      const movement = await this.options.ownershipStore.getMovement(movementId);
      if (!isNonterminalMovementState(movement.state)) {
        if (movement.state === "completed" && movement.evidence?.targetActivationComplete !== true) {
          return await this.activateCommittedTarget(movement);
        }
        return movement;
      }
      await this.advanceRestoreFailover(movementId);
    }
    throw blocked("restore failover did not converge within the deterministic transition bound", true);
  }

  async advanceRestoreFailover(movementId: string): Promise<MovementRecord> {
    const movement = await this.options.ownershipStore.getMovement(movementId);
    switch (movement.state) {
      case "planned": return this.initiate(movement);
      case "initiated": return this.freezeSchema(movement);
      case "prefetching": return this.skipPrefetch(movement);
      case "quiescing": return this.attestedBarrier(movement);
      case "final-copying": return this.stageRestore(movement);
      case "verifying": return this.verifyRestore(movement);
      case "switching": return this.commit(movement);
      default: return movement;
    }
  }

  private async cas(movement: MovementRecord, targetState: MovementState, patch?: JsonObject, evidence?: JsonObject): Promise<MovementRecord> {
    assertMovementTransition(movement, targetState, opname);
    return await this.options.ownershipStore.compareAndSwapMovement(movement.movementId, movement.recordVersion, {
      kind: targetState === "completed" ? "terminal" : "state-transition",
      actorRef: "restore-failover-coordinator", reason: movement.movementId,
      expectedState: movement.state, targetState,
      ...(patch === undefined ? {} : { patch }),
      ...(evidence === undefined ? {} : { evidence: { ...evidenceOf(movement), ...evidence } }),
    });
  }

  private async initiate(movement: MovementRecord): Promise<MovementRecord> {
    if ((movement.evidence?.attestationEvidence as JsonObject | undefined) === undefined || (movement.evidence?.rpoEvidence as JsonObject | undefined) === undefined || movement.evidence?.restoreAdmissionValidated !== true) {
      throw blocked("restore failover cannot leave planned state without validated durable attestation and accepted-RPO evidence");
    }
    const placement = await this.options.ownershipStore.resolvePlacement(movement.databaseId);
    await this.options.ownershipStore.compareAndSwapPlacement(movement.databaseId, placement.recordVersion, {
      kind: "state-transition", actorRef: "restore-failover-coordinator", reason: movement.movementId,
      expectedState: placement.state, targetState: "restoring",
      patch: { activeMovementId: movement.movementId, targetInstanceId: movement.targetInstanceId } as JsonObject,
    });
    return this.cas(movement, "initiated");
  }

  private async freezeSchema(movement: MovementRecord): Promise<MovementRecord> {
    const schemaFreezeId = movement.schemaFreezeId ?? movement.movementId;
    const placement = await this.options.ownershipStore.resolvePlacement(movement.databaseId);
    if (placement.schemaFreezeId !== schemaFreezeId) {
      await this.options.ownershipStore.compareAndSwapPlacement(movement.databaseId, placement.recordVersion, {
        kind: "state-transition", actorRef: "restore-failover-coordinator", reason: movement.movementId,
        expectedState: "restoring", targetState: "restoring", patch: { schemaFreezeId } as JsonObject,
      });
    }
    return this.cas(movement, "prefetching", { schemaFreezeId } as JsonObject, { restoreSchemaBarrierEstablished: true });
  }

  private async skipPrefetch(movement: MovementRecord): Promise<MovementRecord> {
    return this.cas(movement, "quiescing", undefined, { prefetchSkipped: true, prefetchNonAuthoritativeOnly: true });
  }

  private async attestedBarrier(movement: MovementRecord): Promise<MovementRecord> {
    if ((movement.evidence?.attestationEvidence as JsonObject | undefined) === undefined) throw blocked("restore failover lacks durable source-death attestation");
    return this.cas(movement, "final-copying", undefined, { sourceParticipation: "attested-source-death", sourceWriteFenceNotAvailable: true, replicationBarrierNotAssumed: true });
  }

  private artifactEvidence(movement: MovementRecord, artifact: ArtifactRecord, validated: RestoreFailoverArtifactEvidence): JsonObject {
    return {
      finalArtifactId: artifact.artifactId,
      finalArtifactSha256: artifact.manifestSha256,
      restoreArtifactCoverage: validated.coverage,
      artifactValidationComplete: true,
    };
  }

  private async stageRestore(movement: MovementRecord): Promise<MovementRecord> {
    const artifactId = typeof movement.evidence?.requestedArtifactId === "string" ? movement.evidence.requestedArtifactId : movement.finalArtifactId;
    if (artifactId === undefined) throw transfer("restore failover artifact identifier is missing");
    const artifact = await this.artifact(artifactId);
    this.validateCatalogArtifact(movement, artifact);
    const validated = await this.options.dataPlane.validateArtifact(movement, artifact);
    if (validated.artifactId !== artifact.artifactId || validated.manifestSha256 !== artifact.manifestSha256) throw transfer("restore artifact evidence does not match catalog identity/digest");
    const staging = await this.options.dataPlane.stageRestore(movement, validated, artifact);
    return this.cas(movement, "verifying", {
      finalArtifactId: artifact.artifactId,
      ...(validated.byteLength === undefined ? {} : { bytesCopied: validated.byteLength.toString() }),
    } as JsonObject, { ...this.artifactEvidence(movement, artifact, validated), targetStaging: staging });
  }

  private async verifyRestore(movement: MovementRecord): Promise<MovementRecord> {
    if (movement.finalArtifactId === undefined) throw transfer("restore failover final artifact is missing");
    const artifact = await this.artifact(movement.finalArtifactId);
    const validated = {
      artifactId: artifact.artifactId,
      manifestSha256: artifact.manifestSha256,
      coverage: String(artifact.locator.metadata?.coverage ?? ""),
    };
    const verification = await this.options.dataPlane.verifyRestoredTarget(movement, validated, (movement.evidence?.targetStaging as JsonObject | undefined) ?? {});
    if (verification.verified !== true) throw transfer("restored target verification is not affirmative");
    return this.cas(movement, "switching", undefined, { targetVerificationComplete: true, targetVerification: verification });
  }

  private async commit(movement: MovementRecord): Promise<MovementRecord> {
    const placement = await this.options.ownershipStore.resolvePlacement(movement.databaseId);
    const result = await this.options.ownershipStore.commitMovement({
      movementId: movement.movementId,
      expectedMovementRecordVersion: movement.recordVersion,
      expectedPlacementRecordVersion: placement.recordVersion,
      targetState: "active",
      targetDataReadiness: "restore-verified",
      ...(movement.finalArtifactId === undefined ? {} : { finalArtifactId: movement.finalArtifactId }),
      ...(typeof movement.evidence?.finalArtifactSha256 === "string" ? { finalManifestSha256: movement.evidence.finalArtifactSha256 } : {}),
      ...(movement.schemaFreezeId === undefined ? {} : { schemaFreezeId: movement.schemaFreezeId }),
    });
    return await this.activateCommittedTarget(result.movement);
  }

  private async activateCommittedTarget(movement: MovementRecord): Promise<MovementRecord> {
    if (movement.finalArtifactId === undefined) throw transfer("committed restore failover lacks final artifact lineage");
    const before = await this.options.ownershipStore.getMovement(movement.movementId);
    if (before.evidence?.targetActivationComplete === true) return before;
    const artifact = await this.artifact(movement.finalArtifactId);
    const publication = await this.options.dataPlane.publishRestoredTarget(movement, {
      artifactId: artifact.artifactId,
      manifestSha256: artifact.manifestSha256,
      coverage: String(artifact.locator.metadata?.coverage ?? ""),
    });
    const latest = await this.options.ownershipStore.getMovement(movement.movementId);
    if (latest.evidence?.targetActivationComplete === true) return latest;
    try {
      return await this.options.ownershipStore.compareAndSwapMovement(latest.movementId, latest.recordVersion, {
        kind: "evidence-update", actorRef: "restore-failover-coordinator", reason: movement.movementId,
        expectedState: "completed", targetState: "completed",
        evidence: { ...evidenceOf(latest), targetActivationComplete: true, targetPublication: publication },
      });
    } catch (error) {
      if (error instanceof TenantDbError && error.code === "REGISTRY_CONFLICT") {
        const after = await this.options.ownershipStore.getMovement(movement.movementId);
        if (after.evidence?.targetActivationComplete === true) return after;
      }
      throw error;
    }
  }
}
