import type { JsonObject } from "../core/canonical-json.js";
import { TenantDbError } from "../core/errors.js";
import { createUuidV7, type DatabaseId, type InstanceId, type TenantKey } from "../core/ids.js";
import type { ArtifactCoverage, ArtifactPurpose, MovementKind, MovementRecord, MovementState, PlacementRecord } from "../core/records.js";
import { epochMillisecondsToTimestamp, type UtcTimestamp } from "../core/timestamps.js";
import type { DatabaseLifecyclePort, InstanceDirectory, OwnershipStore } from "../core/ports.js";
import { verifiedRealpathDeviceInodeMatch } from "../ownership/embedded-instance-directory.js";
import { assertFinalArtifactActivationEvidence, assertMovementTransition, assertPrefetchArtifactNonAuthoritative, hasNoCommitProof, isNonterminalMovementState } from "../transfer/movement-state.js";

export interface MovementArtifactEvidence {
  readonly artifactId: string;
  readonly manifestSha256: string;
  readonly payloadSha256?: string;
  readonly byteLength: bigint;
  readonly purpose: ArtifactPurpose;
  readonly coverage: ArtifactCoverage;
  readonly movementId: string;
  readonly writeFenceId?: string;
}

export interface MovementDataPlane {
  createArtifact(movement: MovementRecord, placement: PlacementRecord, coverage: "prefetch-nonauthoritative" | "complete-post-freeze"): Promise<MovementArtifactEvidence>;
  stageTarget(movement: MovementRecord, artifact: MovementArtifactEvidence): Promise<JsonObject>;
  verifyTarget(movement: MovementRecord, artifact: MovementArtifactEvidence, staging: JsonObject): Promise<JsonObject>;
  publishTarget(movement: MovementRecord, artifact: MovementArtifactEvidence): Promise<JsonObject>;
  cleanupTarget(movement: MovementRecord): Promise<void>;
  quarantineSourceAfterCommit(movement: MovementRecord): Promise<void>;
}

export interface StartMovementRequest {
  readonly movementId?: string;
  readonly databaseId: DatabaseId;
  readonly tenantKey: TenantKey;
  readonly targetInstanceId: InstanceId;
  readonly kind: MovementKind;
  readonly reason: string;
  readonly batchId?: string;
  readonly skipPrefetch?: boolean;
  readonly sourceParticipation?: "participating-source" | "attested-source-death";
  readonly attestationEvidence?: JsonObject;
}

export interface SchemaReconciliationBarrier {
  assertNoActiveReconciliation(databaseId: DatabaseId): Promise<void>;
}

export interface MovementControllerOptions {
  readonly ownershipStore: OwnershipStore;
  readonly schemaReconciliationBarrier: SchemaReconciliationBarrier;
  readonly lifecycle: DatabaseLifecyclePort;
  readonly dataPlane: MovementDataPlane;
  readonly instanceDirectory?: InstanceDirectory;
  readonly now?: () => UtcTimestamp;
  readonly id?: () => string;
}

const opname = "controlplane.movement";
function nowIso(): UtcTimestamp { return epochMillisecondsToTimestamp(Date.now()); }
function movementError(message: string, retryable = false): TenantDbError { return new TenantDbError("MOVEMENT_BLOCKED", { op: opname, backend: "registry", retryable, message }); }
function asEvidence(value: JsonObject | undefined): JsonObject { return value ?? {}; }

/** Durable, crash-recoverable movement state machine. Registry CAS transitions are authoritative. */
export class MovementController {
  private readonly now: () => UtcTimestamp;
  private readonly id: () => string;
  constructor(private readonly options: MovementControllerOptions) {
    this.now = options.now ?? nowIso;
    this.id = options.id ?? createUuidV7;
  }

  private async realpathDeviceInodeCompatible(sourceInstanceId: InstanceId, targetInstanceId: InstanceId): Promise<boolean> {
    const directory = this.options.instanceDirectory;
    if (directory === undefined || !(await directory.isStorageCompatible(sourceInstanceId, targetInstanceId))) return false;
    try {
      const [source, target] = await Promise.all([directory.getInstance(sourceInstanceId), directory.getInstance(targetInstanceId)]);
      return verifiedRealpathDeviceInodeMatch(source, target);
    } catch {
      return false;
    }
  }

  async startMovement(request: StartMovementRequest, idempotencyKey: string): Promise<MovementRecord> {
    const store = this.options.ownershipStore;
    const placement = await store.resolvePlacement(request.databaseId);
    if (placement.tenantKey !== request.tenantKey) throw movementError("tenant/database identity does not match placement");
    if (placement.activeMovementId !== undefined) throw movementError("placement already has an active movement", true);
    if (!["active", "moving-out"].includes(placement.state)) throw movementError(`placement state ${placement.state} cannot start movement`);
    if (placement.activationBarrierBatchId !== undefined) throw movementError("activation-barred placement cannot move");
    const participation = request.sourceParticipation ?? "participating-source";
    if (participation === "attested-source-death" && request.attestationEvidence === undefined) {
      throw movementError("restore failover requires explicit operator/orchestrator source-death attestation");
    }
    let movementKind = request.kind;
    let initialEvidence: JsonObject = request.skipPrefetch === true ? { prefetchSkipped: true } : {};
    if (request.kind === "same-storage-handoff") {
      const compatible = await this.realpathDeviceInodeCompatible(placement.ownerInstanceId, request.targetInstanceId);
      if (!compatible) {
        movementKind = "operator-move";
        initialEvidence = { ...initialEvidence, requestedKind: "same-storage-handoff", handoffDowngradedToCopy: true, storageCompatibilityVerified: false };
      } else {
        initialEvidence = { ...initialEvidence, storageCompatibilityVerified: true, storageCompatibilityEvidence: "realpath-device-inode" };
      }
    }
    initialEvidence = { ...initialEvidence, sourceStorageUri: placement.storageUri };
    const created = this.now();
    return store.createMovement({
      movementId: request.movementId ?? this.id(), idempotencyKey, databaseId: request.databaseId, shardId: placement.shardId,
      kind: movementKind, state: "planned", sourceInstanceId: placement.ownerInstanceId, targetInstanceId: request.targetInstanceId,
      sourceOwnerEpoch: placement.ownerEpoch, sourceParticipation: participation,
      evidence: initialEvidence, ...(request.batchId === undefined ? {} : { batchId: request.batchId }),
      createdAt: created, updatedAt: created, recordVersion: 1n,
    } as MovementRecord, idempotencyKey);
  }

  async runMovement(movementId: string): Promise<MovementRecord> {
    for (let guard = 0; guard < 64; guard += 1) {
      const movement = await this.options.ownershipStore.getMovement(movementId);
      if (!isNonterminalMovementState(movement.state)) return movement;
      await this.advanceMovement(movementId);
    }
    throw movementError("movement did not converge within the deterministic transition bound", true);
  }

  async advanceMovement(movementId: string): Promise<MovementRecord> {
    const movement = await this.options.ownershipStore.getMovement(movementId);
    switch (movement.state) {
      case "planned": return this.casState(movement, "planned", { targetState: "initiated" }, async () => {
        const placement = await this.options.ownershipStore.resolvePlacement(movement.databaseId);
        await this.options.ownershipStore.compareAndSwapPlacement(movement.databaseId, placement.recordVersion, {
          kind: "state-transition", actorRef: "movement-controller", reason: movement?.movementId ?? "movement", expectedState: placement.state, targetState: "moving-out",
          patch: { activeMovementId: movement.movementId, targetInstanceId: movement.targetInstanceId } as JsonObject,
        });
      });
      case "initiated": return this.freezeSchemaAndContinue(movement);
      case "prefetching": return this.prefetch(movement);
      case "quiescing": return this.quiesce(movement);
      case "final-copying": return this.finalCopy(movement);
      case "handoff-closing": return this.handoffClose(movement);
      case "verifying": return this.verify(movement);
      case "switching": return this.commit(movement);
      case "aborting": return this.finishAbort(movement);
      default: return movement;
    }
  }

  private async casState(movement: MovementRecord, expected: MovementState, transition: { targetState: MovementState; patch?: JsonObject; evidence?: JsonObject }, before?: () => Promise<void>): Promise<MovementRecord> {
    assertMovementTransition({ ...movement, state: expected } as MovementRecord, transition.targetState, opname);
    if (before !== undefined) await before();
    return this.options.ownershipStore.compareAndSwapMovement(movement.movementId, movement.recordVersion, {
      kind: "state-transition", actorRef: "movement-controller", reason: movement?.movementId ?? "movement", expectedState: expected, targetState: transition.targetState,
      ...(transition.patch === undefined ? {} : { patch: transition.patch }), ...(transition.evidence === undefined ? {} : { evidence: { ...asEvidence(movement.evidence), ...transition.evidence } }),
    });
  }

  private async freezeSchemaAndContinue(movement: MovementRecord): Promise<MovementRecord> {
    await this.options.schemaReconciliationBarrier?.assertNoActiveReconciliation(movement.databaseId);
    const placement = await this.options.ownershipStore.resolvePlacement(movement.databaseId);
    if (placement.schemaFreezeId !== undefined && movement.schemaFreezeId !== undefined && placement.schemaFreezeId !== movement.schemaFreezeId) {
      throw movementError("placement schema freeze evidence does not match movement retry evidence");
    }
    const schemaFreezeId = movement.schemaFreezeId ?? placement.schemaFreezeId ?? this.id();
    if (placement.schemaFreezeId !== schemaFreezeId) {
      await this.options.ownershipStore.compareAndSwapPlacement(movement.databaseId, placement.recordVersion, {
        kind: "state-transition", actorRef: "movement-controller", reason: movement?.movementId ?? "movement", expectedState: "moving-out", patch: { schemaFreezeId } as JsonObject,
      });
    }
    // A reconciler already running when the freeze landed must complete before the first snapshot.
    await this.options.schemaReconciliationBarrier?.assertNoActiveReconciliation(movement.databaseId);
    const nextState = movement.kind === "same-storage-handoff" || movement.evidence?.prefetchSkipped === true ? "quiescing" : "prefetching";
    return this.casState({ ...movement, state: "initiated", schemaFreezeId } as MovementRecord, "initiated", { targetState: nextState, patch: { schemaFreezeId } as JsonObject, evidence: { schemaFrozen: true } });
  }

  private async prefetch(movement: MovementRecord): Promise<MovementRecord> {
    const placement = await this.options.ownershipStore.resolvePlacement(movement.databaseId);
    const artifact = await this.options.dataPlane.createArtifact(movement, placement, "prefetch-nonauthoritative");
    assertPrefetchArtifactNonAuthoritative(artifact, opname);
    if (artifact.movementId !== movement.movementId) throw new TenantDbError("TRANSFER_FAILED", { op: opname, backend: "transport", retryable: false, message: "prefetch artifact movement binding mismatch" });
    return this.casState(movement, "prefetching", {
      targetState: "quiescing", patch: { prefetchArtifactId: artifact.artifactId, bytesCopied: artifact.byteLength.toString() } as JsonObject,
      evidence: { prefetchArtifactComplete: true, prefetchArtifactSha256: artifact.manifestSha256 },
    });
  }

  private async quiesce(movement: MovementRecord): Promise<MovementRecord> {
    if (movement.sourceParticipation === "attested-source-death") throw movementError("copy movement cannot be quiesced through a dead source; use restore-failover evidence");
    const placement = await this.options.ownershipStore.resolvePlacement(movement.databaseId);
    const fence = await this.options.lifecycle.freezeWrites(movement.databaseId, movement.movementId);
    if (fence.ownerEpoch !== placement.ownerEpoch) throw movementError("write fence ownership epoch evidence mismatch");
    await this.options.ownershipStore.compareAndSwapPlacement(movement.databaseId, placement.recordVersion, {
      kind: "state-transition", actorRef: "movement-controller", reason: movement.movementId, expectedState: "moving-out", targetState: "quiesced",
      patch: { writeFenceId: fence.fenceId, writeFenceSequence: fence.fenceSequence.toString() } as JsonObject,
    });
    const drainToken = await this.options.lifecycle.beginDrain(movement.databaseId, "movement", 30_000);
    const drain = await this.options.lifecycle.awaitDrain(drainToken);
    await this.options.lifecycle.cancelExpiredLeases(drainToken);
    const after = await this.options.lifecycle.awaitDrain(drainToken);
    if (!after.zeroLeasesReached) throw movementError("drain evidence did not reach zero leases", true);
    const checkpoint = await this.options.lifecycle.checkpointAfterDrain(movement.databaseId, "truncate");
    if (!checkpoint.checkpointed) throw new TenantDbError("TRANSFER_FAILED", { op: opname, backend: "sqlite", retryable: true, message: "post-drain checkpoint did not complete" });
    const lifecycleWithQuiescence = this.options.lifecycle as DatabaseLifecyclePort & { verifyWriteFenceQuiescent?: (databaseId: DatabaseId, writeFenceId: string) => Promise<JsonObject> };
    const quiescence = lifecycleWithQuiescence.verifyWriteFenceQuiescent === undefined
      ? undefined
      : await lifecycleWithQuiescence.verifyWriteFenceQuiescent(movement.databaseId, fence.fenceId);
    const targetState = movement.kind === "same-storage-handoff" ? "handoff-closing" : "final-copying";
    return this.casState(movement, "quiescing", {
      targetState, patch: { writeFenceId: fence.fenceId } as JsonObject,
      evidence: { writeFenceAcquired: true, writeFenceSequence: fence.fenceSequence.toString(), ...(quiescence === undefined ? {} : { writerQuiescenceVerified: true, writerQuiescence: quiescence }), drainReport: { ...drain, generation: drain.generation.toString(), durationMs: drain.durationMs.toString() } as unknown as JsonObject, checkpointComplete: true },
    });
  }

  private async finalCopy(movement: MovementRecord): Promise<MovementRecord> {
    const placement = await this.options.ownershipStore.resolvePlacement(movement.databaseId);
    if (placement.writeFenceId !== movement.writeFenceId || placement.writeFenceSequence === undefined) throw movementError("source write fence disappeared before final copy");
    const lifecycleWithQuiescence = this.options.lifecycle as DatabaseLifecyclePort & { verifyWriteFenceQuiescent?: (databaseId: DatabaseId, writeFenceId: string) => Promise<JsonObject> };
    if (lifecycleWithQuiescence.verifyWriteFenceQuiescent !== undefined) await lifecycleWithQuiescence.verifyWriteFenceQuiescent(movement.databaseId, movement.writeFenceId!);
    const artifact = await this.options.dataPlane.createArtifact(movement, placement, "complete-post-freeze");
    assertFinalArtifactActivationEvidence({ ...artifact, expectedMovementId: movement.movementId, ...(movement.writeFenceId === undefined ? {} : { expectedWriteFenceId: movement.writeFenceId }) }, opname);
    const staging = await this.options.dataPlane.stageTarget(movement, artifact);
    return this.casState(movement, "final-copying", {
      targetState: "verifying", patch: { finalArtifactId: artifact.artifactId, bytesCopied: artifact.byteLength.toString() } as JsonObject,
      evidence: { finalArtifactCompletePostFreeze: true, finalArtifactSha256: artifact.manifestSha256, ...(artifact.payloadSha256 === undefined ? {} : { finalPayloadSha256: artifact.payloadSha256 }), targetStaging: staging },
    });
  }

  private async handoffClose(movement: MovementRecord): Promise<MovementRecord> {
    if (movement.writeFenceId === undefined) throw movementError("same-storage handoff cannot close before durable fencing");
    const close = await this.options.lifecycle.closeAndVerify(movement.databaseId);
    const verified = close.closeVerified === true && close.outcome === "verified-closed";
    if (!verified) throw movementError("same-storage handoff close was not verified; target activation is forbidden");
    return this.casState(movement, "handoff-closing", { targetState: "verifying", evidence: { verifiedClose: { ...close, generation: close.generation.toString() } as unknown as JsonObject } });
  }

  private async verify(movement: MovementRecord): Promise<MovementRecord> {
    if (movement.kind === "same-storage-handoff") {
      if ((movement.evidence?.verifiedClose as JsonObject | undefined)?.closeVerified !== true) throw movementError("verified close evidence missing");
      return this.casState(movement, "verifying", { targetState: "switching", evidence: { targetVerificationComplete: true } });
    }
    const placement = await this.options.ownershipStore.resolvePlacement(movement.databaseId);
    if (movement.finalArtifactId === undefined) throw movementError("final artifact missing");
    const artifact = { artifactId: movement.finalArtifactId, manifestSha256: String(movement.evidence?.finalArtifactSha256 ?? ""), ...(typeof movement.evidence?.finalPayloadSha256 === "string" ? { payloadSha256: movement.evidence.finalPayloadSha256 } : {}), byteLength: movement.bytesCopied, purpose: "movement-final", coverage: "complete-post-freeze", movementId: movement.movementId, ...(movement.writeFenceId === undefined ? {} : { writeFenceId: movement.writeFenceId }) } as MovementArtifactEvidence;
    const verification = await this.options.dataPlane.verifyTarget(movement, artifact, (movement.evidence?.targetStaging as JsonObject | undefined) ?? {});
    if (verification.verified !== true) throw movementError("target verification evidence is not affirmative");
    void placement;
    return this.casState(movement, "verifying", { targetState: "switching", evidence: { targetVerificationComplete: true, targetVerification: verification } });
  }

  private artifactEvidenceForFinal(movement: MovementRecord): MovementArtifactEvidence {
    if (movement.finalArtifactId === undefined) throw movementError("final artifact missing");
    return {
      artifactId: movement.finalArtifactId,
      manifestSha256: String(movement.evidence?.finalArtifactSha256 ?? ""),
      ...(typeof movement.evidence?.finalPayloadSha256 === "string" ? { payloadSha256: movement.evidence.finalPayloadSha256 } : {}),
      byteLength: movement.bytesCopied ?? 0n,
      purpose: "movement-final",
      coverage: "complete-post-freeze",
      movementId: movement.movementId,
      ...(movement.writeFenceId === undefined ? {} : { writeFenceId: movement.writeFenceId }),
    } as unknown as MovementArtifactEvidence;
  }

  private async activateTargetAfterCommit(movement: MovementRecord): Promise<MovementRecord> {
    if (movement.kind === "same-storage-handoff") return movement;
    const artifact = this.artifactEvidenceForFinal(movement);
    const publication = await this.options.dataPlane.publishTarget(movement, artifact);
    await this.options.dataPlane.quarantineSourceAfterCommit({ ...movement, evidence: { ...asEvidence(movement.evidence), targetPublication: publication } });
    const latest = await this.options.ownershipStore.getMovement(movement.movementId);
    return this.options.ownershipStore.compareAndSwapMovement(latest.movementId, latest.recordVersion, {
      kind: "state-transition", actorRef: "movement-controller", reason: movement.movementId, expectedState: "completed", targetState: "completed",
      evidence: { ...asEvidence(latest.evidence), targetActivationComplete: true, targetPublication: publication, sourceQuarantineComplete: true },
    });
  }

  private async commit(movement: MovementRecord): Promise<MovementRecord> {
    const placement = await this.options.ownershipStore.resolvePlacement(movement.databaseId);
    const result = await this.options.ownershipStore.commitMovement({
      movementId: movement.movementId,
      expectedMovementRecordVersion: movement.recordVersion,
      expectedPlacementRecordVersion: placement.recordVersion,
      targetState: "active",
      targetDataReadiness: movement.kind === "same-storage-handoff" ? "handoff-closed" : "copy-verified",
      ...(movement.finalArtifactId === undefined ? {} : { finalArtifactId: movement.finalArtifactId }),
      ...(typeof movement.evidence?.finalArtifactSha256 === "string" ? { finalManifestSha256: movement.evidence.finalArtifactSha256 } : {}),
      ...(movement.writeFenceId === undefined ? {} : { writeFenceId: movement.writeFenceId }),
      ...(placement.writeFenceSequence === undefined ? {} : { writeFenceSequence: placement.writeFenceSequence }),
      ...(movement.schemaFreezeId === undefined ? {} : { schemaFreezeId: movement.schemaFreezeId }),
      ...(movement.evidence?.verifiedClose === undefined ? {} : { handoffCloseEvidence: movement.evidence.verifiedClose as JsonObject }),
    });
    if (result.movement.kind !== "same-storage-handoff" && result.movement.evidence?.targetActivationComplete !== true) {
      return this.activateTargetAfterCommit(result.movement);
    }
    return result.movement;
  }

  async abortMovement(movementId: string, reason: string): Promise<MovementRecord> {
    const movement = await this.options.ownershipStore.getMovement(movementId);
    if (!isNonterminalMovementState(movement.state)) return movement;
    if (movement.state !== "aborting") {
      return this.options.ownershipStore.compareAndSwapMovement(movementId, movement.recordVersion, { kind: "terminal", actorRef: "movement-controller", reason, targetState: "aborting", evidence: { ...asEvidence(movement.evidence), abortReason: reason } });
    }
    return movement;
  }

  /** Completes abort only after registry state proves the commit never landed; ambiguity blocks. */
  async finishAbort(movement: MovementRecord): Promise<MovementRecord> {
    const current = await this.options.ownershipStore.getMovement(movement.movementId);
    const placement = await this.options.ownershipStore.resolvePlacement(movement.databaseId);
    const proof = hasNoCommitProof({
      movementState: current.state, placementOwnerInstanceId: placement.ownerInstanceId, sourceInstanceId: current.sourceInstanceId,
      placementOwnerEpoch: placement.ownerEpoch, sourceOwnerEpoch: current.sourceOwnerEpoch,
      ...(placement.activeMovementId === undefined ? {} : { activeMovementId: placement.activeMovementId }), movementId: current.movementId,
    });
    if (!proof) {
      return this.options.ownershipStore.compareAndSwapMovement(current.movementId, current.recordVersion, { kind: "state-transition", actorRef: "movement-controller", reason: movement?.movementId ?? "movement", expectedState: "aborting", targetState: "blocked", evidence: { ...asEvidence(current.evidence), blockedReason: "commit outcome ambiguous; terminal lookup/operator resolution required" } });
    }
    await this.options.dataPlane.cleanupTarget(current);
    if (current.writeFenceId !== undefined) await this.options.lifecycle.releaseWriteFence(current.writeFenceId, "movement abort after no-commit proof");
    await this.options.ownershipStore.compareAndSwapPlacement(current.databaseId, placement.recordVersion, {
      kind: "state-transition", actorRef: "movement-controller", reason: movement?.movementId ?? "movement", expectedState: placement.state, targetState: "active",
      patch: { activeMovementId: null, targetInstanceId: null, writeFenceId: null, writeFenceSequence: null, schemaFreezeId: null } as JsonObject,
    });
    const latest = await this.options.ownershipStore.getMovement(current.movementId);
    return this.options.ownershipStore.compareAndSwapMovement(latest.movementId, latest.recordVersion, { kind: "state-transition", actorRef: "movement-controller", reason: movement?.movementId ?? "movement", expectedState: "aborting", targetState: "aborted", evidence: { ...asEvidence(latest.evidence), noCommitProof: true, fenceReleased: true } });
  }

  async recoverMovement(movementId: string): Promise<MovementRecord> {
    let movement = await this.options.ownershipStore.getMovement(movementId);
    if (movement.state === "completed" && movement.kind !== "same-storage-handoff" && movement.evidence?.targetActivationComplete !== true) {
      return this.activateTargetAfterCommit(movement);
    }
    if (movement.state === "switching" || movement.state === "verifying") {
      const placement = await this.options.ownershipStore.resolvePlacement(movement.databaseId);
      if (placement.ownerInstanceId === movement.targetInstanceId && placement.ownerEpoch > movement.sourceOwnerEpoch) return movement;
    }
    return this.advanceMovement(movementId);
  }
}
