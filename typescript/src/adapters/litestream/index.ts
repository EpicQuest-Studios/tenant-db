import { canonicalJson, type JsonObject } from "../../core/canonical-json.js";
import { TenantDbError } from "../../core/errors.js";
import type { DatabaseId } from "../../core/ids.js";
import type { CheckpointReport, OwnedObjectInventory, ReplicaBarrierReport, ReplicaDetachReport, ReplicaEnrollment, ReplicaPauseReport, ReplicaPosition, ReplicaPurgeReceipt, ReplicationAdapter, SafePath, WriteFence } from "../../core/ports.js";

const opname = "adapters.litestream";
function unavailable(message: string): TenantDbError { return new TenantDbError("REPLICATION_UNAVAILABLE", { op: opname, backend: "replication", retryable: false, message }); }
function barrier(message: string): TenantDbError { return new TenantDbError("REPLICATION_BARRIER_FAILED", { op: opname, backend: "replication", retryable: true, message }); }

export interface LitestreamObservedPosition extends JsonObject {
  readonly generation: string;
  readonly index: string;
  readonly fenceSequence?: string;
  readonly updatedAt: string;
}

/** Narrow process/supervisor boundary; production deployments may implement it with systemd, Kubernetes, or a local supervisor. */
export interface LitestreamSupervisor {
  startReplica(databaseId: DatabaseId, localPath: SafePath, config: JsonObject): Promise<JsonObject>;
  stopReplica(databaseId: DatabaseId, reason: string): Promise<JsonObject>;
  position(databaseId: DatabaseId): Promise<LitestreamObservedPosition>;
  checkpoint(databaseId: DatabaseId, mode: string): Promise<JsonObject>;
  listObjects(technologyVersion: string): Promise<readonly JsonObject[]>;
  purgeObjects(replicaLocator: JsonObject, purgeScope: string): Promise<JsonObject>;
}

interface EnrollmentState {
  readonly databaseId: DatabaseId;
  readonly localPath: SafePath;
  readonly replicaConfig: JsonObject;
  readonly locator: JsonObject;
  readonly generation: string;
  readonly ownerEpoch: string;
  paused: boolean;
  detached: boolean;
  finalPosition?: JsonObject;
}

/**
 * Explicitly uncertified Litestream boundary adapter. Litestream is an external
 * asynchronous writer: it cannot by itself prove ownership transfer, zero RPO,
 * or safe automatic failover. This adapter is therefore only a defensive
 * out-of-band disaster-recovery guardrail unless a deployment supplies the full
 * replication conformance evidence required by the control plane. Enrollment,
 * barriers, pause/detach, and final-backup assertions fail closed whenever the
 * supervisor cannot provide ownership-commit, fence, or quiescence evidence.
 */
export class LitestreamReplicationAdapter implements ReplicationAdapter {
  private readonly states = new Map<string, EnrollmentState>();
  constructor(private readonly supervisor: LitestreamSupervisor) {}

  private key(databaseId: DatabaseId): string { return databaseId; }
  private state(databaseId: DatabaseId): EnrollmentState {
    const state = this.states.get(this.key(databaseId));
    if (state === undefined) throw unavailable(`database ${databaseId} is not enrolled in guarded Litestream replication`);
    return state;
  }

  async enrollReplica(databaseId: DatabaseId, localPath: SafePath, replicaConfig: JsonObject): Promise<ReplicaEnrollment> {
    const proof = replicaConfig.ownershipCommitEvidence as JsonObject | undefined;
    if (proof?.committed !== true || typeof proof.ownerEpoch !== "string" || typeof proof.generation !== "string") {
      throw unavailable("Litestream enrollment requires post-commit ownership evidence; out-of-band DR is uncertified without it");
    }
    for (const existing of this.states.values()) {
      if (existing.generation === proof.generation && existing.ownerEpoch !== proof.ownerEpoch && !existing.detached) {
        throw unavailable("refusing to enroll two owners for the same Litestream generation");
      }
    }
    const existingSameDatabase = this.states.get(this.key(databaseId));
    if (existingSameDatabase !== undefined && !existingSameDatabase.detached) {
      throw unavailable("database already has an active guarded Litestream enrollment; detach it before replacement");
    }
    const locator = await this.supervisor.startReplica(databaseId, localPath, replicaConfig);
    this.states.set(this.key(databaseId), {
      databaseId, localPath, replicaConfig, locator, generation: proof.generation, ownerEpoch: proof.ownerEpoch, paused: false, detached: false,
    });
    return { databaseId, replicaLocator: locator };
  }

  async getReplicaPosition(databaseId: DatabaseId): Promise<ReplicaPosition> {
    this.state(databaseId);
    return { databaseId, position: await this.supervisor.position(databaseId) };
  }

  async waitForReplicaBarrier(databaseId: DatabaseId, writeFence: WriteFence): Promise<ReplicaBarrierReport> {
    const state = this.state(databaseId);
    const position = await this.supervisor.position(databaseId);
    const fenceSequence = writeFence.fenceSequence.toString();
    const observed = position.fenceSequence !== undefined ? BigInt(position.fenceSequence) : undefined;
    const reached = observed !== undefined && observed >= writeFence.fenceSequence;
    if (!reached && !state.paused && !state.detached) {
      throw barrier(`Litestream has not reached fence ${fenceSequence} and is neither paused nor detached`);
    }
    return {
      reached,
      position,
      evidence: { requiredFenceSequence: fenceSequence, paused: state.paused, detached: state.detached, barrierMode: reached ? "observed-position" : "pause-or-detach-proof" },
    };
  }

  async pauseReplica(databaseId: DatabaseId, reason: string): Promise<ReplicaPauseReport> {
    const state = this.state(databaseId);
    const evidence = await this.supervisor.stopReplica(databaseId, reason);
    state.paused = true;
    return { paused: true, evidence: { ...evidence, reason } };
  }

  async resumeReplica(databaseId: DatabaseId): Promise<void> {
    const state = this.state(databaseId);
    if (state.detached) throw unavailable("detached Litestream replica cannot be resumed");
    if (state.paused) await this.supervisor.startReplica(databaseId, state.localPath, { ...state.replicaConfig, resumeAfterCertifiedPause: true });
    state.paused = false;
  }

  async detachReplica(databaseId: DatabaseId, finalBarrier?: WriteFence): Promise<ReplicaDetachReport> {
    const state = this.state(databaseId);
    if (finalBarrier !== undefined && !state.paused) {
      await this.waitForReplicaBarrier(databaseId, finalBarrier);
    }
    const evidence = await this.supervisor.stopReplica(databaseId, "guarded-detach");
    const finalPosition = await this.supervisor.position(databaseId);
    state.detached = true;
    state.finalPosition = finalPosition;
    return { detached: true, finalPosition, evidence };
  }

  async purgeReplica(replicaLocator: JsonObject, purgeScope: string): Promise<ReplicaPurgeReceipt> {
    const evidence = await this.supervisor.purgeObjects(replicaLocator, purgeScope);
    if (evidence.purged === true) {
      for (const [key, state] of this.states.entries()) {
        if (canonicalJson(state.locator) === canonicalJson(replicaLocator)) this.states.delete(key);
      }
    }
    return { state: evidence.purged === true ? "purged" : "blocked", evidence };
  }

  async ownedObjects(replicaTechnologyVersion: string): Promise<OwnedObjectInventory> {
    return { objects: await this.supervisor.listObjects(replicaTechnologyVersion) };
  }

  async checkpointReplicaAware(databaseId: DatabaseId, mode: string): Promise<CheckpointReport> {
    this.state(databaseId);
    const evidence = await this.supervisor.checkpoint(databaseId, mode);
    return { databaseId, mode, checkpointed: evidence.checkpointed === true, evidence };
  }

  /** Guard required before using an external post-freeze final backup as movement evidence. */
  assertFinalBackupBoundary(databaseId: DatabaseId, report: ReplicaBarrierReport): void {
    const state = this.state(databaseId);
    if (!report.reached && !state.paused && !state.detached) {
      throw barrier("post-freeze Litestream backup requires reached barrier evidence or pause/detach proof");
    }
  }
}

/** Explicit guardrail object for deployments that use Litestream only as uncertified out-of-band DR. */
export const UNCERTIFIED_OUT_OF_BAND_DR_GUARDRAILS = {
  certifiedForMovement: false,
  certifiedForRestoreFailover: false,
  requiredOperatorAcknowledgement: "uncertified-out-of-band-dr-no-ownership-or-rpo-proof",
  forbiddenClaims: ["ownership-transfer-proof", "zero-rpo", "automatic-failover-proof"],
} as const;
