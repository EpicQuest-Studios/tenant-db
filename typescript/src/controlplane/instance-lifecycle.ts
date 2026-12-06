import type { JsonObject } from "../core/canonical-json.js";
import { TenantDbError } from "../core/errors.js";
import type { InstanceId } from "../core/ids.js";
import type { AttestationEvidence, InstanceRecord } from "../core/records.js";
import type { InstanceDirectory, OwnershipStore } from "../core/ports.js";
import type { RedistributionController } from "./redistribution.js";
import { listAllPlacements, listAllShardAssignments } from "./redistribution.js";
import type { MovementController } from "./movement-controller.js";

export interface InstanceDrainControllerOptions {
  readonly ownershipStore: OwnershipStore;
  readonly instanceDirectory: InstanceDirectory;
  readonly redistribution: RedistributionController;
  readonly movementController: MovementController;
}

/** Instance drain lifecycle: mark draining, redistributing ownership, then offline/decommissioned only after empty ownership. */
export class InstanceDrainController {
  constructor(private readonly options: InstanceDrainControllerOptions) {}

  async drainInstance(instanceId: InstanceId, namespaceId: string, idempotencyKey: string): Promise<InstanceRecord> {
    const instance = await this.options.instanceDirectory.getInstance(instanceId);
    const draining = await this.options.instanceDirectory.markDraining(instanceId, instance.recordVersion);
    const plan = await this.options.redistribution.createPlan({ namespaceId, reason: `drain instance ${instanceId}`, drainInstanceIds: [instanceId] }, idempotencyKey);
    await this.options.redistribution.executePlan(plan.planId);
    return draining;
  }

  async finishDrainIfEmpty(instanceId: InstanceId): Promise<InstanceRecord> {
    const placements = await listAllPlacements(this.options.ownershipStore, { ownerInstanceId: instanceId });
    const assignments = await listAllShardAssignments(this.options.ownershipStore, { ownerInstanceId: instanceId });
    if (placements.length > 0 || assignments.some((row) => row.state === "active" || row.state === "redistributing")) {
      throw new TenantDbError("MOVEMENT_BLOCKED", { op: "instance.finishDrain", backend: "registry", retryable: true, message: "instance still owns placements or shard assignments" });
    }
    return this.options.instanceDirectory.getInstance(instanceId);
  }

  async decommission(instanceId: InstanceId, evidence: AttestationEvidence): Promise<InstanceRecord> {
    await this.finishDrainIfEmpty(instanceId);
    return this.options.instanceDirectory.attestDecommissioned(instanceId, evidence);
  }

  /** Deterministic recovery scanner: resume nonterminal movements and executing/completing batches after process restart. */
  async recoverLocalControlPlane(): Promise<JsonObject> {
    const movements = await this.options.ownershipStore.listMovements({}, { limit: 500 });
    const recovered: string[] = [];
    for (const movement of movements.items) {
      if (!["completed", "aborted", "blocked", "failed"].includes(movement.state)) {
        await this.options.movementController.recoverMovement(movement.movementId);
        recovered.push(movement.movementId);
      }
    }
    const batches = await this.options.ownershipStore.listShardMovementBatches({}, { limit: 500 });
    const resumedBatches: string[] = [];
    for (const batch of batches.items) {
      if (batch.state === "executing" || batch.state === "completing") {
        await this.options.redistribution.executeBatch(batch.batchId);
        resumedBatches.push(batch.batchId);
      }
    }
    return { recoveredMovements: recovered as unknown as JsonObject, resumedBatches: resumedBatches as unknown as JsonObject } as JsonObject;
  }
}
