import type { JsonObject } from "../core/canonical-json.js";
import { TenantDbError } from "../core/errors.js";
import { createUuidV7, sqliteQueryDatabaseId, validateShardNamespaceParameters, type DatabaseId, type InstanceId, type PhysicalShardIndex, type TenantKey, type VirtualShardId } from "../core/ids.js";
import type { PhysicalShardRecord, PlacementRecord, RedistributionPlan, ShardAssignment, ShardMovementBatch, ShardMovementBatchItem } from "../core/records.js";
import { epochMillisecondsToTimestamp, type UtcTimestamp } from "../core/timestamps.js";
import type { InstanceDirectory, OwnershipStore, TenantDirectory } from "../core/ports.js";
import type { MovementController } from "./movement-controller.js";

const op = "controlplane.redistribution";
function now(): UtcTimestamp { return epochMillisecondsToTimestamp(Date.now()); }
function blocked(message: string, retryable = false): TenantDbError { return new TenantDbError("MOVEMENT_BLOCKED", { op, backend: "registry", retryable, message }); }
async function collect<T>(first: Promise<{ items: readonly T[]; nextCursor?: string }>, next: (cursor: string) => Promise<{ items: readonly T[]; nextCursor?: string }>): Promise<T[]> {
  const out: T[] = []; let page = await first; out.push(...page.items);
  while (page.nextCursor !== undefined) { page = await next(page.nextCursor); out.push(...page.items); }
  return out;
}
export async function listAllShardAssignments(store: OwnershipStore, filter: JsonObject = {}): Promise<ShardAssignment[]> {
  return collect(store.listShardAssignments(filter, { limit: 500 }), (cursor) => store.listShardAssignments(filter, { limit: 500, cursor }));
}
export async function listAllPlacements(store: OwnershipStore, filter: JsonObject = {}): Promise<PlacementRecord[]> {
  return collect(store.listPlacements(filter, { limit: 500 }), (cursor) => store.listPlacements(filter, { limit: 500, cursor }));
}

/** Deterministic ownership units: QUERY placements are grouped by physical shard; database placements are independent. */
export function movementUnits(placements: readonly PlacementRecord[]): Map<string, PlacementRecord[]> {
  const groups = new Map<string, PlacementRecord[]>();
  for (const placement of placements) {
    const key = placement.physicalShardIndex === undefined ? `db:${placement.databaseId}` : `query:${placement.physicalShardIndex}`;
    groups.set(key, [...(groups.get(key) ?? []), placement]);
  }
  return groups;
}

export interface RedistributionControllerOptions {
  readonly ownershipStore: OwnershipStore;
  readonly instanceDirectory: InstanceDirectory;
  readonly movementController: MovementController;
  readonly now?: () => UtcTimestamp;
  readonly id?: () => string;
}

/** Redistribution planner and batch executor for local-multi-process SQLite ownership. */
export class RedistributionController {
  private readonly now: () => UtcTimestamp;
  private readonly id: () => string;
  constructor(private readonly options: RedistributionControllerOptions) { this.now = options.now ?? now; this.id = options.id ?? createUuidV7; }

  async createPlan(input: { readonly namespaceId: string; readonly reason: string; readonly drainInstanceIds?: readonly InstanceId[] }, idempotencyKey: string): Promise<RedistributionPlan> {
    const store = this.options.ownershipStore;
    const namespace = await store.getPlacementNamespace(input.namespaceId);
    validateShardNamespaceParameters(namespace);
    if (namespace.state !== "active") throw blocked("placement namespace is not active");
    const assignments = await listAllShardAssignments(store, { namespaceId: input.namespaceId });
    const placements = await listAllPlacements(store, {});
    const eligiblePage = await this.options.instanceDirectory.listEligible({}, { limit: 500 });
    const eligible = eligiblePage.items.map((x) => x.instanceId).sort();
    if (eligible.length === 0) throw blocked("no eligible target instances");
    const drain = new Set(input.drainInstanceIds ?? []);
    const units = [...movementUnits(placements).entries()].sort(([a], [b]) => a.localeCompare(b));
    const created = this.now();
    const batchIds: string[] = [];
    const batches: ShardMovementBatch[] = [];
    const unitsPerTarget = new Map<string, number>(eligible.map((id) => [id, 0]));
    for (const [, group] of units) {
      const firstPlacement = group[0];
      if (firstPlacement === undefined) continue;
      const source = firstPlacement.ownerInstanceId;
      if (!drain.has(source) && eligible.includes(source)) { unitsPerTarget.set(source, (unitsPerTarget.get(source) ?? 0) + 1); continue; }
      const target = eligible.filter((id) => id !== source && !drain.has(id)).sort((a, b) => (unitsPerTarget.get(a) ?? 0) - (unitsPerTarget.get(b) ?? 0) || a.localeCompare(b))[0];
      if (target === undefined) continue;
      unitsPerTarget.set(target, (unitsPerTarget.get(target) ?? 0) + 1);
      const first = firstPlacement;
      const assignment = assignments.find((row) => row.shardId === first.shardId);
      if (assignment === undefined || assignment.activeBatchId !== undefined) continue;
      const batchId = this.id();
      batchIds.push(batchId);
      batches.push({
        batchId, planId: idempotencyKey, firstShardId: first.shardId, shardCount: first.physicalShardIndex === undefined ? 1 : namespace.queryPhysicalShardGroupSize,
        sourceInstanceId: source, targetInstanceId: target, assignmentGeneration: assignment.generation, state: "planned",
        items: group.map((placement) => ({ databaseId: placement.databaseId, state: "planned", directProvisioned: false })), createdAt: created, updatedAt: created, recordVersion: 1n,
      } as ShardMovementBatch);
    }
    const planId = idempotencyKey;
    const plan = await store.createRedistributionPlan({ planId, namespaceId: input.namespaceId, state: batches.length === 0 ? "completed" : "planned", membershipSnapshot: { eligible, drainInstanceIds: [...drain] } as JsonObject, batchIds, reason: input.reason, createdAt: created, updatedAt: created, recordVersion: 1n } as RedistributionPlan, idempotencyKey);
    for (const batch of batches) {
      const fixed = { ...batch, planId } as ShardMovementBatch;
      await store.createShardMovementBatch(fixed, `${idempotencyKey}:${fixed.batchId}`);
      for (let i = 0; i < fixed.shardCount; i += 1) {
        const shardId = (fixed.firstShardId + i) as VirtualShardId;
        const assignment = await store.getShardAssignment(input.namespaceId, shardId);
        await store.compareAndSwapShardAssignment(input.namespaceId, shardId, assignment.recordVersion, { kind: "state-transition", targetState: "redistributing", patch: { targetInstanceId: fixed.targetInstanceId, activeBatchId: fixed.batchId } as JsonObject, actorRef: "redistribution-controller", reason: input.reason });
      }
    }
    if (batches.length > 0) {
      const current = await store.getRedistributionPlan(plan.planId);
      return store.compareAndSwapRedistributionPlan(plan.planId, current.recordVersion, { kind: "state-transition", targetState: "executing", actorRef: "redistribution-controller", reason: input.reason });
    }
    return plan;
  }

  async executePlan(planId: string): Promise<RedistributionPlan> {
    const store = this.options.ownershipStore;
    const plan = await store.getRedistributionPlan(planId);
    if (plan.state === "completed") return plan;
    for (const batchId of plan.batchIds) await this.executeBatch(batchId);
    const current = await store.getRedistributionPlan(planId);
    return store.compareAndSwapRedistributionPlan(planId, current.recordVersion, { kind: "terminal", targetState: "completed", actorRef: "redistribution-controller", reason: "all batches committed" });
  }

  async executeBatch(batchId: string): Promise<ShardMovementBatch> {
    const store = this.options.ownershipStore;
    let batch = await store.getShardMovementBatch(batchId);
    if (batch.state === "committed") return batch;
    if (batch.state === "planned") batch = await store.compareAndSwapShardMovementBatch(batchId, batch.recordVersion, { kind: "state-transition", targetState: "executing", actorRef: "redistribution-controller", reason: "execute batch" });
    const items: ShardMovementBatchItem[] = [];
    for (const item of batch.items) {
      if (item.directProvisioned || item.state === "completed") { items.push(item); continue; }
      const placement = await store.resolvePlacement(item.databaseId);
      if (placement.tenantKey === undefined) throw blocked("batch movement item lacks tenant identity");
      const movement = await this.options.movementController.startMovement({ databaseId: item.databaseId, tenantKey: placement.tenantKey, targetInstanceId: batch.targetInstanceId, kind: "rebalance", reason: `redistribution batch ${batchId}`, batchId }, `movement:${batchId}:${item.databaseId}`);
      const done = await this.options.movementController.runMovement(movement.movementId);
      if (done.state !== "completed") throw blocked(`movement ${done.movementId} ended in ${done.state}`, true);
      items.push({ ...item, movementId: done.movementId, state: "completed" });
    }
    batch = await store.getShardMovementBatch(batchId);
    batch = await store.compareAndSwapShardMovementBatch(batchId, batch.recordVersion, { kind: "state-transition", targetState: "completing", patch: { items: items as unknown as JsonObject } as JsonObject, actorRef: "redistribution-controller", reason: "movement items completed" });
    const assignment = await store.getShardAssignment(batchNamespaceFallback(batch), batch.firstShardId).catch(() => undefined);
    void assignment;
    const firstAssignment = (await listAllShardAssignments(store, {})).find((row) => row.shardId === batch.firstShardId);
    if (firstAssignment === undefined) throw blocked("batch assignment missing");
    const result = await store.commitShardBatch({ batchId, expectedBatchRecordVersion: batch.recordVersion, expectedAssignmentRecordVersion: firstAssignment.recordVersion, completedItems: items as unknown as JsonObject[] });
    return result.batch;
  }


  /** Abort a batch: never activates direct-provisioned bytes, quarantines their placement records, and restores assignment authority atomically enough for retry. */
  async abortBatch(batchId: string, reason = "redistribution abort"): Promise<ShardMovementBatch> {
    const store = this.options.ownershipStore;
    let batch = await store.getShardMovementBatch(batchId);
    if (batch.state === "aborted" || batch.state === "committed") return batch;
    if (batch.state !== "aborting") batch = await store.compareAndSwapShardMovementBatch(batchId, batch.recordVersion, { kind: "terminal", targetState: "aborting", actorRef: "redistribution-controller", reason });
    for (const item of batch.items) {
      if (item.movementId !== undefined) {
        const movement = await this.options.movementController.abortMovement(item.movementId, reason).catch(() => undefined);
        if (movement !== undefined && movement.state === "aborting") await this.options.movementController.finishAbort(movement).catch(() => undefined);
      }
      if (item.directProvisioned) {
        const placement = await store.resolvePlacement(item.databaseId).catch(() => undefined);
        if (placement !== undefined && placement.activationBarrierBatchId === batchId && placement.state !== "active") {
          await store.compareAndSwapPlacement(item.databaseId, placement.recordVersion, { kind: "terminal", targetState: "quarantined", patch: { activationBarrierBatchId: null } as JsonObject, actorRef: "redistribution-controller", reason: "abort discards unactivated direct-provisioned file set" });
        }
      }
    }
    const assignments = await listAllShardAssignments(store, { activeBatchId: batchId });
    for (const assignment of assignments) {
      await store.compareAndSwapShardAssignment(assignment.namespaceId, assignment.shardId, assignment.recordVersion, { kind: "state-transition", targetState: "active", patch: { targetInstanceId: null, activeBatchId: null } as JsonObject, actorRef: "redistribution-controller", reason });
    }
    const latest = await store.getShardMovementBatch(batchId);
    return store.compareAndSwapShardMovementBatch(batchId, latest.recordVersion, { kind: "terminal", targetState: "aborted", actorRef: "redistribution-controller", reason });
  }

  /** Direct provisioning to the not-yet-active target with an activation barrier; abort discards/quarantines it before activation. */
  async createDirectProvisionedPlacement(record: Omit<PlacementRecord, "ownerInstanceId" | "activationBarrierBatchId" | "recordVersion" | "updatedAt" | "state"> & { readonly ownerInstanceId?: InstanceId }, idempotencyKey: string): Promise<PlacementRecord> {
    const store = this.options.ownershipStore;
    const assignment = (await listAllShardAssignments(store, { shardId: record.shardId }))[0];
    if (assignment?.activeBatchId === undefined || assignment.targetInstanceId === undefined) throw blocked("direct provisioning is target-only only while a shard batch is active");
    const batch = await store.getShardMovementBatch(assignment.activeBatchId);
    const created = this.now();
    const placement = await store.createPlacement({ ...record, ownerInstanceId: assignment.targetInstanceId, activationBarrierBatchId: batch.batchId, state: "inactive", recordVersion: 1n, updatedAt: created } as PlacementRecord, idempotencyKey);
    const item: ShardMovementBatchItem = { databaseId: placement.databaseId, state: "completed", directProvisioned: true };
    const nextItems = [...batch.items.filter((x) => x.databaseId !== placement.databaseId), item];
    await store.compareAndSwapShardMovementBatch(batch.batchId, batch.recordVersion, { kind: "evidence-update", patch: { items: nextItems as unknown as JsonObject } as JsonObject, actorRef: "redistribution-controller", reason: "direct provision activation barrier" });
    return placement;
  }
}

function batchNamespaceFallback(batch: ShardMovementBatch): string { return batch.planId.split(":")[0] ?? "default"; }

export interface PhysicalShardProvisioningPort {
  createPhysicalFileSet(record: PhysicalShardRecord, ownerInstanceId: InstanceId, storageUri: string): Promise<void>;
}

/** Physical shard group provisioning for SQLite QUERY: all G virtual assignments and the group placement share one owner. */
export class SqliteQueryPhysicalShardProvisioner {
  constructor(private readonly store: OwnershipStore, private readonly directory: TenantDirectory, private readonly provision: PhysicalShardProvisioningPort, private readonly id: () => string = createUuidV7) {}
  async provisionGroup(input: { readonly namespaceId: string; readonly physicalShardIndex: PhysicalShardIndex; readonly ownerInstanceId: InstanceId; readonly storageUri: string }, idempotencyKey: string): Promise<PhysicalShardRecord> {
    const namespace = await this.store.getPlacementNamespace(input.namespaceId);
    validateShardNamespaceParameters(namespace);
    const groupSize = namespace.queryPhysicalShardGroupSize;
    const firstShardId = (input.physicalShardIndex * groupSize) as VirtualShardId;
    const databaseId = sqliteQueryDatabaseId(input.physicalShardIndex);
    const created = now();
    const schemaUnitId = this.id() as never;
    const record = await this.store.createPhysicalShard({ namespaceId: input.namespaceId, physicalShardIndex: input.physicalShardIndex, databaseId, firstShardId, shardCount: groupSize, state: "provisioning", schemaUnitId, createdAt: created, updatedAt: created, recordVersion: 1n } as PhysicalShardRecord, idempotencyKey);
    await this.provision.createPhysicalFileSet(record, input.ownerInstanceId, input.storageUri);
    const updated = now();
    for (let i = 0; i < groupSize; i += 1) {
      const shardId = (firstShardId + i) as VirtualShardId;
      await this.store.initializeShardAssignment({ namespaceId: input.namespaceId, shardId, ownerInstanceId: input.ownerInstanceId, state: "active", generation: 1n, updatedAt: updated, recordVersion: 1n } as ShardAssignment, `${idempotencyKey}:assignment:${i}`);
    }
    await this.store.createPlacement({ databaseId, shardId: firstShardId, physicalShardIndex: input.physicalShardIndex, ownerInstanceId: input.ownerInstanceId, ownerEpoch: 1n, state: "active", dataReadiness: "local-ready", storageUri: input.storageUri, recordVersion: 1n, updatedAt: updated } as PlacementRecord, `${idempotencyKey}:placement`);
    const current = await this.store.getPhysicalShard(input.namespaceId, input.physicalShardIndex);
    return this.store.compareAndSwapPhysicalShard(input.namespaceId, input.physicalShardIndex, current.recordVersion, { kind: "state-transition", targetState: "active", actorRef: "physical-shard-provisioner", reason: "physical file set provisioned" });
  }
}
