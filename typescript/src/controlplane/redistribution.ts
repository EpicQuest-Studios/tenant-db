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
    const unitEntries = [...movementUnits(placements).entries()].sort(([a], [b]) => a.localeCompare(b));
    const created = this.now();
    const batchIds: string[] = [];
    const batches: ShardMovementBatch[] = [];
    const targets = eligible.filter((id) => !drain.has(id)).sort();
    if (targets.length === 0) throw blocked("no eligible non-draining target instances");
    const targetSet = new Set<InstanceId>(targets);
    type Unit = { readonly key: string; readonly group: PlacementRecord[]; readonly source: InstanceId };
    const units: Unit[] = [];
    for (const [key, group] of unitEntries) {
      const first = group[0];
      if (first === undefined) continue;
      if (!group.every((placement) => placement.ownerInstanceId === first.ownerInstanceId)) throw blocked(`movement unit ${key} has inconsistent owners`, true);
      units.push({ key, group, source: first.ownerInstanceId });
    }
    // Weighted largest-remainder quotas. This is the reference minimal-movement policy:
    // keep the first quota units stable on each participating owner, donate only forced
    // units or units above quota, and fill only target deficits.
    const instanceRows = eligiblePage.items.filter((row) => targets.includes(row.instanceId));
    const weights = new Map<string, number>(targets.map((id) => [id, Math.max(1, Number(instanceRows.find((row) => row.instanceId === id)?.capacityWeight ?? 1))]));
    const totalWeight = targets.reduce((sum, id) => sum + (weights.get(id) ?? 1), 0);
    const raw = targets.map((id) => ({ id, exact: units.length * (weights.get(id) ?? 1) / totalWeight }));
    const quotas = new Map<string, number>(raw.map((row) => [row.id, Math.floor(row.exact)]));
    let remainder = units.length - [...quotas.values()].reduce((a, b) => a + b, 0);
    for (const row of raw.slice().sort((a, b) => (b.exact - Math.floor(b.exact)) - (a.exact - Math.floor(a.exact)) || a.id.localeCompare(b.id))) {
      if (remainder <= 0) break;
      quotas.set(row.id, (quotas.get(row.id) ?? 0) + 1);
      remainder -= 1;
    }
    const stableCounts = new Map<string, number>(targets.map((id) => [id, 0]));
    const donors: Unit[] = [];
    const bySource = new Map<InstanceId, Unit[]>();
    for (const unit of units) bySource.set(unit.source, [...(bySource.get(unit.source) ?? []), unit]);
    for (const [source, sourceUnits] of [...bySource.entries()].sort(([a], [b]) => a.localeCompare(b))) {
      sourceUnits.sort((a, b) => a.key.localeCompare(b.key));
      if (!targetSet.has(source)) { donors.push(...sourceUnits); continue; }
      const quota = quotas.get(source) ?? 0;
      const stable = sourceUnits.slice(0, quota);
      stableCounts.set(source, stable.length);
      donors.push(...sourceUnits.slice(stable.length));
    }
    const deficits = targets.map((id) => ({ id, deficit: Math.max(0, (quotas.get(id) ?? 0) - (stableCounts.get(id) ?? 0)) })).filter((row) => row.deficit > 0);
    const moves: Array<{ unit: Unit; target: InstanceId }> = [];
    for (const unit of donors.sort((a, b) => a.key.localeCompare(b.key))) {
      deficits.sort((a, b) => b.deficit - a.deficit || a.id.localeCompare(b.id));
      const receiver = deficits[0];
      if (receiver === undefined || receiver.deficit <= 0) break;
      if (receiver.id === unit.source) { stableCounts.set(unit.source, (stableCounts.get(unit.source) ?? 0) + 1); receiver.deficit -= 1; continue; }
      receiver.deficit -= 1;
      moves.push({ unit, target: receiver.id });
    }
    for (const move of moves) {
      const firstPlacement = move.unit.group[0];
      if (firstPlacement === undefined) continue;
      let assignment = assignments.find((row) => row.shardId === firstPlacement.shardId);
      if (assignment === undefined) {
        // Database placements are the serving authority; shard assignments are deterministic
        // redistribution intent and may not have been materialized for every virtual shard.
        // Materialize the missing intent row at the current owner before installing the barrier.
        assignment = await store.initializeShardAssignment({ namespaceId: input.namespaceId, shardId: firstPlacement.shardId, ownerInstanceId: move.unit.source, state: "active", generation: 1n, updatedAt: created, recordVersion: 1n } as ShardAssignment, `${idempotencyKey}:assignment:${firstPlacement.shardId}`);
        assignments.push(assignment);
      }
      if (assignment.activeBatchId !== undefined) continue;
      const batchId = this.id();
      batchIds.push(batchId);
      batches.push({
        batchId, planId: idempotencyKey, firstShardId: firstPlacement.shardId, shardCount: firstPlacement.physicalShardIndex === undefined ? 1 : namespace.queryPhysicalShardGroupSize,
        sourceInstanceId: move.unit.source, targetInstanceId: move.target, assignmentGeneration: assignment.generation, state: "planned",
        items: move.unit.group.map((placement) => ({ databaseId: placement.databaseId, state: "planned", directProvisioned: false })), createdAt: created, updatedAt: created, recordVersion: 1n,
      } as ShardMovementBatch);
    }
    const planId = this.id();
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
    const placement = { ...record, ownerInstanceId: assignment.targetInstanceId, activationBarrierBatchId: batch.batchId, state: "inactive", recordVersion: 1n, updatedAt: created } as PlacementRecord;
    const result = await store.createDirectProvisionedPlacement(placement, idempotencyKey);
    return result.placement;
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
    const schemaUnitId = `sqlite-shard/${databaseId}` as never;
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
