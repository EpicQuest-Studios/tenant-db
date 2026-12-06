import {
  assertOperationCanStart,
  normalizePageRequest,
  type CallOptions,
  type Page,
  type PageRequest,
} from "../core/call-options.js";
import type { JsonObject } from "../core/canonical-json.js";
import { TenantDbError } from "../core/errors.js";
import type { EmbeddedRegistryIdempotencyEntry, EmbeddedRegistryPersistence, EmbeddedRegistryTable, EmbeddedRegistryTransaction } from "../core/embedded-registry.js";
import type {
  DatabaseId,
  VirtualShardId,
} from "../core/ids.js";
import {
  artifactRecordCodec,
  movementRecordCodec,
  placementNamespaceCodec,
  placementRecordCodec,
  physicalShardRecordCodec,
  redistributionPlanCodec,
  shardAssignmentCodec,
  shardMovementBatchCodec,
  type ArtifactRecord,
  type MovementRecord,
  type PhysicalShardRecord,
  type PlacementNamespace,
  type PlacementRecord,
  type RedistributionPlan,
  type ShardAssignment,
  type ShardMovementBatch,
  type ShardMovementBatchItem,
} from "../core/records.js";
import type {
  MovementCommitRequest,
  MovementCommitResult,
  OwnershipStore,
  SerializableFilter,
  ShardBatchCommitRequest,
  ShardBatchCommitResult,
  StoreTransition,
} from "../core/ports.js";
import { epochMillisecondsToTimestamp, type UtcTimestamp } from "../core/timestamps.js";

type VersionedRecord = { readonly recordVersion: bigint; readonly updatedAt?: UtcTimestamp; readonly state?: string };

type CodecLike<T> = {
  serialize(record: T): JsonObject;
  deserialize(document: unknown): T;
};

function nowTimestamp(): UtcTimestamp {
  return epochMillisecondsToTimestamp(Date.now());
}

function registryConflict(op: string, message: string, recordVersion?: bigint): TenantDbError {
  return new TenantDbError("REGISTRY_CONFLICT", {
    op,
    backend: "registry",
    retryable: false,
    message,
    ...(recordVersion === undefined ? {} : { recordVersion }),
  });
}

function registryNotFound(op: string): TenantDbError {
  return new TenantDbError("OWNER_NOT_FOUND", {
    op,
    backend: "registry",
    retryable: false,
    message: "ownership record was not found",
  });
}

function cloneWithCodec<T>(codec: CodecLike<T>, record: T): T {
  return codec.deserialize(codec.serialize(record));
}

const BIGINT_PATCH_FIELDS = new Set(["ownerEpoch", "placementGeneration", "writeFenceSequence", "generation", "assignmentGeneration", "bytesCopied"]);
function materializePatchValue(current: unknown, value: unknown, key?: string): unknown {
  if (typeof current === "bigint" || (key !== undefined && BIGINT_PATCH_FIELDS.has(key) && typeof value === "string")) {
    if (typeof value !== "string" || !/^(?:0|-?[1-9]\d*)$/.test(value)) {
      throw new TypeError("bigint transition patch values must use canonical decimal strings");
    }
    return BigInt(value);
  }
  if (typeof current === "number") {
    if (typeof value !== "number" || !Number.isFinite(value)) {
      throw new TypeError("number transition patch values must be finite numbers");
    }
    return value;
  }
  return value;
}

function applyStoreTransition<T extends VersionedRecord>(
  codec: CodecLike<T>,
  record: T,
  transition: StoreTransition,
  op: string,
): T {
  if (transition.expectedState !== undefined && record.state !== transition.expectedState) {
    throw registryConflict(op, "ownership record state did not match the conditional transition", record.recordVersion);
  }
  const mutable: Record<string, unknown> = { ...(record as Record<string, unknown>) };
  if (transition.targetState !== undefined) {
    if (!("state" in mutable)) {
      throw registryConflict(op, "ownership record does not have a state field", record.recordVersion);
    }
    mutable.state = transition.targetState;
  }
  if (transition.patch !== undefined) {
    for (const [key, value] of Object.entries(transition.patch)) {
      if (key === "recordVersion" || key === "updatedAt") {
        throw registryConflict(op, "transition patch cannot write store-controlled fields", record.recordVersion);
      }
      if (value === null && key in mutable) {
        delete mutable[key];
      } else {
        mutable[key] = materializePatchValue(mutable[key], value, key);
      }
    }
  }
  if (transition.evidence !== undefined && "evidence" in mutable) {
    mutable.evidence = transition.evidence;
  }
  mutable.recordVersion = record.recordVersion + 1n;
  if ("updatedAt" in mutable) {
    mutable.updatedAt = nowTimestamp();
  }
  return cloneWithCodec(codec, mutable as T);
}

function cursorForOffset(offset: number): string {
  return Buffer.from(JSON.stringify({ v: 1, offset }), "utf8").toString("base64url");
}

function offsetForCursor(cursor: string | undefined): number {
  if (cursor === undefined) {
    return 0;
  }
  try {
    const decoded = JSON.parse(Buffer.from(cursor, "base64url").toString("utf8")) as { v?: unknown; offset?: unknown };
    if (decoded.v === 1 && Number.isSafeInteger(decoded.offset) && (decoded.offset as number) >= 0) {
      return decoded.offset as number;
    }
  } catch {
    // handled below
  }
  throw new TenantDbError("REGISTRY_CONFLICT", {
    op: "EmbeddedOwnershipStore.list",
    backend: "registry",
    retryable: false,
    message: "ownership list cursor is invalid",
  });
}

function stableString(value: unknown): string {
  if (typeof value === "bigint") {
    return value.toString(10).padStart(24, "0");
  }
  if (typeof value === "number") {
    return String(value).padStart(12, "0");
  }
  return String(value ?? "");
}

function filterAndPage<T extends Record<string, unknown>>(
  rows: readonly T[],
  filter: SerializableFilter,
  pageRequest: PageRequest,
  sortKeys: readonly string[],
): Page<T> {
  const normalized = normalizePageRequest(pageRequest);
  const filtered = rows.filter((row) => Object.entries(filter).every(([key, expected]) => {
    const actual = row[key];
    if (typeof actual === "bigint" && typeof expected === "string") {
      return actual.toString() === expected;
    }
    return actual === expected;
  }));
  filtered.sort((left, right) => {
    for (const key of sortKeys) {
      const cmp = stableString(left[key]).localeCompare(stableString(right[key]));
      if (cmp !== 0) {
        return cmp;
      }
    }
    return 0;
  });
  const start = offsetForCursor(normalized.cursor);
  const items = filtered.slice(start, start + normalized.limit);
  const nextOffset = start + items.length;
  return {
    items,
    ...(nextOffset < filtered.length ? { nextCursor: cursorForOffset(nextOffset) } : {}),
  };
}

export type { EmbeddedRegistryIdempotencyEntry } from "../core/embedded-registry.js";

export interface EmbeddedOwnershipStoreSeed {
  readonly namespaces?: readonly PlacementNamespace[];
  readonly shardAssignments?: readonly ShardAssignment[];
  readonly physicalShards?: readonly PhysicalShardRecord[];
  readonly placements?: readonly PlacementRecord[];
  readonly movements?: readonly MovementRecord[];
  readonly redistributionPlans?: readonly RedistributionPlan[];
  readonly shardMovementBatches?: readonly ShardMovementBatch[];
  readonly artifacts?: readonly ArtifactRecord[];
  readonly idempotency?: readonly EmbeddedRegistryIdempotencyEntry[];
  readonly persistence?: EmbeddedRegistryPersistence;
}

/**
 * Embedded/static OwnershipStore reference implementation for
 * standalone-single-process deployments. It is deliberately in-process: callers
 * that need crash persistence compose a durable registry adapter instead. All
 * conditional writes are synchronous after invocation validation, so a CAS is
 * not interleaved with another mutation in this process.
 */
export class EmbeddedOwnershipStore implements OwnershipStore {
  private readonly namespaces = new Map<string, PlacementNamespace>();
  private readonly shardAssignments = new Map<string, ShardAssignment>();
  private readonly physicalShards = new Map<string, PhysicalShardRecord>();
  private readonly placements = new Map<string, PlacementRecord>();
  private readonly movements = new Map<string, MovementRecord>();
  private readonly redistributionPlans = new Map<string, RedistributionPlan>();
  private readonly shardMovementBatches = new Map<string, ShardMovementBatch>();
  private readonly artifacts = new Map<string, ArtifactRecord>();
  private readonly idempotency = new Map<string, EmbeddedRegistryIdempotencyEntry>();
  private readonly persistence: EmbeddedRegistryPersistence | undefined;
  private activeRegistryTransaction: EmbeddedRegistryTransaction | undefined;

  constructor(seed: EmbeddedOwnershipStoreSeed = {}) {
    this.persistence = seed.persistence;
    this.loadSeed(seed);
    this.reloadFromRegistry();
  }

  private loadSeed(seed: EmbeddedOwnershipStoreSeed): void {
    this.namespaces.clear();
    this.shardAssignments.clear();
    this.physicalShards.clear();
    this.placements.clear();
    this.movements.clear();
    this.redistributionPlans.clear();
    this.shardMovementBatches.clear();
    this.artifacts.clear();
    this.idempotency.clear();
    for (const record of seed.namespaces ?? []) {
      this.namespaces.set(record.namespaceId, cloneWithCodec(placementNamespaceCodec, record));
    }
    for (const record of seed.shardAssignments ?? []) {
      this.shardAssignments.set(assignmentKey(record.namespaceId, record.shardId), cloneWithCodec(shardAssignmentCodec, record));
    }
    for (const record of seed.physicalShards ?? []) {
      this.physicalShards.set(physicalKey(record.namespaceId, record.physicalShardIndex), cloneWithCodec(physicalShardRecordCodec, record));
    }
    for (const record of seed.placements ?? []) {
      this.placements.set(record.databaseId, cloneWithCodec(placementRecordCodec, record));
    }
    for (const record of seed.movements ?? []) {
      this.movements.set(record.movementId, cloneWithCodec(movementRecordCodec, record));
    }
    for (const record of seed.redistributionPlans ?? []) {
      this.redistributionPlans.set(record.planId, cloneWithCodec(redistributionPlanCodec, record));
    }
    for (const record of seed.artifacts ?? []) {
      this.artifacts.set(record.artifactId, cloneWithCodec(artifactRecordCodec, record));
    }
    for (const record of seed.shardMovementBatches ?? []) {
      this.shardMovementBatches.set(record.batchId, cloneWithCodec(shardMovementBatchCodec, record));
    }
    for (const entry of seed.idempotency ?? []) this.idempotency.set(idempotencyMapKey(entry.scope, entry.idempotencyKey), { ...entry });
  }

  private decodeRows<T>(table: EmbeddedRegistryTable, codec: CodecLike<T>, transaction?: EmbeddedRegistryTransaction): T[] {
    const rows = transaction === undefined ? this.persistence!.readTable(table) : transaction.listRecords(table);
    return rows.map((document) => codec.deserialize(document));
  }

  private reloadFromRegistry(transaction?: EmbeddedRegistryTransaction): void {
    if (this.persistence === undefined) return;
    const idempotency = (transaction === undefined ? this.persistence.readIdempotency() : transaction.listIdempotency())
      .filter((entry) => ["placement_namespaces", "shard_assignments", "physical_shards", "placements", "movements", "redistribution_plans", "shard_movement_batches"].includes(entry.recordTable));
    this.loadSeed({
      namespaces: this.decodeRows("placement_namespaces", placementNamespaceCodec, transaction),
      shardAssignments: this.decodeRows("shard_assignments", shardAssignmentCodec, transaction),
      physicalShards: this.decodeRows("physical_shards", physicalShardRecordCodec, transaction),
      placements: this.decodeRows("placements", placementRecordCodec, transaction),
      movements: this.decodeRows("movements", movementRecordCodec, transaction),
      redistributionPlans: this.decodeRows("redistribution_plans", redistributionPlanCodec, transaction),
      shardMovementBatches: this.decodeRows("shard_movement_batches", shardMovementBatchCodec, transaction),
      artifacts: this.decodeRows("artifact_records", artifactRecordCodec, transaction),
      idempotency,
    });
  }

  private refreshFromRegistry(): void {
    if (this.persistence !== undefined && this.activeRegistryTransaction === undefined) this.reloadFromRegistry();
  }

  private writeTransaction<T>(callback: () => T): T {
    if (this.persistence === undefined || this.activeRegistryTransaction !== undefined) return callback();
    return this.persistence.transaction((transaction) => {
      this.activeRegistryTransaction = transaction;
      try {
        this.reloadFromRegistry(transaction);
        return callback();
      } finally {
        this.activeRegistryTransaction = undefined;
      }
    });
  }

  private insertPersistedRecord<T>(table: EmbeddedRegistryTable, key: string, codec: CodecLike<T>, record: T): void {
    this.activeRegistryTransaction?.insertRecord(table, key, codec.serialize(record));
  }

  private updatePersistedRecordCas<T>(table: EmbeddedRegistryTable, key: string, expectedRecordVersion: bigint, codec: CodecLike<T>, record: T, op: string): void {
    const transaction = this.activeRegistryTransaction;
    if (transaction === undefined) return;
    if (!transaction.updateRecordCas(table, key, expectedRecordVersion, codec.serialize(record))) {
      throw registryConflict(op, "ownership record version did not match the durable row CAS", expectedRecordVersion);
    }
  }

  snapshot(): EmbeddedOwnershipStoreSeed {
    return {
      namespaces: [...this.namespaces.values()].map((record) => cloneWithCodec(placementNamespaceCodec, record)),
      shardAssignments: [...this.shardAssignments.values()].map((record) => cloneWithCodec(shardAssignmentCodec, record)),
      physicalShards: [...this.physicalShards.values()].map((record) => cloneWithCodec(physicalShardRecordCodec, record)),
      placements: [...this.placements.values()].map((record) => cloneWithCodec(placementRecordCodec, record)),
      movements: [...this.movements.values()].map((record) => cloneWithCodec(movementRecordCodec, record)),
      redistributionPlans: [...this.redistributionPlans.values()].map((record) => cloneWithCodec(redistributionPlanCodec, record)),
      shardMovementBatches: [...this.shardMovementBatches.values()].map((record) => cloneWithCodec(shardMovementBatchCodec, record)),
      artifacts: [...this.artifacts.values()].map((record) => cloneWithCodec(artifactRecordCodec, record)),
      idempotency: [...this.idempotency.values()].map((entry) => ({ ...entry })).sort((left, right) => `${left.scope}\0${left.idempotencyKey}`.localeCompare(`${right.scope}\0${right.idempotencyKey}`)),
    };
  }

  async getPlacementNamespace(namespaceId: string, options?: CallOptions): Promise<PlacementNamespace> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.getPlacementNamespace");
    this.refreshFromRegistry();
    const record = this.namespaces.get(namespaceId);
    if (record === undefined) throw registryNotFound("EmbeddedOwnershipStore.getPlacementNamespace");
    return cloneWithCodec(placementNamespaceCodec, record);
  }

  async createPlacementNamespace(record: PlacementNamespace, idempotencyKey: string, options?: CallOptions): Promise<PlacementNamespace> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.createPlacementNamespace");
    const validated = cloneWithCodec(placementNamespaceCodec, record);
    return this.createIdempotent(`placement-namespace:${validated.namespaceId}`, idempotencyKey, "placement_namespaces", validated.namespaceId, () => {
      if (this.namespaces.has(validated.namespaceId)) {
        throw registryConflict("EmbeddedOwnershipStore.createPlacementNamespace", "placement namespace already exists", validated.recordVersion);
      }
      this.namespaces.set(validated.namespaceId, validated);
      this.insertPersistedRecord("placement_namespaces", validated.namespaceId, placementNamespaceCodec, validated);
      return validated;
    }, (key) => this.namespaces.get(key));
  }

  async getShardAssignment(namespaceId: string, shardId: VirtualShardId, options?: CallOptions): Promise<ShardAssignment> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.getShardAssignment");
    this.refreshFromRegistry();
    const record = this.shardAssignments.get(assignmentKey(namespaceId, shardId));
    if (record === undefined) throw registryNotFound("EmbeddedOwnershipStore.getShardAssignment");
    return cloneWithCodec(shardAssignmentCodec, record);
  }

  async initializeShardAssignment(record: ShardAssignment, idempotencyKey: string, options?: CallOptions): Promise<ShardAssignment> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.initializeShardAssignment");
    const validated = cloneWithCodec(shardAssignmentCodec, record);
    const key = assignmentKey(validated.namespaceId, validated.shardId);
    return this.createIdempotent(`shard-assignment:${validated.namespaceId}`, idempotencyKey, "shard_assignments", key, () => {
      if (this.shardAssignments.has(key)) {
        throw registryConflict("EmbeddedOwnershipStore.initializeShardAssignment", "shard assignment already exists", validated.recordVersion);
      }
      this.shardAssignments.set(key, validated);
      this.insertPersistedRecord("shard_assignments", key, shardAssignmentCodec, validated);
      return validated;
    }, (storedKey) => this.shardAssignments.get(storedKey));
  }

  async compareAndSwapShardAssignment(namespaceId: string, shardId: VirtualShardId, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<ShardAssignment> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.compareAndSwapShardAssignment");
    const key = assignmentKey(namespaceId, shardId);
    return this.casMap(this.shardAssignments, key, expectedRecordVersion, transition, shardAssignmentCodec, "EmbeddedOwnershipStore.compareAndSwapShardAssignment");
  }

  async listShardAssignments(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<ShardAssignment>> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.listShardAssignments");
    this.refreshFromRegistry();
    return filterAndPage([...this.shardAssignments.values()].map((r) => cloneWithCodec(shardAssignmentCodec, r) as unknown as Record<string, unknown>), filter, pageRequest, ["namespaceId", "shardId"]) as unknown as Page<ShardAssignment>;
  }

  async getPhysicalShard(namespaceId: string, physicalShardIndex: number, options?: CallOptions): Promise<PhysicalShardRecord> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.getPhysicalShard");
    this.refreshFromRegistry();
    const record = this.physicalShards.get(physicalKey(namespaceId, physicalShardIndex));
    if (record === undefined) throw registryNotFound("EmbeddedOwnershipStore.getPhysicalShard");
    return cloneWithCodec(physicalShardRecordCodec, record);
  }

  async createPhysicalShard(record: PhysicalShardRecord, idempotencyKey: string, options?: CallOptions): Promise<PhysicalShardRecord> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.createPhysicalShard");
    const validated = cloneWithCodec(physicalShardRecordCodec, record);
    const key = physicalKey(validated.namespaceId, validated.physicalShardIndex);
    return this.createIdempotent(`physical-shard:${validated.namespaceId}`, idempotencyKey, "physical_shards", key, () => {
      if (this.physicalShards.has(key)) {
        throw registryConflict("EmbeddedOwnershipStore.createPhysicalShard", "physical shard already exists", validated.recordVersion);
      }
      this.physicalShards.set(key, validated);
      this.insertPersistedRecord("physical_shards", key, physicalShardRecordCodec, validated);
      return validated;
    }, (storedKey) => this.physicalShards.get(storedKey));
  }

  async compareAndSwapPhysicalShard(namespaceId: string, physicalShardIndex: number, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<PhysicalShardRecord> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.compareAndSwapPhysicalShard");
    const key = physicalKey(namespaceId, physicalShardIndex);
    return this.casMap(this.physicalShards, key, expectedRecordVersion, transition, physicalShardRecordCodec, "EmbeddedOwnershipStore.compareAndSwapPhysicalShard");
  }

  async listPhysicalShards(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<PhysicalShardRecord>> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.listPhysicalShards");
    this.refreshFromRegistry();
    return filterAndPage([...this.physicalShards.values()].map((r) => cloneWithCodec(physicalShardRecordCodec, r) as unknown as Record<string, unknown>), filter, pageRequest, ["namespaceId", "physicalShardIndex"]) as unknown as Page<PhysicalShardRecord>;
  }

  async getPlacement(databaseId: DatabaseId, options?: CallOptions): Promise<PlacementRecord> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.getPlacement");
    this.refreshFromRegistry();
    const record = this.placements.get(databaseId);
    if (record === undefined) throw registryNotFound("EmbeddedOwnershipStore.getPlacement");
    return cloneWithCodec(placementRecordCodec, record);
  }

  async createPlacement(record: PlacementRecord, idempotencyKey: string, options?: CallOptions): Promise<PlacementRecord> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.createPlacement");
    const validated = cloneWithCodec(placementRecordCodec, record);
    return this.createIdempotent(`placement:${validated.databaseId}`, idempotencyKey, "placements", validated.databaseId, () => {
      if (this.placements.has(validated.databaseId)) {
        throw registryConflict("EmbeddedOwnershipStore.createPlacement", "placement already exists", validated.recordVersion);
      }
      this.placements.set(validated.databaseId, validated);
      this.insertPersistedRecord("placements", validated.databaseId, placementRecordCodec, validated);
      return validated;
    }, (key) => this.placements.get(key as typeof validated.databaseId));
  }

  async compareAndSwapPlacement(databaseId: DatabaseId, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<PlacementRecord> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.compareAndSwapPlacement");
    return this.casMap(this.placements, databaseId, expectedRecordVersion, transition, placementRecordCodec, "EmbeddedOwnershipStore.compareAndSwapPlacement");
  }

  async resolvePlacement(databaseId: DatabaseId, options?: CallOptions): Promise<PlacementRecord> {
    return this.getPlacement(databaseId, options);
  }

  async listPlacements(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<PlacementRecord>> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.listPlacements");
    this.refreshFromRegistry();
    return filterAndPage([...this.placements.values()].map((r) => cloneWithCodec(placementRecordCodec, r) as unknown as Record<string, unknown>), filter, pageRequest, ["databaseId"]) as unknown as Page<PlacementRecord>;
  }

  async createMovement(record: MovementRecord, idempotencyKey: string, options?: CallOptions): Promise<MovementRecord> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.createMovement");
    const validated = cloneWithCodec(movementRecordCodec, record);
    return this.createIdempotent(`movement:${validated.databaseId}`, idempotencyKey, "movements", validated.movementId, () => {
      if (this.movements.has(validated.movementId)) {
        throw registryConflict("EmbeddedOwnershipStore.createMovement", "movement already exists", validated.recordVersion);
      }
      this.movements.set(validated.movementId, validated);
      this.insertPersistedRecord("movements", validated.movementId, movementRecordCodec, validated);
      return validated;
    }, (key) => this.movements.get(key));
  }

  async getMovement(movementId: string, options?: CallOptions): Promise<MovementRecord> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.getMovement");
    this.refreshFromRegistry();
    const record = this.movements.get(movementId);
    if (record === undefined) throw registryNotFound("EmbeddedOwnershipStore.getMovement");
    return cloneWithCodec(movementRecordCodec, record);
  }

  async compareAndSwapMovement(movementId: string, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<MovementRecord> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.compareAndSwapMovement");
    return this.casMap(this.movements, movementId, expectedRecordVersion, transition, movementRecordCodec, "EmbeddedOwnershipStore.compareAndSwapMovement");
  }

  async listMovements(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<MovementRecord>> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.listMovements");
    this.refreshFromRegistry();
    return filterAndPage([...this.movements.values()].map((r) => cloneWithCodec(movementRecordCodec, r) as unknown as Record<string, unknown>), filter, pageRequest, ["movementId"]) as unknown as Page<MovementRecord>;
  }

  async createRedistributionPlan(record: RedistributionPlan, idempotencyKey: string, options?: CallOptions): Promise<RedistributionPlan> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.createRedistributionPlan");
    const validated = cloneWithCodec(redistributionPlanCodec, record);
    return this.createIdempotent(`redistribution-plan:${validated.namespaceId}`, idempotencyKey, "redistribution_plans", validated.planId, () => {
      if (this.redistributionPlans.has(validated.planId)) {
        throw registryConflict("EmbeddedOwnershipStore.createRedistributionPlan", "redistribution plan already exists", validated.recordVersion);
      }
      this.redistributionPlans.set(validated.planId, validated);
      this.insertPersistedRecord("redistribution_plans", validated.planId, redistributionPlanCodec, validated);
      return validated;
    }, (key) => this.redistributionPlans.get(key));
  }

  async getRedistributionPlan(planId: string, options?: CallOptions): Promise<RedistributionPlan> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.getRedistributionPlan");
    this.refreshFromRegistry();
    const record = this.redistributionPlans.get(planId);
    if (record === undefined) throw registryNotFound("EmbeddedOwnershipStore.getRedistributionPlan");
    return cloneWithCodec(redistributionPlanCodec, record);
  }

  async listRedistributionPlans(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<RedistributionPlan>> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.listRedistributionPlans");
    this.refreshFromRegistry();
    return filterAndPage([...this.redistributionPlans.values()].map((r) => cloneWithCodec(redistributionPlanCodec, r) as unknown as Record<string, unknown>), filter, pageRequest, ["planId"]) as unknown as Page<RedistributionPlan>;
  }

  async compareAndSwapRedistributionPlan(planId: string, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<RedistributionPlan> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.compareAndSwapRedistributionPlan");
    return this.casMap(this.redistributionPlans, planId, expectedRecordVersion, transition, redistributionPlanCodec, "EmbeddedOwnershipStore.compareAndSwapRedistributionPlan");
  }

  async createShardMovementBatch(record: ShardMovementBatch, idempotencyKey: string, options?: CallOptions): Promise<ShardMovementBatch> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.createShardMovementBatch");
    const validated = cloneWithCodec(shardMovementBatchCodec, record);
    return this.createIdempotent(`shard-movement-batch:${validated.planId}`, idempotencyKey, "shard_movement_batches", validated.batchId, () => {
      if (this.shardMovementBatches.has(validated.batchId)) {
        throw registryConflict("EmbeddedOwnershipStore.createShardMovementBatch", "shard movement batch already exists", validated.recordVersion);
      }
      this.shardMovementBatches.set(validated.batchId, validated);
      this.insertPersistedRecord("shard_movement_batches", validated.batchId, shardMovementBatchCodec, validated);
      return validated;
    }, (key) => this.shardMovementBatches.get(key));
  }

  async getShardMovementBatch(batchId: string, options?: CallOptions): Promise<ShardMovementBatch> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.getShardMovementBatch");
    this.refreshFromRegistry();
    const record = this.shardMovementBatches.get(batchId);
    if (record === undefined) throw registryNotFound("EmbeddedOwnershipStore.getShardMovementBatch");
    return cloneWithCodec(shardMovementBatchCodec, record);
  }

  async listShardMovementBatches(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<ShardMovementBatch>> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.listShardMovementBatches");
    this.refreshFromRegistry();
    return filterAndPage([...this.shardMovementBatches.values()].map((r) => cloneWithCodec(shardMovementBatchCodec, r) as unknown as Record<string, unknown>), filter, pageRequest, ["batchId"]) as unknown as Page<ShardMovementBatch>;
  }

  async compareAndSwapShardMovementBatch(batchId: string, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<ShardMovementBatch> {
    assertOperationCanStart(options, "EmbeddedOwnershipStore.compareAndSwapShardMovementBatch");
    return this.casMap(this.shardMovementBatches, batchId, expectedRecordVersion, transition, shardMovementBatchCodec, "EmbeddedOwnershipStore.compareAndSwapShardMovementBatch");
  }

  private artifactRecordForCommit(artifactId: string): ArtifactRecord | undefined {
    const document = this.activeRegistryTransaction?.readRecord("artifact_records", artifactId);
    if (document !== undefined) return artifactRecordCodec.deserialize(document);
    if (this.persistence !== undefined) {
      const row = this.persistence.readTable("artifact_records").find((candidate) => candidate.artifactId === artifactId);
      if (row !== undefined) return artifactRecordCodec.deserialize(row);
    }
    const memory = this.artifacts.get(artifactId);
    return memory === undefined ? undefined : cloneWithCodec(artifactRecordCodec, memory);
  }

  async commitMovement(commitRequest: MovementCommitRequest, options?: CallOptions): Promise<MovementCommitResult> {
    const op = "EmbeddedOwnershipStore.commitMovement";
    assertOperationCanStart(options, op);
    return this.writeTransaction(() => {
      const movement = this.movements.get(commitRequest.movementId);
      if (movement === undefined) throw registryNotFound(op);
      const placement = this.placements.get(movement.databaseId);
      if (placement === undefined) throw registryNotFound(op);
      if (movement.state === "completed") {
        if (commitRequest.finalArtifactId !== undefined && commitRequest.finalArtifactId !== movement.finalArtifactId
            || commitRequest.schemaFreezeId !== undefined && commitRequest.schemaFreezeId !== movement.schemaFreezeId
            || commitRequest.writeFenceId !== undefined && commitRequest.writeFenceId !== movement.writeFenceId
            || commitRequest.targetDataReadiness !== placement.dataReadiness
            || commitRequest.targetState !== placement.state) {
          throw registryConflict(op, "completed movement retry does not match the original terminal commit evidence", movement.recordVersion);
        }
        if (commitRequest.finalManifestSha256 !== undefined && typeof movement.evidence?.finalArtifactSha256 === "string" && commitRequest.finalManifestSha256 !== movement.evidence.finalArtifactSha256) {
          throw registryConflict(op, "completed movement retry manifest digest does not match terminal evidence", movement.recordVersion);
        }
        if (placement.ownerInstanceId === movement.targetInstanceId && placement.ownerEpoch > movement.sourceOwnerEpoch) {
          return { movement: cloneWithCodec(movementRecordCodec, movement), placement: cloneWithCodec(placementRecordCodec, placement), terminal: true, committedAt: movement.updatedAt };
        }
        throw registryConflict(op, "completed movement does not match placement authority", placement.recordVersion);
      }
      if (movement.recordVersion !== commitRequest.expectedMovementRecordVersion
          || placement.recordVersion !== commitRequest.expectedPlacementRecordVersion
          || movement.state !== "switching") {
        throw registryConflict(op, "movement commit preconditions were not met", movement.recordVersion);
      }
      if (placement.ownerInstanceId !== movement.sourceInstanceId || placement.ownerEpoch !== movement.sourceOwnerEpoch
          || placement.targetInstanceId !== movement.targetInstanceId || placement.activeMovementId !== movement.movementId) {
        throw registryConflict(op, "movement no longer owns the placement switch precondition", placement.recordVersion);
      }
      if (commitRequest.targetState !== "active") {
        throw new TenantDbError("MOVEMENT_BLOCKED", { op, backend: "registry", retryable: false, message: "movement commit target state must be active" });
      }
      if (!["quiesced", "moving-in", "restoring"].includes(placement.state)) {
        throw new TenantDbError("MOVEMENT_BLOCKED", { op, backend: "registry", retryable: false, message: "source placement is not durably quiesced for commit" });
      }
      if (movement.schemaFreezeId === undefined || placement.schemaFreezeId !== movement.schemaFreezeId || commitRequest.schemaFreezeId !== movement.schemaFreezeId) {
        throw registryConflict(op, "durable schema freeze evidence is missing or mismatched", movement.recordVersion);
      }
      if (movement.kind !== "restore-failover") {
        if (movement.writeFenceId === undefined || placement.writeFenceId !== movement.writeFenceId || commitRequest.writeFenceId !== movement.writeFenceId) {
          throw registryConflict(op, "durable write fence evidence is missing or mismatched", movement.recordVersion);
        }
        if (placement.writeFenceSequence === undefined || commitRequest.writeFenceSequence !== placement.writeFenceSequence) {
          throw registryConflict(op, "durable write fence sequence evidence is missing or mismatched", movement.recordVersion);
        }
      }
      if (movement.kind === "same-storage-handoff") {
        if (commitRequest.targetDataReadiness !== "handoff-closed") {
          throw new TenantDbError("MOVEMENT_BLOCKED", { op, backend: "registry", retryable: false, message: "same-storage handoff requires handoff-closed readiness" });
        }
        const close = (commitRequest.handoffCloseEvidence ?? movement.evidence?.verifiedClose) as JsonObject | undefined;
        if (close?.closeVerified !== true && close?.outcome !== "verified-closed" && close?.verifiedClose !== true) {
          throw new TenantDbError("MOVEMENT_BLOCKED", { op, backend: "registry", retryable: false, message: "same-storage handoff requires verified-close evidence before commit" });
        }
      } else {
        if (movement.kind === "restore-failover" ? commitRequest.targetDataReadiness !== "restore-verified" : commitRequest.targetDataReadiness !== "copy-verified" && commitRequest.targetDataReadiness !== "restore-verified") {
          throw new TenantDbError("MOVEMENT_BLOCKED", { op, backend: "registry", retryable: false, message: movement.kind === "restore-failover" ? "restore failover requires restore-verified readiness" : "copy movement requires copy-verified or restore-verified readiness" });
        }
        const finalArtifactId = commitRequest.finalArtifactId ?? movement.finalArtifactId;
        if (finalArtifactId === undefined || finalArtifactId !== movement.finalArtifactId || finalArtifactId === movement.prefetchArtifactId) {
          throw new TenantDbError("TRANSFER_FAILED", { op, backend: "registry", retryable: false, message: "prefetch, missing, or inconsistent artifacts can never satisfy movement commit" });
        }
        if (movement.kind !== "restore-failover" && (movement.evidence?.finalArtifactCompletePostFreeze !== true || movement.evidence?.targetVerificationComplete !== true)) {
          throw new TenantDbError("TRANSFER_FAILED", { op, backend: "registry", retryable: false, message: "post-freeze artifact and target verification evidence must precede commit" });
        }
        if (movement.kind === "restore-failover" && movement.evidence?.targetVerificationComplete !== true) {
          throw new TenantDbError("TRANSFER_FAILED", { op, backend: "registry", retryable: false, message: "restored target verification evidence must precede failover commit" });
        }
        const artifact = this.artifactRecordForCommit(finalArtifactId);
        if (artifact === undefined) {
          throw new TenantDbError("TRANSFER_FAILED", { op, backend: "registry", retryable: false, message: "final movement artifact is not cataloged" });
        }
        if (artifact.purpose === "movement-prefetch") {
          throw new TenantDbError("TRANSFER_FAILED", { op, backend: "registry", retryable: false, message: "prefetch artifacts are non-authoritative and can never activate a target" });
        }
        if (movement.kind === "restore-failover") {
          if (!["backup", "archive", "movement-final"].includes(artifact.purpose)) {
            throw new TenantDbError("TRANSFER_FAILED", { op, backend: "registry", retryable: false, message: "restore failover artifact purpose is not restorable backup/archive/final lineage" });
          }
        } else if (artifact.purpose !== "movement-final") {
          throw new TenantDbError("TRANSFER_FAILED", { op, backend: "registry", retryable: false, message: "commit artifact is not a movement-final artifact" });
        }
        if (artifact.state !== "available") {
          throw new TenantDbError("MOVEMENT_BLOCKED", { op, backend: "registry", retryable: false, message: "final movement artifact is not validated and available" });
        }
        if (artifact.databaseId !== movement.databaseId) {
          throw new TenantDbError("MOVEMENT_BLOCKED", { op, backend: "registry", retryable: false, message: "final artifact database lineage does not match movement" });
        }
        const expectedManifest = commitRequest.finalManifestSha256 ?? (typeof movement.evidence?.finalArtifactSha256 === "string" ? movement.evidence.finalArtifactSha256 : undefined);
        if (expectedManifest === undefined || artifact.manifestSha256 !== expectedManifest) {
          throw new TenantDbError("MOVEMENT_BLOCKED", { op, backend: "registry", retryable: false, message: "final artifact manifest digest does not match catalog evidence" });
        }
        const metadata = artifact.locator.metadata ?? {};
        const catalogCoverage = artifact.coverage ?? metadata.coverage;
        if (movement.kind === "restore-failover") {
          if (!["consistent-snapshot", "archive-point", "complete-post-freeze"].includes(String(catalogCoverage ?? ""))) {
            throw new TenantDbError("TRANSFER_FAILED", { op, backend: "registry", retryable: false, message: "restore failover artifact coverage is not a validated restorable consistency point" });
          }
          const rpo = movement.evidence?.rpoEvidence as JsonObject | undefined;
          if (rpo?.artifactId !== artifact.artifactId || rpo.accepted !== true || typeof rpo.acceptedRpo !== "object" || rpo.acceptedRpo === null) {
            throw new TenantDbError("MOVEMENT_BLOCKED", { op, backend: "registry", retryable: false, message: "restore failover lacks explicit accepted-RPO lineage evidence for the final artifact" });
          }
          if (artifact.purpose === "movement-final" && metadata.movementId !== undefined && metadata.movementId !== movement.movementId) {
            throw new TenantDbError("MOVEMENT_BLOCKED", { op, backend: "registry", retryable: false, message: "restore failover movement-final artifact lineage belongs to another movement" });
          }
        } else if (catalogCoverage !== "complete-post-freeze" || metadata.movementId !== movement.movementId || metadata.writeFenceId !== movement.writeFenceId) {
          throw new TenantDbError("MOVEMENT_BLOCKED", { op, backend: "registry", retryable: false, message: "final artifact catalog evidence is not complete-post-freeze lineage for this movement and fence" });
        }
      }
      const committedAt = nowTimestamp();
      const nextMovement = cloneWithCodec(movementRecordCodec, {
        ...movement,
        state: "completed",
        finalArtifactId: commitRequest.finalArtifactId ?? movement.finalArtifactId,
        updatedAt: committedAt,
        recordVersion: movement.recordVersion + 1n,
      } as MovementRecord);
      const patch: Record<string, unknown> = {
        ...placement,
        ownerInstanceId: movement.targetInstanceId,
        ownerEpoch: placement.ownerEpoch + 1n,
        placementGeneration: (placement.placementGeneration ?? placement.ownerEpoch) + 1n,
        state: commitRequest.targetState,
        dataReadiness: commitRequest.targetDataReadiness,
        updatedAt: committedAt,
        recordVersion: placement.recordVersion + 1n,
      };
      delete patch.targetInstanceId;
      delete patch.activeMovementId;
      delete patch.writeFenceId;
      delete patch.writeFenceSequence;
      delete patch.schemaFreezeId;
      delete patch.activationBarrierBatchId;
      const nextPlacement = cloneWithCodec(placementRecordCodec, patch as unknown as PlacementRecord);
      this.updatePersistedRecordCas("movements", nextMovement.movementId, commitRequest.expectedMovementRecordVersion, movementRecordCodec, nextMovement, op);
      this.updatePersistedRecordCas("placements", nextPlacement.databaseId, commitRequest.expectedPlacementRecordVersion, placementRecordCodec, nextPlacement, op);
      this.movements.set(nextMovement.movementId, nextMovement);
      this.placements.set(nextPlacement.databaseId, nextPlacement);
      return { movement: nextMovement, placement: nextPlacement, terminal: true, committedAt };
    });
  }

  async commitShardBatch(batchCommitRequest: ShardBatchCommitRequest, options?: CallOptions): Promise<ShardBatchCommitResult> {
    const op = "EmbeddedOwnershipStore.commitShardBatch";
    assertOperationCanStart(options, op);
    return this.writeTransaction(() => {
      const batch = this.shardMovementBatches.get(batchCommitRequest.batchId);
      if (batch === undefined) throw registryNotFound(op);
      const plan = this.redistributionPlans.get(batch.planId);
      if (plan === undefined) throw registryConflict(op, "shard batch plan is missing", batch.recordVersion);
      const namespaceId = plan.namespaceId;
      if (batch.state === "committed") {
        const first = this.shardAssignments.get(assignmentKey(namespaceId, batch.firstShardId));
        if (first !== undefined) return { batch: cloneWithCodec(shardMovementBatchCodec, batch), assignment: cloneWithCodec(shardAssignmentCodec, first), committedAt: batch.updatedAt };
      }
      if (batch.recordVersion !== batchCommitRequest.expectedBatchRecordVersion || batch.state !== "completing") {
        throw registryConflict(op, "shard batch commit requires the exact completing batch version", batch.recordVersion);
      }
      const itemsMatch = batch.items.length === batchCommitRequest.completedItems.length && batch.items.every((item, index) => {
        const supplied = batchCommitRequest.completedItems[index] as Partial<ShardMovementBatchItem> | undefined;
        return supplied?.databaseId === item.databaseId && supplied?.state === item.state && supplied?.directProvisioned === item.directProvisioned && supplied?.movementId === item.movementId;
      });
      if (!itemsMatch) {
        throw registryConflict(op, "shard batch commit items do not match durable completing evidence", batch.recordVersion);
      }
      for (const item of batch.items) {
        if (item.state !== "completed") {
          throw new TenantDbError("MOVEMENT_BLOCKED", { op, backend: "registry", retryable: true, message: "shard batch cannot commit before every movement item completes" });
        }
        const placement = this.placements.get(item.databaseId);
        if (item.directProvisioned) {
          if (placement === undefined || placement.ownerInstanceId !== batch.targetInstanceId || placement.activationBarrierBatchId !== batch.batchId || !["inactive", "provisioning"].includes(placement.state)) {
            throw new TenantDbError("MOVEMENT_BLOCKED", { op, backend: "registry", retryable: false, message: "direct-provisioned placement state or activation barrier does not match the batch" });
          }
        } else {
          if (item.movementId === undefined) {
            throw new TenantDbError("MOVEMENT_BLOCKED", { op, backend: "registry", retryable: false, message: "copy batch item lacks its movement reference" });
          }
          const movement = this.movements.get(item.movementId);
          if (movement === undefined || movement.state !== "completed" || movement.databaseId !== item.databaseId || movement.targetInstanceId !== batch.targetInstanceId || movement.batchId !== batch.batchId) {
            throw new TenantDbError("MOVEMENT_BLOCKED", { op, backend: "registry", retryable: false, message: "referenced batch movement is not completed for this item and target" });
          }
        }
      }
      const assignments: ShardAssignment[] = [];
      for (let shard: number = batch.firstShardId; shard < batch.firstShardId + batch.shardCount; shard += 1) {
        const shardId = shard as VirtualShardId;
        const assignment = this.shardAssignments.get(assignmentKey(namespaceId, shardId));
        if (assignment === undefined || assignment.generation !== batch.assignmentGeneration || assignment.activeBatchId !== batch.batchId || assignment.targetInstanceId !== batch.targetInstanceId) {
          throw registryConflict(op, "shard assignment group no longer matches the batch commit precondition", assignment?.recordVersion);
        }
        assignments.push(assignment);
      }
      const firstAssignment = assignments[0];
      if (firstAssignment === undefined || firstAssignment.recordVersion !== batchCommitRequest.expectedAssignmentRecordVersion) {
        throw registryConflict(op, "first shard assignment version did not match", firstAssignment?.recordVersion);
      }
      const committedAt = nowTimestamp();
      const nextBatch = cloneWithCodec(shardMovementBatchCodec, { ...batch, state: "committed", updatedAt: committedAt, recordVersion: batch.recordVersion + 1n } as ShardMovementBatch);
      this.updatePersistedRecordCas("shard_movement_batches", nextBatch.batchId, batchCommitRequest.expectedBatchRecordVersion, shardMovementBatchCodec, nextBatch, op);
      let nextFirst: ShardAssignment | undefined;
      for (const assignment of assignments) {
        const patch: Record<string, unknown> = { ...assignment, ownerInstanceId: batch.targetInstanceId, state: "active", generation: assignment.generation + 1n, updatedAt: committedAt, recordVersion: assignment.recordVersion + 1n };
        delete patch.activeBatchId;
        delete patch.targetInstanceId;
        const nextAssignment = cloneWithCodec(shardAssignmentCodec, patch as unknown as ShardAssignment);
        this.updatePersistedRecordCas("shard_assignments", assignmentKey(namespaceId, nextAssignment.shardId), assignment.recordVersion, shardAssignmentCodec, nextAssignment, op);
        this.shardAssignments.set(assignmentKey(namespaceId, nextAssignment.shardId), nextAssignment);
        if (nextAssignment.shardId === batch.firstShardId) nextFirst = nextAssignment;
      }
      for (const item of batch.items) {
        if (!item.directProvisioned) continue;
        const placement = this.placements.get(item.databaseId)!;
        const patch: Record<string, unknown> = { ...placement, updatedAt: committedAt, recordVersion: placement.recordVersion + 1n };
        delete patch.activationBarrierBatchId;
        const nextPlacement = cloneWithCodec(placementRecordCodec, patch as unknown as PlacementRecord);
        this.updatePersistedRecordCas("placements", item.databaseId, placement.recordVersion, placementRecordCodec, nextPlacement, op);
        this.placements.set(item.databaseId, nextPlacement);
      }
      this.shardMovementBatches.set(nextBatch.batchId, nextBatch);
      if (nextFirst === undefined) throw registryNotFound(op);
      return { batch: nextBatch, assignment: nextFirst, committedAt };
    });
  }

  async createDirectProvisionedPlacement(record: PlacementRecord, idempotencyKey: string, options?: CallOptions): Promise<{ placement: PlacementRecord; batch: ShardMovementBatch }> {
    const op = "EmbeddedOwnershipStore.createDirectProvisionedPlacement";
    assertOperationCanStart(options, op);
    const validated = cloneWithCodec(placementRecordCodec, record);
    return this.writeTransaction(() => {
      const batchId = validated.activationBarrierBatchId;
      if (batchId === undefined) throw registryConflict(op, "direct-provisioned placement lacks its activation barrier batch");
      const batch = this.shardMovementBatches.get(batchId);
      if (batch === undefined) throw registryNotFound(op);
      if (!["planned", "executing"].includes(batch.state)) throw registryConflict(op, "direct provisioning requires a planned/executing shard batch", batch.recordVersion);
      if (validated.ownerInstanceId !== batch.targetInstanceId || validated.shardId < batch.firstShardId || validated.shardId >= batch.firstShardId + batch.shardCount) {
        throw registryConflict(op, "direct-provisioned placement does not belong to the batch target/range", batch.recordVersion);
      }
      if (!["inactive", "provisioning"].includes(validated.state) || validated.dataReadiness === "unknown") {
        throw registryConflict(op, "direct-provisioned placement must be inactive/provisioning with verified data readiness", validated.recordVersion);
      }
      const plan = this.redistributionPlans.get(batch.planId);
      if (plan === undefined) throw registryConflict(op, "shard batch plan is missing", batch.recordVersion);
      const assignment = this.shardAssignments.get(assignmentKey(plan.namespaceId, validated.shardId));
      if (assignment === undefined || assignment.activeBatchId !== batch.batchId || assignment.targetInstanceId !== batch.targetInstanceId) {
        throw registryConflict(op, "shard assignment barrier does not match direct provisioning", assignment?.recordVersion);
      }
      const idemKey = idempotencyMapKey(`direct-placement:${validated.databaseId}`, idempotencyKey);
      const existingEntry = this.idempotency.get(idemKey);
      if (existingEntry !== undefined) {
        const existing = this.placements.get(existingEntry.recordKey);
        const currentBatch = this.shardMovementBatches.get(batchId);
        if (existing !== undefined && currentBatch !== undefined) return { placement: cloneWithCodec(placementRecordCodec, existing), batch: cloneWithCodec(shardMovementBatchCodec, currentBatch) };
        throw registryConflict(op, "direct-provision idempotency key resolved to missing records");
      }
      if (this.placements.has(validated.databaseId)) throw registryConflict(op, "placement already exists", validated.recordVersion);
      if (batch.items.some((item) => item.databaseId === validated.databaseId)) throw registryConflict(op, "batch already contains database item", batch.recordVersion);
      const item: ShardMovementBatchItem = { databaseId: validated.databaseId, state: "completed", directProvisioned: true };
      const nextBatch = cloneWithCodec(shardMovementBatchCodec, { ...batch, items: [...batch.items, item], updatedAt: nowTimestamp(), recordVersion: batch.recordVersion + 1n } as ShardMovementBatch);
      this.insertPersistedRecord("placements", validated.databaseId, placementRecordCodec, validated);
      this.updatePersistedRecordCas("shard_movement_batches", batch.batchId, batch.recordVersion, shardMovementBatchCodec, nextBatch, op);
      this.placements.set(validated.databaseId, validated);
      this.shardMovementBatches.set(batch.batchId, nextBatch);
      const entry = { scope: `direct-placement:${validated.databaseId}`, idempotencyKey, recordTable: "placements", recordKey: validated.databaseId, createdAtUnixMs: Date.now() };
      this.idempotency.set(idemKey, entry);
      this.activeRegistryTransaction?.insertIdempotency(entry);
      return { placement: cloneWithCodec(placementRecordCodec, validated), batch: cloneWithCodec(shardMovementBatchCodec, nextBatch) };
    });
  }

  private createIdempotent<T>(scope: string, key: string, recordTable: string, recordKey: string, create: () => T, lookup: (key: string) => T | undefined): T {
    return this.writeTransaction(() => {
      const idempotencyKey = key.length === 0 ? recordKey : key;
      const idemKey = idempotencyMapKey(scope, idempotencyKey);
      const existingEntry = this.idempotency.get(idemKey);
      if (existingEntry !== undefined) {
        if (existingEntry.recordTable !== recordTable) {
          throw registryConflict("EmbeddedOwnershipStore.createIdempotent", "idempotency key resolved to a different ownership record table");
        }
        const existing = lookup(existingEntry.recordKey);
        if (existing !== undefined) return existing;
        throw registryConflict("EmbeddedOwnershipStore.createIdempotent", "idempotency key resolved to a missing ownership record");
      }
      const created = create();
      const entry = { scope, idempotencyKey, recordTable, recordKey, createdAtUnixMs: Date.now() };
      this.idempotency.set(idemKey, entry);
      this.activeRegistryTransaction?.insertIdempotency(entry);
      return created;
    });
  }

  private casMap<T extends VersionedRecord>(
    map: Map<string, T>,
    key: string,
    expectedRecordVersion: bigint,
    transition: StoreTransition,
    codec: CodecLike<T>,
    op: string,
  ): T {
    return this.writeTransaction(() => {
      const current = map.get(key);
      if (current === undefined) throw registryNotFound(op);
      if (current.recordVersion !== expectedRecordVersion) {
        throw registryConflict(op, "ownership record version did not match the conditional transition", current.recordVersion);
      }
      const next = applyStoreTransition(codec, current, transition, op);
      const table = this.tableForMap(map);
      this.updatePersistedRecordCas(table, key, expectedRecordVersion, codec, next, op);
      map.set(key, next);
      return cloneWithCodec(codec, next);
    });
  }

  private tableForMap(map: Map<string, VersionedRecord>): EmbeddedRegistryTable {
    if (map === this.shardAssignments) return "shard_assignments";
    if (map === this.physicalShards) return "physical_shards";
    if (map === this.placements) return "placements";
    if (map === this.movements) return "movements";
    if (map === this.redistributionPlans) return "redistribution_plans";
    if (map === this.shardMovementBatches) return "shard_movement_batches";
    if (map === this.namespaces) return "placement_namespaces";
    throw registryConflict("EmbeddedOwnershipStore.tableForMap", "unknown ownership record map");
  }
}

function assignmentKey(namespaceId: string, shardId: number): string {
  return `${namespaceId}/${shardId}`;
}

function physicalKey(namespaceId: string, physicalShardIndex: number): string {
  return `${namespaceId}/${physicalShardIndex}`;
}

function idempotencyMapKey(scope: string, key: string): string {
  return `${scope}\0${key}`;
}
