import type { CallOptions, Page, PageRequest } from "../core/call-options.js";
import type { JsonObject } from "../core/canonical-json.js";
import type { EmbeddedRegistryTable } from "../core/embedded-registry.js";
import { TenantDbError } from "../core/errors.js";
import type { DatabaseId, VirtualShardId } from "../core/ids.js";
import {
  artifactRecordCodec,
  instanceRecordCodec,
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
  DirectProvisionedPlacementResult,
  MovementCommitRequest,
  MovementCommitResult,
  OwnershipStore,
  SerializableFilter,
  ShardBatchCommitRequest,
  ShardBatchCommitResult,
  StoreTransition,
} from "../core/ports.js";
import {
  applyPostgresRegistryTransition,
  assertPostgresRegistryOperation,
  clonePostgresRegistryRecord,
  filterAndPagePostgresRegistryRows,
  postgresRegistryConflict,
  postgresRegistryNotFound,
  postgresRegistryNow,
  type PostgresCanonicalRegistryStore,
  type PostgresCanonicalRegistryTransaction,
} from "./registry-core.js";

type Versioned = { readonly recordVersion: bigint };
type Codec<T> = { serialize(record: T): JsonObject; deserialize(document: unknown): T };

function assignmentKey(namespaceId: string, shardId: number): string {
  return `${namespaceId}/${shardId}`;
}

function physicalKey(namespaceId: string, physicalShardIndex: number): string {
  return `${namespaceId}/${physicalShardIndex}`;
}

function movementBlocked(op: string, message: string, retryable = false): TenantDbError {
  return new TenantDbError("MOVEMENT_BLOCKED", { op, backend: "registry", retryable, message });
}

function transferFailed(op: string, message: string): TenantDbError {
  return new TenantDbError("TRANSFER_FAILED", { op, backend: "registry", retryable: false, message });
}

const ACCEPTED_RESTORE_DEATH_ATTESTATION_KINDS = new Set(["operator-approved", "orchestrator-deleted", "storage-detached", "instance-terminated"]);

/**
 * PostgreSQL OwnershipStore reference implementation for multi-machine portable
 * deployments. Movement, placement, artifact lineage, batch, and assignment
 * mutations commit atomically in one PostgreSQL transaction.
 */
export class PostgresOwnershipStore implements OwnershipStore {
  constructor(private readonly store: PostgresCanonicalRegistryStore) {}

  private async createIdempotent<T extends Versioned>(
    scope: string,
    key: string,
    table: EmbeddedRegistryTable,
    recordKey: string,
    create: (tx: PostgresCanonicalRegistryTransaction) => Promise<T>,
    lookup: (tx: PostgresCanonicalRegistryTransaction, key: string) => Promise<T | undefined>,
    op: string,
  ): Promise<T> {
    return await this.store.transaction(async (tx) => {
      const idempotencyKey = key.length === 0 ? recordKey : key;
      const existingEntry = await tx.readIdempotency(scope, idempotencyKey);
      if (existingEntry !== undefined) {
        if (existingEntry.recordTable !== table) throw postgresRegistryConflict(op, "idempotency key resolved to a different ownership record table");
        const existing = await lookup(tx, existingEntry.recordKey);
        if (existing !== undefined) return existing;
        throw postgresRegistryConflict(op, "idempotency key resolved to a missing ownership record");
      }
      const created = await create(tx);
      await tx.insertIdempotency({ scope, idempotencyKey, recordTable: table, recordKey, createdAtUnixMs: Date.now() }, op);
      return created;
    });
  }

  private async insertNew<T extends Versioned>(
    table: EmbeddedRegistryTable,
    key: string,
    codec: Codec<T>,
    record: T,
    op: string,
  ): Promise<T> {
    const validated = clonePostgresRegistryRecord(codec, record);
    await this.store.transaction(async (tx) => {
      await tx.insertRecord(table, key, codec, validated, op);
    });
    return validated;
  }

  private async getRequired<T>(
    table: EmbeddedRegistryTable,
    key: string,
    codec: Codec<T>,
    op: string,
  ): Promise<T> {
    return await this.store.transaction(async (tx) => {
      const record = await tx.readRecord(table, key, codec);
      if (record === undefined) throw postgresRegistryNotFound(op);
      return record;
    });
  }

  private async cas<T extends Versioned>(
    table: EmbeddedRegistryTable,
    key: string,
    expectedRecordVersion: bigint,
    transition: StoreTransition,
    codec: Codec<T>,
    op: string,
  ): Promise<T> {
    return await this.store.transaction(async (tx) => {
      const row = await tx.readRecordRow(table, key, codec, true);
      if (row === undefined) throw postgresRegistryNotFound(op);
      if (row.rowRecordVersion !== row.record.recordVersion) {
        throw postgresRegistryConflict(op, "canonical document and PostgreSQL row versions diverged", row.rowRecordVersion);
      }
      if (row.record.recordVersion !== expectedRecordVersion) {
        throw postgresRegistryConflict(op, "ownership record version did not match the conditional transition", row.record.recordVersion);
      }
      const next = applyPostgresRegistryTransition(codec, row.record, transition, op);
      await tx.updateRecordCas(table, key, expectedRecordVersion, codec, next, op);
      return clonePostgresRegistryRecord(codec, next);
    });
  }

  private async list<T extends object>(
    table: EmbeddedRegistryTable,
    codec: Codec<T>,
    filter: SerializableFilter,
    pageRequest: PageRequest,
    sortKeys: readonly string[],
    op: string,
  ): Promise<Page<T>> {
    return await this.store.transaction(async (tx) => {
      const rows = await tx.listRecords(table, codec);
      return filterAndPagePostgresRegistryRows(rows, filter, pageRequest, sortKeys, op);
    });
  }

  async getPlacementNamespace(namespaceId: string, options?: CallOptions): Promise<PlacementNamespace> {
    const op = "PostgresOwnershipStore.getPlacementNamespace";
    assertPostgresRegistryOperation(options, op);
    return await this.getRequired("placement_namespaces", namespaceId, placementNamespaceCodec, op);
  }

  async createPlacementNamespace(record: PlacementNamespace, idempotencyKey: string, options?: CallOptions): Promise<PlacementNamespace> {
    const op = "PostgresOwnershipStore.createPlacementNamespace";
    assertPostgresRegistryOperation(options, op);
    const validated = clonePostgresRegistryRecord(placementNamespaceCodec, record);
    return await this.createIdempotent(`placement-namespace:${validated.namespaceId}`, idempotencyKey, "placement_namespaces", validated.namespaceId, async (tx) => {
      const existing = await tx.readRecord("placement_namespaces", validated.namespaceId, placementNamespaceCodec, true);
      if (existing !== undefined) throw postgresRegistryConflict(op, "placement namespace already exists", validated.recordVersion);
      await tx.insertRecord("placement_namespaces", validated.namespaceId, placementNamespaceCodec, validated, op);
      return validated;
    }, async (tx, key) => await tx.readRecord("placement_namespaces", key, placementNamespaceCodec), op);
  }

  async getShardAssignment(namespaceId: string, shardId: VirtualShardId, options?: CallOptions): Promise<ShardAssignment> {
    const op = "PostgresOwnershipStore.getShardAssignment";
    assertPostgresRegistryOperation(options, op);
    return await this.getRequired("shard_assignments", assignmentKey(namespaceId, shardId), shardAssignmentCodec, op);
  }

  async initializeShardAssignment(record: ShardAssignment, idempotencyKey: string, options?: CallOptions): Promise<ShardAssignment> {
    const op = "PostgresOwnershipStore.initializeShardAssignment";
    assertPostgresRegistryOperation(options, op);
    const validated = clonePostgresRegistryRecord(shardAssignmentCodec, record);
    return await this.createIdempotent(`shard-assignment:${validated.namespaceId}:${validated.shardId}`, idempotencyKey, "shard_assignments", assignmentKey(validated.namespaceId, validated.shardId), async (tx) => {
      const existing = await tx.readRecord("shard_assignments", assignmentKey(validated.namespaceId, validated.shardId), shardAssignmentCodec, true);
      if (existing !== undefined) throw postgresRegistryConflict(op, "shard assignment already exists", validated.recordVersion);
      await tx.insertRecord("shard_assignments", assignmentKey(validated.namespaceId, validated.shardId), shardAssignmentCodec, validated, op);
      return validated;
    }, async (tx, key) => await tx.readRecord("shard_assignments", key, shardAssignmentCodec), op);
  }

  async compareAndSwapShardAssignment(namespaceId: string, shardId: VirtualShardId, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<ShardAssignment> {
    const op = "PostgresOwnershipStore.compareAndSwapShardAssignment";
    assertPostgresRegistryOperation(options, op);
    return await this.cas("shard_assignments", assignmentKey(namespaceId, shardId), expectedRecordVersion, transition, shardAssignmentCodec, op);
  }

  async listShardAssignments(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<ShardAssignment>> {
    const op = "PostgresOwnershipStore.listShardAssignments";
    assertPostgresRegistryOperation(options, op);
    return await this.list("shard_assignments", shardAssignmentCodec, filter, pageRequest, ["namespaceId", "shardId"], op);
  }

  async getPhysicalShard(namespaceId: string, physicalShardIndex: number, options?: CallOptions): Promise<PhysicalShardRecord> {
    const op = "PostgresOwnershipStore.getPhysicalShard";
    assertPostgresRegistryOperation(options, op);
    return await this.getRequired("physical_shards", physicalKey(namespaceId, physicalShardIndex), physicalShardRecordCodec, op);
  }

  async createPhysicalShard(record: PhysicalShardRecord, idempotencyKey: string, options?: CallOptions): Promise<PhysicalShardRecord> {
    const op = "PostgresOwnershipStore.createPhysicalShard";
    assertPostgresRegistryOperation(options, op);
    const validated = clonePostgresRegistryRecord(physicalShardRecordCodec, record);
    return await this.createIdempotent(`physical-shard:${validated.namespaceId}:${validated.physicalShardIndex}`, idempotencyKey, "physical_shards", physicalKey(validated.namespaceId, validated.physicalShardIndex), async (tx) => {
      const existing = await tx.readRecord("physical_shards", physicalKey(validated.namespaceId, validated.physicalShardIndex), physicalShardRecordCodec, true);
      if (existing !== undefined) throw postgresRegistryConflict(op, "physical shard already exists", validated.recordVersion);
      await tx.insertRecord("physical_shards", physicalKey(validated.namespaceId, validated.physicalShardIndex), physicalShardRecordCodec, validated, op);
      return validated;
    }, async (tx, key) => await tx.readRecord("physical_shards", key, physicalShardRecordCodec), op);
  }

  async compareAndSwapPhysicalShard(namespaceId: string, physicalShardIndex: number, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<PhysicalShardRecord> {
    const op = "PostgresOwnershipStore.compareAndSwapPhysicalShard";
    assertPostgresRegistryOperation(options, op);
    return await this.cas("physical_shards", physicalKey(namespaceId, physicalShardIndex), expectedRecordVersion, transition, physicalShardRecordCodec, op);
  }

  async listPhysicalShards(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<PhysicalShardRecord>> {
    const op = "PostgresOwnershipStore.listPhysicalShards";
    assertPostgresRegistryOperation(options, op);
    return await this.list("physical_shards", physicalShardRecordCodec, filter, pageRequest, ["namespaceId", "physicalShardIndex"], op);
  }

  async getPlacement(databaseId: DatabaseId, options?: CallOptions): Promise<PlacementRecord> {
    const op = "PostgresOwnershipStore.getPlacement";
    assertPostgresRegistryOperation(options, op);
    return await this.getRequired("placements", databaseId, placementRecordCodec, op);
  }

  async createPlacement(record: PlacementRecord, idempotencyKey: string, options?: CallOptions): Promise<PlacementRecord> {
    const op = "PostgresOwnershipStore.createPlacement";
    assertPostgresRegistryOperation(options, op);
    const validated = clonePostgresRegistryRecord(placementRecordCodec, record);
    return await this.createIdempotent(`placement:${validated.databaseId}`, idempotencyKey, "placements", validated.databaseId, async (tx) => {
      const existing = await tx.readRecord("placements", validated.databaseId, placementRecordCodec, true);
      if (existing !== undefined) throw postgresRegistryConflict(op, "placement already exists", validated.recordVersion);
      await tx.insertRecord("placements", validated.databaseId, placementRecordCodec, validated, op);
      return validated;
    }, async (tx, key) => await tx.readRecord("placements", key, placementRecordCodec), op);
  }

  async compareAndSwapPlacement(databaseId: DatabaseId, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<PlacementRecord> {
    const op = "PostgresOwnershipStore.compareAndSwapPlacement";
    assertPostgresRegistryOperation(options, op);
    return await this.cas("placements", databaseId, expectedRecordVersion, transition, placementRecordCodec, op);
  }

  async resolvePlacement(databaseId: DatabaseId, options?: CallOptions): Promise<PlacementRecord> {
    return await this.getPlacement(databaseId, options);
  }

  async listPlacements(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<PlacementRecord>> {
    const op = "PostgresOwnershipStore.listPlacements";
    assertPostgresRegistryOperation(options, op);
    return await this.list("placements", placementRecordCodec, filter, pageRequest, ["databaseId"], op);
  }

  async createMovement(record: MovementRecord, idempotencyKey: string, options?: CallOptions): Promise<MovementRecord> {
    const op = "PostgresOwnershipStore.createMovement";
    assertPostgresRegistryOperation(options, op);
    const validated = clonePostgresRegistryRecord(movementRecordCodec, record);
    return await this.createIdempotent(`movement:${validated.databaseId}`, idempotencyKey, "movements", validated.movementId, async (tx) => {
      const existing = await tx.readRecord("movements", validated.movementId, movementRecordCodec, true);
      if (existing !== undefined) throw postgresRegistryConflict(op, "movement already exists", validated.recordVersion);
      await tx.insertRecord("movements", validated.movementId, movementRecordCodec, validated, op);
      return validated;
    }, async (tx, key) => await tx.readRecord("movements", key, movementRecordCodec), op);
  }

  async getMovement(movementId: string, options?: CallOptions): Promise<MovementRecord> {
    const op = "PostgresOwnershipStore.getMovement";
    assertPostgresRegistryOperation(options, op);
    return await this.getRequired("movements", movementId, movementRecordCodec, op);
  }

  async compareAndSwapMovement(movementId: string, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<MovementRecord> {
    const op = "PostgresOwnershipStore.compareAndSwapMovement";
    assertPostgresRegistryOperation(options, op);
    return await this.cas("movements", movementId, expectedRecordVersion, transition, movementRecordCodec, op);
  }

  async listMovements(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<MovementRecord>> {
    const op = "PostgresOwnershipStore.listMovements";
    assertPostgresRegistryOperation(options, op);
    return await this.list("movements", movementRecordCodec, filter, pageRequest, ["movementId"], op);
  }

  async createRedistributionPlan(record: RedistributionPlan, idempotencyKey: string, options?: CallOptions): Promise<RedistributionPlan> {
    const op = "PostgresOwnershipStore.createRedistributionPlan";
    assertPostgresRegistryOperation(options, op);
    const validated = clonePostgresRegistryRecord(redistributionPlanCodec, record);
    return await this.createIdempotent(`redistribution-plan:${validated.namespaceId}`, idempotencyKey, "redistribution_plans", validated.planId, async (tx) => {
      const existing = await tx.readRecord("redistribution_plans", validated.planId, redistributionPlanCodec, true);
      if (existing !== undefined) throw postgresRegistryConflict(op, "redistribution plan already exists", validated.recordVersion);
      await tx.insertRecord("redistribution_plans", validated.planId, redistributionPlanCodec, validated, op);
      return validated;
    }, async (tx, key) => await tx.readRecord("redistribution_plans", key, redistributionPlanCodec), op);
  }

  async getRedistributionPlan(planId: string, options?: CallOptions): Promise<RedistributionPlan> {
    const op = "PostgresOwnershipStore.getRedistributionPlan";
    assertPostgresRegistryOperation(options, op);
    return await this.getRequired("redistribution_plans", planId, redistributionPlanCodec, op);
  }

  async listRedistributionPlans(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<RedistributionPlan>> {
    const op = "PostgresOwnershipStore.listRedistributionPlans";
    assertPostgresRegistryOperation(options, op);
    return await this.list("redistribution_plans", redistributionPlanCodec, filter, pageRequest, ["planId"], op);
  }

  async compareAndSwapRedistributionPlan(planId: string, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<RedistributionPlan> {
    const op = "PostgresOwnershipStore.compareAndSwapRedistributionPlan";
    assertPostgresRegistryOperation(options, op);
    return await this.cas("redistribution_plans", planId, expectedRecordVersion, transition, redistributionPlanCodec, op);
  }

  async createShardMovementBatch(record: ShardMovementBatch, idempotencyKey: string, options?: CallOptions): Promise<ShardMovementBatch> {
    const op = "PostgresOwnershipStore.createShardMovementBatch";
    assertPostgresRegistryOperation(options, op);
    const validated = clonePostgresRegistryRecord(shardMovementBatchCodec, record);
    return await this.createIdempotent(`shard-movement-batch:${validated.planId}`, idempotencyKey, "shard_movement_batches", validated.batchId, async (tx) => {
      const existing = await tx.readRecord("shard_movement_batches", validated.batchId, shardMovementBatchCodec, true);
      if (existing !== undefined) throw postgresRegistryConflict(op, "shard movement batch already exists", validated.recordVersion);
      await tx.insertRecord("shard_movement_batches", validated.batchId, shardMovementBatchCodec, validated, op);
      return validated;
    }, async (tx, key) => await tx.readRecord("shard_movement_batches", key, shardMovementBatchCodec), op);
  }

  async getShardMovementBatch(batchId: string, options?: CallOptions): Promise<ShardMovementBatch> {
    const op = "PostgresOwnershipStore.getShardMovementBatch";
    assertPostgresRegistryOperation(options, op);
    return await this.getRequired("shard_movement_batches", batchId, shardMovementBatchCodec, op);
  }

  async listShardMovementBatches(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<ShardMovementBatch>> {
    const op = "PostgresOwnershipStore.listShardMovementBatches";
    assertPostgresRegistryOperation(options, op);
    return await this.list("shard_movement_batches", shardMovementBatchCodec, filter, pageRequest, ["batchId"], op);
  }

  async compareAndSwapShardMovementBatch(batchId: string, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<ShardMovementBatch> {
    const op = "PostgresOwnershipStore.compareAndSwapShardMovementBatch";
    assertPostgresRegistryOperation(options, op);
    return await this.cas("shard_movement_batches", batchId, expectedRecordVersion, transition, shardMovementBatchCodec, op);
  }

  private validateCommitArtifact(op: string, movement: MovementRecord, artifact: ArtifactRecord | undefined, finalArtifactId: string, expectedManifest: string | undefined): void {
    if (artifact === undefined) throw transferFailed(op, "final movement artifact is not cataloged");
    if (artifact.purpose === "movement-prefetch") throw transferFailed(op, "prefetch artifacts are non-authoritative and can never activate a target");
    if (artifact.state !== "available") throw movementBlocked(op, "final movement artifact is not validated and available");
    if (artifact.databaseId !== movement.databaseId) throw movementBlocked(op, "final artifact database lineage does not match movement");
    if (expectedManifest === undefined || artifact.manifestSha256 !== expectedManifest) throw movementBlocked(op, "final artifact manifest digest does not match catalog evidence");
    const metadata = artifact.locator.metadata ?? {};
    const catalogCoverage = artifact.coverage ?? metadata.coverage;
    if (movement.kind === "restore-failover") {
      if (!["backup", "archive", "movement-final"].includes(artifact.purpose)) {
        throw transferFailed(op, "restore failover artifact purpose is not restorable backup/archive/final lineage");
      }
      if (!["consistent-snapshot", "archive-point", "complete-post-freeze"].includes(String(catalogCoverage ?? ""))) {
        throw transferFailed(op, "restore failover artifact coverage is not a validated restorable consistency point");
      }
      const rpo = movement.evidence?.rpoEvidence as JsonObject | undefined;
      if (rpo?.artifactId !== artifact.artifactId || rpo.accepted !== true || typeof rpo.acceptedRpo !== "object" || rpo.acceptedRpo === null) {
        throw movementBlocked(op, "restore failover lacks explicit accepted-RPO lineage evidence for the final artifact");
      }
      if (artifact.purpose === "movement-final" && metadata.movementId !== undefined && metadata.movementId !== movement.movementId) {
        throw movementBlocked(op, "restore failover movement-final artifact lineage belongs to another movement");
      }
      return;
    }
    if (artifact.purpose !== "movement-final") throw transferFailed(op, "commit artifact is not a movement-final artifact");
    if (catalogCoverage !== "complete-post-freeze" || metadata.movementId !== movement.movementId || metadata.writeFenceId !== movement.writeFenceId) {
      throw movementBlocked(op, "final artifact catalog evidence is not complete-post-freeze lineage for this movement and fence");
    }
  }

  async commitMovement(commitRequest: MovementCommitRequest, options?: CallOptions): Promise<MovementCommitResult> {
    const op = "PostgresOwnershipStore.commitMovement";
    assertPostgresRegistryOperation(options, op);
    return await this.store.transaction(async (tx) => {
      const movementRow = await tx.readRecordRow("movements", commitRequest.movementId, movementRecordCodec, true);
      if (movementRow === undefined) throw postgresRegistryNotFound(op);
      const movement = movementRow.record;
      const placementRow = await tx.readRecordRow("placements", movement.databaseId, placementRecordCodec, true);
      if (placementRow === undefined) throw postgresRegistryNotFound(op);
      const placement = placementRow.record;
      if (movement.state === "completed") {
        if (commitRequest.finalArtifactId !== undefined && commitRequest.finalArtifactId !== movement.finalArtifactId
            || commitRequest.schemaFreezeId !== undefined && commitRequest.schemaFreezeId !== movement.schemaFreezeId
            || commitRequest.writeFenceId !== undefined && commitRequest.writeFenceId !== movement.writeFenceId
            || commitRequest.targetDataReadiness !== placement.dataReadiness
            || commitRequest.targetState !== placement.state) {
          throw postgresRegistryConflict(op, "completed movement retry does not match the original terminal commit evidence", movement.recordVersion);
        }
        if (commitRequest.finalManifestSha256 !== undefined && typeof movement.evidence?.finalArtifactSha256 === "string" && commitRequest.finalManifestSha256 !== movement.evidence.finalArtifactSha256) {
          throw postgresRegistryConflict(op, "completed movement retry manifest digest does not match terminal evidence", movement.recordVersion);
        }
        if (placement.ownerInstanceId === movement.targetInstanceId && placement.ownerEpoch > movement.sourceOwnerEpoch) {
          return { movement, placement, terminal: true as const, committedAt: movement.updatedAt };
        }
        throw postgresRegistryConflict(op, "completed movement does not match placement authority", placement.recordVersion);
      }
      if (movement.recordVersion !== commitRequest.expectedMovementRecordVersion
          || placement.recordVersion !== commitRequest.expectedPlacementRecordVersion
          || movement.state !== "switching") {
        throw postgresRegistryConflict(op, "movement commit preconditions were not met", movement.recordVersion);
      }
      if (placement.ownerInstanceId !== movement.sourceInstanceId || placement.ownerEpoch !== movement.sourceOwnerEpoch
          || placement.targetInstanceId !== movement.targetInstanceId || placement.activeMovementId !== movement.movementId) {
        throw postgresRegistryConflict(op, "movement no longer owns the placement switch precondition", placement.recordVersion);
      }
      if (commitRequest.targetState !== "active") throw movementBlocked(op, "movement commit target state must be active");
      if (!["quiesced", "moving-in", "restoring"].includes(placement.state)) throw movementBlocked(op, "source placement is not durably quiesced/restoring for commit");
      if (movement.schemaFreezeId === undefined || placement.schemaFreezeId !== movement.schemaFreezeId || commitRequest.schemaFreezeId !== movement.schemaFreezeId) {
        throw postgresRegistryConflict(op, "durable schema freeze evidence is missing or mismatched", movement.recordVersion);
      }
      if (movement.kind !== "restore-failover") {
        if (movement.writeFenceId === undefined || placement.writeFenceId !== movement.writeFenceId || commitRequest.writeFenceId !== movement.writeFenceId) {
          throw postgresRegistryConflict(op, "durable write fence evidence is missing or mismatched", movement.recordVersion);
        }
        if (placement.writeFenceSequence === undefined || commitRequest.writeFenceSequence !== placement.writeFenceSequence) {
          throw postgresRegistryConflict(op, "durable write fence sequence evidence is missing or mismatched", movement.recordVersion);
        }
      }
      let finalArtifactId: string | undefined;
      if (movement.kind === "same-storage-handoff") {
        if (commitRequest.targetDataReadiness !== "handoff-closed") throw movementBlocked(op, "same-storage handoff requires handoff-closed readiness");
        const close = (commitRequest.handoffCloseEvidence ?? movement.evidence?.verifiedClose) as JsonObject | undefined;
        if (close?.closeVerified !== true && close?.outcome !== "verified-closed" && close?.verifiedClose !== true) {
          throw movementBlocked(op, "same-storage handoff requires verified-close evidence before commit");
        }
      } else {
        const requiredReadiness = movement.kind === "restore-failover" ? "restore-verified" : undefined;
        if (requiredReadiness !== undefined ? commitRequest.targetDataReadiness !== requiredReadiness : commitRequest.targetDataReadiness !== "copy-verified" && commitRequest.targetDataReadiness !== "restore-verified") {
          throw movementBlocked(op, movement.kind === "restore-failover" ? "restore failover requires restore-verified readiness" : "copy movement requires copy-verified or restore-verified readiness");
        }
        finalArtifactId = commitRequest.finalArtifactId ?? movement.finalArtifactId;
        if (finalArtifactId === undefined || finalArtifactId !== movement.finalArtifactId || finalArtifactId === movement.prefetchArtifactId) {
          throw transferFailed(op, "prefetch, missing, or inconsistent artifacts can never satisfy movement commit");
        }
        if (movement.kind !== "restore-failover" && (movement.evidence?.finalArtifactCompletePostFreeze !== true || movement.evidence?.targetVerificationComplete !== true)) {
          throw transferFailed(op, "post-freeze artifact and target verification evidence must precede commit");
        }
        if (movement.kind === "restore-failover" && movement.evidence?.targetVerificationComplete !== true) {
          throw transferFailed(op, "restored target verification evidence must precede failover commit");
        }
        if (movement.kind === "restore-failover") {
          const source = await tx.readRecord("instance_records", movement.sourceInstanceId, instanceRecordCodec, true);
          const attestation = source?.metadata?.decommissionAttestation;
          const attestationObject = typeof attestation === "object" && attestation !== null && !Array.isArray(attestation) ? attestation as JsonObject : undefined;
          const kind = attestationObject?.kind;
          if (source === undefined || source.state !== "decommissioned" || attestationObject === undefined
              || typeof kind !== "string" || !ACCEPTED_RESTORE_DEATH_ATTESTATION_KINDS.has(kind)
              || attestationObject.reversible !== false || typeof attestationObject.authorityRef !== "string" || attestationObject.authorityRef.length === 0) {
            throw movementBlocked(op, "restore failover lacks durable high-assurance source-death attestation");
          }
          if (typeof attestationObject.expiresAt === "string" && (!Number.isFinite(Date.parse(attestationObject.expiresAt)) || Date.parse(attestationObject.expiresAt) <= Date.now())) {
            throw movementBlocked(op, "durable restore failover source-death attestation is expired or malformed");
          }
        }
        const artifact = await tx.readRecord("artifact_records", finalArtifactId, artifactRecordCodec, true);
        const expectedManifest = commitRequest.finalManifestSha256 ?? (typeof movement.evidence?.finalArtifactSha256 === "string" ? movement.evidence.finalArtifactSha256 : undefined);
        this.validateCommitArtifact(op, movement, artifact, finalArtifactId, expectedManifest);
      }
      const committedAt = postgresRegistryNow();
      const nextMovement = clonePostgresRegistryRecord(movementRecordCodec, {
        ...movement,
        state: "completed",
        ...(finalArtifactId === undefined ? {} : { finalArtifactId }),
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
      const nextPlacement = clonePostgresRegistryRecord(placementRecordCodec, patch as unknown as PlacementRecord);
      await tx.updateRecordCas("movements", movement.movementId, movement.recordVersion, movementRecordCodec, nextMovement, op);
      await tx.updateRecordCas("placements", placement.databaseId, placement.recordVersion, placementRecordCodec, nextPlacement, op);
      return { movement: nextMovement, placement: nextPlacement, terminal: true as const, committedAt };
    });
  }

  async commitShardBatch(batchCommitRequest: ShardBatchCommitRequest, options?: CallOptions): Promise<ShardBatchCommitResult> {
    const op = "PostgresOwnershipStore.commitShardBatch";
    assertPostgresRegistryOperation(options, op);
    return await this.store.transaction(async (tx) => {
      const batchRow = await tx.readRecordRow("shard_movement_batches", batchCommitRequest.batchId, shardMovementBatchCodec, true);
      if (batchRow === undefined) throw postgresRegistryNotFound(op);
      const batch = batchRow.record;
      const plan = await tx.readRecord("redistribution_plans", batch.planId, redistributionPlanCodec, true);
      if (plan === undefined) throw postgresRegistryConflict(op, "shard batch plan is missing", batch.recordVersion);
      const namespaceId = plan.namespaceId;
      if (batch.state === "committed") {
        const first = await tx.readRecord("shard_assignments", assignmentKey(namespaceId, batch.firstShardId), shardAssignmentCodec, true);
        if (first !== undefined) return { batch, assignment: first, committedAt: batch.updatedAt };
      }
      if (batch.recordVersion !== batchCommitRequest.expectedBatchRecordVersion || batch.state !== "completing") {
        throw postgresRegistryConflict(op, "shard batch commit requires the exact completing batch version", batch.recordVersion);
      }
      const itemsMatch = batch.items.length === batchCommitRequest.completedItems.length && batch.items.every((item, index) => {
        const supplied = batchCommitRequest.completedItems[index] as Partial<ShardMovementBatchItem> | undefined;
        return supplied?.databaseId === item.databaseId && supplied?.state === item.state && supplied?.directProvisioned === item.directProvisioned && supplied?.movementId === item.movementId;
      });
      if (!itemsMatch) throw postgresRegistryConflict(op, "shard batch commit items do not match durable completing evidence", batch.recordVersion);
      for (const item of batch.items) {
        if (item.state !== "completed") throw movementBlocked(op, "shard batch cannot commit before every movement item completes", true);
        const placement = await tx.readRecord("placements", item.databaseId, placementRecordCodec, true);
        if (item.directProvisioned) {
          if (placement === undefined || placement.ownerInstanceId !== batch.targetInstanceId || placement.activationBarrierBatchId !== batch.batchId || !["inactive", "provisioning"].includes(placement.state)) {
            throw movementBlocked(op, "direct-provisioned placement state or activation barrier does not match the batch");
          }
        } else {
          if (item.movementId === undefined) throw movementBlocked(op, "copy batch item lacks its movement reference");
          const movement = await tx.readRecord("movements", item.movementId, movementRecordCodec, true);
          if (movement === undefined || movement.state !== "completed" || movement.databaseId !== item.databaseId || movement.targetInstanceId !== batch.targetInstanceId || movement.batchId !== batch.batchId) {
            throw movementBlocked(op, "referenced batch movement is not completed for this item and target");
          }
        }
      }
      const assignments: ShardAssignment[] = [];
      for (let shard: number = batch.firstShardId; shard < batch.firstShardId + batch.shardCount; shard += 1) {
        const shardId = shard as VirtualShardId;
        const assignment = await tx.readRecord("shard_assignments", assignmentKey(namespaceId, shardId), shardAssignmentCodec, true);
        if (assignment === undefined || assignment.generation !== batch.assignmentGeneration || assignment.activeBatchId !== batch.batchId || assignment.targetInstanceId !== batch.targetInstanceId) {
          throw postgresRegistryConflict(op, "shard assignment group no longer matches the batch commit precondition", assignment?.recordVersion);
        }
        assignments.push(assignment);
      }
      const firstAssignment = assignments[0];
      if (firstAssignment === undefined || firstAssignment.recordVersion !== batchCommitRequest.expectedAssignmentRecordVersion) {
        throw postgresRegistryConflict(op, "first shard assignment version did not match", firstAssignment?.recordVersion);
      }
      const committedAt = postgresRegistryNow();
      const nextBatch = clonePostgresRegistryRecord(shardMovementBatchCodec, { ...batch, state: "committed", updatedAt: committedAt, recordVersion: batch.recordVersion + 1n } as ShardMovementBatch);
      await tx.updateRecordCas("shard_movement_batches", batch.batchId, batch.recordVersion, shardMovementBatchCodec, nextBatch, op);
      let nextFirst: ShardAssignment | undefined;
      for (const assignment of assignments) {
        const patch: Record<string, unknown> = { ...assignment, ownerInstanceId: batch.targetInstanceId, state: "active", generation: assignment.generation + 1n, updatedAt: committedAt, recordVersion: assignment.recordVersion + 1n };
        delete patch.activeBatchId;
        delete patch.targetInstanceId;
        const nextAssignment = clonePostgresRegistryRecord(shardAssignmentCodec, patch as unknown as ShardAssignment);
        await tx.updateRecordCas("shard_assignments", assignmentKey(namespaceId, nextAssignment.shardId), assignment.recordVersion, shardAssignmentCodec, nextAssignment, op);
        if (nextAssignment.shardId === batch.firstShardId) nextFirst = nextAssignment;
      }
      for (const item of batch.items) {
        if (!item.directProvisioned) continue;
        const placement = await tx.readRecord("placements", item.databaseId, placementRecordCodec, true);
        if (placement === undefined) throw postgresRegistryNotFound(op);
        const patch: Record<string, unknown> = { ...placement, updatedAt: committedAt, recordVersion: placement.recordVersion + 1n };
        delete patch.activationBarrierBatchId;
        const nextPlacement = clonePostgresRegistryRecord(placementRecordCodec, patch as unknown as PlacementRecord);
        await tx.updateRecordCas("placements", item.databaseId, placement.recordVersion, placementRecordCodec, nextPlacement, op);
      }
      if (nextFirst === undefined) throw postgresRegistryNotFound(op);
      return { batch: nextBatch, assignment: nextFirst, committedAt };
    });
  }

  async createDirectProvisionedPlacement(record: PlacementRecord, idempotencyKey: string, options?: CallOptions): Promise<DirectProvisionedPlacementResult> {
    const op = "PostgresOwnershipStore.createDirectProvisionedPlacement";
    assertPostgresRegistryOperation(options, op);
    const validated = clonePostgresRegistryRecord(placementRecordCodec, record);
    return await this.store.transaction(async (tx) => {
      const batchId = validated.activationBarrierBatchId;
      if (batchId === undefined) throw postgresRegistryConflict(op, "direct-provisioned placement lacks its activation barrier batch");
      const batch = await tx.readRecord("shard_movement_batches", batchId, shardMovementBatchCodec, true);
      if (batch === undefined) throw postgresRegistryNotFound(op);
      if (!["planned", "executing"].includes(batch.state)) throw postgresRegistryConflict(op, "direct provisioning requires a planned/executing shard batch", batch.recordVersion);
      if (validated.ownerInstanceId !== batch.targetInstanceId || validated.shardId < batch.firstShardId || validated.shardId >= batch.firstShardId + batch.shardCount) {
        throw postgresRegistryConflict(op, "direct-provisioned placement does not belong to the batch target/range", batch.recordVersion);
      }
      if (!["inactive", "provisioning"].includes(validated.state) || validated.dataReadiness === "unknown") {
        throw postgresRegistryConflict(op, "direct-provisioned placement must be inactive/provisioning with verified data readiness", validated.recordVersion);
      }
      const plan = await tx.readRecord("redistribution_plans", batch.planId, redistributionPlanCodec, true);
      if (plan === undefined) throw postgresRegistryConflict(op, "shard batch plan is missing", batch.recordVersion);
      const assignment = await tx.readRecord("shard_assignments", assignmentKey(plan.namespaceId, validated.shardId), shardAssignmentCodec, true);
      if (assignment === undefined || assignment.activeBatchId !== batch.batchId || assignment.targetInstanceId !== batch.targetInstanceId) {
        throw postgresRegistryConflict(op, "shard assignment barrier does not match direct provisioning", assignment?.recordVersion);
      }
      const existingEntry = await tx.readIdempotency(`direct-placement:${validated.databaseId}`, idempotencyKey.length === 0 ? validated.databaseId : idempotencyKey);
      if (existingEntry !== undefined) {
        const existing = await tx.readRecord("placements", existingEntry.recordKey, placementRecordCodec);
        const currentBatch = await tx.readRecord("shard_movement_batches", batchId, shardMovementBatchCodec);
        if (existing !== undefined && currentBatch !== undefined) return { placement: existing, batch: currentBatch };
        throw postgresRegistryConflict(op, "direct-provision idempotency key resolved to missing records");
      }
      const existingPlacement = await tx.readRecord("placements", validated.databaseId, placementRecordCodec, true);
      if (existingPlacement !== undefined) throw postgresRegistryConflict(op, "placement already exists", validated.recordVersion);
      if (batch.items.some((item) => item.databaseId === validated.databaseId)) throw postgresRegistryConflict(op, "batch already contains database item", batch.recordVersion);
      const item: ShardMovementBatchItem = { databaseId: validated.databaseId, state: "completed", directProvisioned: true };
      const nextBatch = clonePostgresRegistryRecord(shardMovementBatchCodec, { ...batch, items: [...batch.items, item], updatedAt: postgresRegistryNow(), recordVersion: batch.recordVersion + 1n } as ShardMovementBatch);
      await tx.insertRecord("placements", validated.databaseId, placementRecordCodec, validated, op);
      await tx.updateRecordCas("shard_movement_batches", batch.batchId, batch.recordVersion, shardMovementBatchCodec, nextBatch, op);
      await tx.insertIdempotency({ scope: `direct-placement:${validated.databaseId}`, idempotencyKey: idempotencyKey.length === 0 ? validated.databaseId : idempotencyKey, recordTable: "placements", recordKey: validated.databaseId, createdAtUnixMs: Date.now() }, op);
      return { placement: validated, batch: nextBatch };
    });
  }
}
