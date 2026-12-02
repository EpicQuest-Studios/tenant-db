import path from "node:path";
import type { InstanceId } from "../core/ids.js";
import type { ReplicationAdapter } from "../core/ports.js";
import { epochMillisecondsToTimestamp } from "../core/timestamps.js";
import { EmbeddedOwnershipStore } from "../ownership/embedded-ownership-store.js";
import { EmbeddedTenantDirectory } from "./embedded-tenant-directory.js";
import { SqliteTenantRuntime, type SqliteTenantRuntimeOptions } from "../sqlite/runtime.js";
import { SqliteEmbeddedRegistryPersistence } from "../sqlite/embedded-registry.js";
import type { SqliteEngineOptions } from "../sqlite/types.js";

export interface StandaloneSqliteRuntimeOptions extends SqliteEngineOptions {
  readonly storageRoot: string;
  readonly instanceId: InstanceId;
  readonly namespaceId?: string;
  readonly virtualShardCount?: number;
  readonly replicationAdapter?: Pick<ReplicationAdapter, "ownedObjects">;
  readonly replicationTechnologyVersion?: string;
}

export interface StandaloneSqliteRuntime {
  readonly runtime: SqliteTenantRuntime;
  readonly tenantDirectory: EmbeddedTenantDirectory;
  readonly ownershipStore: EmbeddedOwnershipStore;
}



const bigintSeedFields = new Set(["recordVersion","lifecycleGeneration","ownerEpoch","targetSchemaVersion","minimumToleratedSchemaVersion","appliedSchemaVersion","writeFenceSequence","sourceOwnerEpoch","targetOwnerEpoch","sourceWriteFenceSequence","targetWriteFenceSequence"]);
function reviveSeedRecord(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(reviveSeedRecord);
  if (typeof value === "object" && value !== null) {
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, bigintSeedFields.has(key) && typeof item === "string" && /^(?:0|-?[1-9]\d*)$/.test(item) ? BigInt(item) : reviveSeedRecord(item)]));
  }
  return value;
}

type SnapshotDirectory = EmbeddedTenantDirectory & { snapshot(): Record<string, readonly object[]> };
type SnapshotOwnership = EmbeddedOwnershipStore & { snapshot(): Record<string, readonly object[]> };

function rows(records: readonly object[], key: (record: never) => string): {key:string;record:object}[] {
  return records.map((record) => ({ key: key(record as never), record }));
}

function persistAll(persistence: SqliteEmbeddedRegistryPersistence, directory: EmbeddedTenantDirectory, ownership: EmbeddedOwnershipStore): void {
  const tenant = directory.snapshot();
  const owner = ownership.snapshot();
  persistence.replaceAll({
    tenant_records: rows(tenant.tenants ?? [], (r: any) => r.tenantKey),
    lifecycle_operations: rows(tenant.lifecycleOperations ?? [], (r: any) => r.operationId),
    artifact_records: rows(tenant.artifacts ?? [], (r: any) => r.artifactId),
    download_grants: rows(tenant.downloadGrants ?? [], (r: any) => r.grantId),
    erasure_records: rows(tenant.erasures ?? [], (r: any) => r.erasureId),
    retention_policies: rows(tenant.retentionPolicies ?? [], (r: any) => r.retentionClass),
    legal_holds: rows(tenant.legalHolds ?? [], (r: any) => r.legalHoldId),
    schema_units: rows(tenant.schemaUnits ?? [], (r: any) => r.schemaUnitId),
    placement_namespaces: rows(owner.namespaces ?? [], (r: any) => r.namespaceId),
    shard_assignments: rows(owner.shardAssignments ?? [], (r: any) => `${r.namespaceId}/${r.shardId}`),
    physical_shards: rows(owner.physicalShards ?? [], (r: any) => `${r.namespaceId}/${r.physicalShardIndex}`),
    placements: rows(owner.placements ?? [], (r: any) => r.databaseId),
    movements: rows(owner.movements ?? [], (r: any) => r.movementId),
    redistribution_plans: rows(owner.redistributionPlans ?? [], (r: any) => r.planId),
    shard_movement_batches: rows(owner.shardMovementBatches ?? [], (r: any) => r.batchId),
  }, [...(tenant.idempotency ?? []), ...(owner.idempotency ?? [])]);
}

const directoryMutations = new Set(["createTenant","compareAndSwapTenant","createLifecycleOperation","compareAndSwapLifecycleOperation","putArtifactRecord","compareAndSwapArtifact","createDownloadGrant","compareAndSwapDownloadGrant","putErasureRecord","compareAndSwapErasure","putRetentionPolicy","putLegalHold","compareAndSwapLegalHold","putSchemaUnit","compareAndSwapSchemaUnit"]);
const ownershipMutations = new Set(["createPlacementNamespace","initializeShardAssignment","compareAndSwapShardAssignment","createPhysicalShard","compareAndSwapPhysicalShard","createPlacement","compareAndSwapPlacement","createMovement","compareAndSwapMovement","createRedistributionPlan","compareAndSwapRedistributionPlan","createShardMovementBatch","compareAndSwapShardMovementBatch","commitMovement","commitShardBatch"]);

function persisting<T extends object>(target: T, names: Set<string>, persist: () => void): T {
  return new Proxy(target, {
    get(object, property, receiver) {
      const value = Reflect.get(object, property, receiver);
      if (typeof value !== "function" || typeof property !== "string" || !names.has(property)) return value;
      return async (...args: unknown[]) => {
        const result = await Reflect.apply(value, object, args);
        persist();
        return result;
      };
    },
  });
}

const directoryIdempotencyTables = new Set(["tenant_records", "lifecycle_operations", "download_grants", "erasure_records"]);
const ownershipIdempotencyTables = new Set(["placement_namespaces", "shard_assignments", "physical_shards", "placements", "movements", "redistribution_plans", "shard_movement_batches"]);

/**
 * Standalone-single-process composition root. Registry records are durable in
 * the local SQLite control-plane registry; tenant database bytes and metadata
 * are the durable local data-plane state in this profile.
 */
export function createStandaloneSqliteRuntime(options: StandaloneSqliteRuntimeOptions): StandaloneSqliteRuntime {
  const namespaceId = options.namespaceId ?? "default";
  const virtualShardCount = options.virtualShardCount ?? 1024;
  const createdAt = epochMillisecondsToTimestamp(Date.now());
  const persistence = new SqliteEmbeddedRegistryPersistence(path.join(options.storageRoot, "controlplane", "registry.db"));
  const read = (table: string) => persistence.readTable(table).map((row) => reviveSeedRecord(row)) as never[];
  const registryIdempotency = persistence.readIdempotency();
  const tenantDirectoryBase = new EmbeddedTenantDirectory({
    tenants: read("tenant_records"), lifecycleOperations: read("lifecycle_operations"), artifacts: read("artifact_records"),
    downloadGrants: read("download_grants"), erasures: read("erasure_records"), retentionPolicies: read("retention_policies"),
    legalHolds: read("legal_holds"), schemaUnits: read("schema_units"),
    idempotency: registryIdempotency.filter((entry) => directoryIdempotencyTables.has(entry.recordTable)),
  });
  const namespaceRows = read("placement_namespaces");
  const ownershipStoreBase = new EmbeddedOwnershipStore({
    namespaces: namespaceRows.length === 0 ? [{
      namespaceId, virtualShardCount, queryPhysicalShardGroupSize: 64, hashAlgorithm: "sha256-first8be-mod-v", hashVersion: 1,
      state: "active", createdAt, recordVersion: 1n,
    }] : namespaceRows,
    shardAssignments: read("shard_assignments"), physicalShards: read("physical_shards"), placements: read("placements"),
    movements: read("movements"), redistributionPlans: read("redistribution_plans"), shardMovementBatches: read("shard_movement_batches"),
    idempotency: registryIdempotency.filter((entry) => ownershipIdempotencyTables.has(entry.recordTable)),
  });
  const persist = () => persistAll(persistence, tenantDirectoryBase, ownershipStoreBase);
  persist();
  const tenantDirectory = persisting(tenantDirectoryBase, directoryMutations, persist);
  const ownershipStore = persisting(ownershipStoreBase, ownershipMutations, persist);
  const runtimeOptions: SqliteTenantRuntimeOptions = {
    ...options,
    namespaceId,
    virtualShardCount,
    tenantDirectory,
    ownershipStore,
  };
  const runtime = new SqliteTenantRuntime(runtimeOptions);
  const closeRuntime = runtime.close.bind(runtime);
  let registryClosed = false;
  runtime.close = async (callOptions) => { try { await closeRuntime(callOptions); } finally { if (!registryClosed) { registryClosed = true; persistence.close(); } } };
  return { runtime, tenantDirectory, ownershipStore };
}
