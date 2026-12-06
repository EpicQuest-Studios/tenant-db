import type { CallOptions } from "../core/call-options.js";
import { TenantDbError } from "../core/errors.js";
import { computePhysicalShardIndex, computeVirtualShard, deriveSqliteQueryPhysicalShard, sqliteQueryDatabaseId, validateShardNamespaceParameters, type DatabaseId, type InstanceId, type TenantId } from "../core/ids.js";
import type { InstanceDirectory, OwnershipStore, PlacementInvalidation, PlacementResolver, ResolvedPlacement, ResolvedTenant, TenantDirectory } from "../core/ports.js";
import type { PlacementNamespace, PlacementRecord } from "../core/records.js";

export { computePhysicalShardIndex, computeVirtualShard, deriveSqliteQueryPhysicalShard, sqliteQueryDatabaseId, validateShardNamespaceParameters };

export interface PlacementClock { readonly nowMilliseconds: () => number }

export interface CachedPlacementResolverOptions {
  readonly ownershipStore: OwnershipStore;
  readonly tenantDirectory: TenantDirectory;
  readonly instanceDirectory?: InstanceDirectory;
  readonly selfInstanceId: InstanceId;
  readonly namespaceId?: string;
  readonly cacheTtlMs?: number;
  readonly clock?: PlacementClock;
}

interface CacheEntry {
  readonly value: ResolvedPlacement;
  readonly expiresAtMs: number;
}

function registryInconsistent(op: string, message: string, placement: PlacementRecord): TenantDbError {
  return new TenantDbError("REGISTRY_CONFLICT", { op, backend: "registry", retryable: false, message, ownerEpoch: placement.ownerEpoch, recordVersion: placement.recordVersion });
}

/** Validate the ownership record invariants routing relies on; resolution never mutates authority. */
export function assertPlacementResolutionConsistent(placement: PlacementRecord, op = "placement.resolve"): void {
  if (placement.ownerEpoch < 1n) throw registryInconsistent(op, "owner epoch is not positive", placement);
  if (placement.state === "active" && placement.activeMovementId !== undefined) throw registryInconsistent(op, "active placement still references an active movement", placement);
  if (placement.state !== "quiesced" && placement.writeFenceId !== undefined && placement.state !== "moving-out" && placement.state !== "fenced" && placement.state !== "deleting") {
    throw registryInconsistent(op, "write fence is present in an inconsistent placement state", placement);
  }
  if (placement.activationBarrierBatchId !== undefined && placement.state === "active") throw registryInconsistent(op, "active placement retains a direct-provision activation barrier", placement);
}

/** Namespace-aware deterministic placement helpers required by SPEC.md §5.8. */
export class PlacementNamespaceGeometry {
  constructor(readonly namespace: PlacementNamespace) {
    validateShardNamespaceParameters(namespace);
  }
  virtualShardForTenant(tenantId: TenantId) { return computeVirtualShard(tenantId, this.namespace); }
  physicalForShard(shardId: number) { return deriveSqliteQueryPhysicalShard(shardId, this.namespace.queryPhysicalShardGroupSize); }
  physicalShardCount(): number { return this.namespace.virtualShardCount / this.namespace.queryPhysicalShardGroupSize; }
  groupRange(physicalShardIndex: number): { firstShardId: number; shardCount: number; databaseId: DatabaseId } {
    const shardCount = this.namespace.queryPhysicalShardGroupSize;
    if (!Number.isInteger(physicalShardIndex) || physicalShardIndex < 0 || physicalShardIndex >= this.physicalShardCount()) throw new TenantDbError("REGISTRY_CONFLICT", { op: "placement.groupRange", backend: "registry", retryable: false, message: "physical shard index is outside the namespace" });
    return { firstShardId: physicalShardIndex * shardCount, shardCount, databaseId: sqliteQueryDatabaseId(physicalShardIndex) };
  }
}

/** Fail-closed placement resolver with typed invalidation and owner-epoch aware cache entries. */
export class CachedPlacementResolver implements PlacementResolver {
  private readonly cache = new Map<string, CacheEntry>();
  private readonly ttl: number;
  private readonly clock: PlacementClock;

  constructor(private readonly options: CachedPlacementResolverOptions) {
    this.ttl = Math.max(0, options.cacheTtlMs ?? 250);
    this.clock = options.clock ?? { nowMilliseconds: () => Date.now() };
  }

  async resolveTenant(tenantId: TenantId, options?: CallOptions): Promise<ResolvedTenant> {
    const tenant = await this.options.tenantDirectory.getTenantById(tenantId, options);
    if (tenant.isolation === "sqlite-database" && tenant.databaseId !== undefined) {
      return { tenantKey: tenant.tenantKey, databaseId: tenant.databaseId, placement: await this.resolvePlacement(tenant.databaseId, options) };
    }
    if (tenant.isolation === "sqlite-query" && tenant.physicalShardIndex !== undefined) {
      const namespace = await this.options.ownershipStore.getPlacementNamespace(tenant.namespaceId ?? this.options.namespaceId ?? "default", options);
      const geometry = new PlacementNamespaceGeometry(namespace);
      const group = geometry.groupRange(tenant.physicalShardIndex);
      return { tenantKey: tenant.tenantKey, databaseId: group.databaseId, placement: await this.resolvePlacement(group.databaseId, options) };
    }
    return { tenantKey: tenant.tenantKey, ...(tenant.databaseId === undefined ? {} : { databaseId: tenant.databaseId }) };
  }

  async resolvePlacement(databaseId: DatabaseId, options?: CallOptions): Promise<ResolvedPlacement> {
    const now = this.clock.nowMilliseconds();
    const cached = this.cache.get(databaseId);
    if (cached !== undefined && cached.expiresAtMs > now) return cached.value;
    const placement = await this.options.ownershipStore.resolvePlacement(databaseId, options);
    assertPlacementResolutionConsistent(placement);
    if (cached !== undefined && placement.ownerEpoch < cached.value.ownerEpoch) throw registryInconsistent("placement.resolve", "owner epoch regressed below a cached epoch", placement);
    let endpoint: string | undefined;
    if (this.options.instanceDirectory !== undefined) {
      endpoint = await this.options.instanceDirectory.getInstance(placement.ownerInstanceId, options).then((instance) => instance.endpoint, () => undefined);
    }
    const value: ResolvedPlacement = {
      databaseId,
      ownerInstanceId: placement.ownerInstanceId,
      ownerEpoch: placement.ownerEpoch,
      placementState: placement.state,
      dataReadiness: placement.dataReadiness,
      ...(placement.activationBarrierBatchId === undefined ? {} : { activationBarrierBatchId: placement.activationBarrierBatchId }),
      recordVersion: placement.recordVersion,
      location: placement.ownerInstanceId === this.options.selfInstanceId ? "local" : "remote",
      ...(endpoint === undefined ? {} : { endpoint }),
    };
    if (this.ttl > 0) this.cache.set(databaseId, { value, expiresAtMs: now + this.ttl });
    return value;
  }

  async invalidate(databaseId: DatabaseId, invalidation: PlacementInvalidation): Promise<void> {
    const cached = this.cache.get(databaseId);
    if (cached === undefined) return;
    switch (invalidation.kind) {
      case "minimum-record-version":
        if (cached.value.recordVersion < invalidation.recordVersion) this.cache.delete(databaseId);
        return;
      case "minimum-owner-epoch":
        if (cached.value.ownerEpoch < invalidation.ownerEpoch) this.cache.delete(databaseId);
        return;
      case "terminal-state":
        if (cached.value.placementState !== invalidation.state) this.cache.delete(databaseId);
        return;
    }
  }

  clearCache(): void { this.cache.clear(); }
}

export const PLACEMENT_MODULE = "placement" as const;
