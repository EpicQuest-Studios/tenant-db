import { TenantDbError } from "../core/errors.js";
import type { DatabaseId, InstanceId, TenantKey } from "../core/ids.js";
import { assertPlacementActivation, assertOwnerEpoch, tenantLifecycleAdmissionError } from "../core/lifecycle-validation.js";
import type { OwnershipStore, TenantDirectory } from "../core/ports.js";

/** Backend-neutral data-plane ownership/lifecycle validator for SQLite distribution. */
export class OwnershipAccessValidator {
  constructor(
    private readonly directory: TenantDirectory,
    private readonly ownership: OwnershipStore,
    private readonly selfInstanceId: InstanceId,
  ) {}

  async validateDatabaseAccess(tenantKey: TenantKey, databaseId: DatabaseId, expectedOwnerEpoch?: bigint): Promise<void> {
    const op = "ownership.validateAccess";
    const tenant = await this.directory.getTenantByKey(tenantKey);
    const lifecycleError = tenantLifecycleAdmissionError(tenant.state, op);
    if (lifecycleError !== undefined) throw lifecycleError;
    if (tenant.databaseId !== databaseId) {
      throw new TenantDbError("OWNER_MOVED", { op, backend: "registry", retryable: false, message: "tenant database incarnation does not match directory" });
    }
    const placement = await this.ownership.resolvePlacement(databaseId);
    if (placement.tenantKey !== tenantKey) {
      throw new TenantDbError("OWNER_MOVED", { op, backend: "registry", retryable: false, message: "placement tenant incarnation mismatch", ownerEpoch: placement.ownerEpoch, recordVersion: placement.recordVersion });
    }
    assertPlacementActivation(placement, this.selfInstanceId, op);
    if (expectedOwnerEpoch !== undefined) assertOwnerEpoch(placement, expectedOwnerEpoch, op);
  }

  async validateSchemaMutation(databaseId: DatabaseId): Promise<void> {
    const placement = await this.ownership.resolvePlacement(databaseId);
    if (placement.schemaFreezeId !== undefined) {
      throw new TenantDbError("SCHEMA_FROZEN", { op: "ownership.validateSchemaMutation", backend: "registry", retryable: true, message: "schema is frozen by durable movement evidence", ownerEpoch: placement.ownerEpoch, recordVersion: placement.recordVersion });
    }
  }
}
