import { TenantDbError } from "../core/errors.js";
import type { DatabaseId } from "../core/ids.js";
import type { TenantDirectory } from "../core/ports.js";
import type { SchemaReconciliationBarrier } from "./movement-controller.js";

/**
 * Directory-backed reconciliation barrier. SQLite database tenants use
 * sqlite-db/<databaseId>; physical shard tenants use sqlite-shard/<databaseId>.
 * Active claim/reconcile/verify work must finish before the first movement snapshot.
 */
export class DirectorySchemaReconciliationBarrier implements SchemaReconciliationBarrier {
  constructor(private readonly directory: Pick<TenantDirectory, "getSchemaUnit">) {}

  async assertNoActiveReconciliation(databaseId: DatabaseId): Promise<void> {
    const active: string[] = [];
    for (const schemaUnitId of [`sqlite-db/${databaseId}`, `sqlite-shard/${databaseId}`]) {
      try {
        const unit = await this.directory.getSchemaUnit(schemaUnitId);
        if (["claimed", "reconciling", "verifying"].includes(unit.state)) active.push(`${schemaUnitId}:${unit.state}`);
      } catch (error) {
        if (error instanceof TenantDbError && (error.code === "REGISTRY_CONFLICT" || error.code === "TENANT_NOT_FOUND")) continue;
        throw error;
      }
    }
    if (active.length > 0) {
      throw new TenantDbError("MOVEMENT_BLOCKED", {
        op: "controlplane.schemaReconciliationBarrier",
        backend: "registry",
        retryable: true,
        message: `schema reconciliation is active and must finish before movement snapshot: ${active.join(",")}`,
      });
    }
  }
}
