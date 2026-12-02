import { TenantDbError } from "./errors.js";
import type { InstanceId } from "./ids.js";
import type { PlacementRecord, TenantLifecycleState } from "./records.js";

/** Validate SPEC.md §10.2 placement admission at an ownership boundary. */
export function assertPlacementActivation(
  placement: PlacementRecord,
  selfInstanceId: InstanceId,
  op = "ownership.activate",
): void {
  if (placement.ownerInstanceId !== selfInstanceId) {
    throw new TenantDbError("OWNER_MOVED", {
      op,
      retryable: false,
      message: "placement is owned by a different instance",
      ownerEpoch: placement.ownerEpoch,
      recordVersion: placement.recordVersion,
    });
  }
  if (placement.activationBarrierBatchId !== undefined) {
    throw new TenantDbError("PROVISIONING_BLOCKED", {
      op,
      retryable: true,
      message: "placement has an unresolved direct-provisioning activation barrier",
      ownerEpoch: placement.ownerEpoch,
      recordVersion: placement.recordVersion,
    });
  }
  if (placement.writeFenceId !== undefined || placement.state === "quiesced") {
    throw new TenantDbError("OWNER_FENCED", {
      op,
      retryable: false,
      message: "placement is write-fenced or quiesced",
      ownerEpoch: placement.ownerEpoch,
      recordVersion: placement.recordVersion,
    });
  }
  if (!["inactive", "active", "moving-out"].includes(placement.state)) {
    throw new TenantDbError("OWNER_FENCED", {
      op,
      retryable: false,
      message: "placement state does not admit tenant traffic",
      ownerEpoch: placement.ownerEpoch,
      recordVersion: placement.recordVersion,
      details: { placementState: placement.state },
    });
  }
  if (placement.dataReadiness === "unknown") {
    throw new TenantDbError("RESTORE_FAILED", {
      op,
      retryable: false,
      message: "placement has no verified data-readiness evidence",
      ownerEpoch: placement.ownerEpoch,
      recordVersion: placement.recordVersion,
    });
  }
}

export function assertOwnerEpoch(placement: PlacementRecord, presentedOwnerEpoch: bigint, op = "ownership.validateEpoch"): void {
  if (placement.ownerEpoch !== presentedOwnerEpoch) {
    const stale = presentedOwnerEpoch < placement.ownerEpoch;
    throw new TenantDbError(stale ? "STALE_EPOCH" : "OWNER_FENCED", {
      op,
      retryable: false,
      message: stale ? "presented owner epoch is stale" : "presented owner epoch is not the committed epoch",
      ownerEpoch: placement.ownerEpoch,
      recordVersion: placement.recordVersion,
    });
  }
}

/** Map tenant lifecycle states to the stable data-plane admission error. */
export function tenantLifecycleAdmissionError(state: TenantLifecycleState, op: string): TenantDbError | undefined {
  switch (state) {
    case "active":
      return undefined;
    case "provisioning":
      return new TenantDbError("TENANT_PROVISIONING", { op, retryable: true, message: "tenant is still provisioning" });
    case "suspended":
      return new TenantDbError("TENANT_SUSPENDED", { op, retryable: false, message: "tenant is suspended" });
    case "archived":
      return new TenantDbError("TENANT_ARCHIVED", { op, retryable: false, message: "tenant is archived" });
    case "restoring":
      return new TenantDbError("TENANT_RESTORING", { op, retryable: true, message: "tenant is restoring" });
    case "deleting":
      return new TenantDbError("TENANT_DELETING", { op, retryable: false, message: "tenant is deleting" });
    case "deleted":
    case "purging":
    case "purged":
      return new TenantDbError("TENANT_DELETED", { op, retryable: false, message: "tenant is operationally deleted" });
    case "erasing":
      return new TenantDbError("TENANT_ERASING", { op, retryable: false, message: "tenant erasure is in progress" });
    case "erased":
      return new TenantDbError("TENANT_ERASED", { op, retryable: false, message: "tenant incarnation is erased" });
    case "archiving":
      return new TenantDbError("TENANT_STATE_CONFLICT", { op, retryable: false, message: "tenant archive operation is in progress" });
  }
}

export function assertTenantLifecycleAdmission(state: TenantLifecycleState, op: string): void {
  const error = tenantLifecycleAdmissionError(state, op);
  if (error !== undefined) {
    throw error;
  }
}
