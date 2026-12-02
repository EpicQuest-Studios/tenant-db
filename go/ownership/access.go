package ownership

import (
	"context"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// StaticAccessValidator is the backend-neutral lifecycle/ownership admission
// validator for embedded/static ownership. It reads only portable control-plane
// contracts and is side-effect-free; engine adapters invoke it before handle
// acquisition and again at operation/transaction continuations.
type StaticAccessValidator struct {
	Directory  core.TenantDirectory
	Ownership  core.OwnershipStore
	InstanceID core.InstanceId
}

func lifecycleError(op string, state core.TenantLifecycleState) error {
	switch state {
	case core.TenantActive:
		return nil
	case core.TenantProvisioning:
		return core.NewError(core.ErrorCodeTenantProvisioning, op, "tenant is provisioning", true)
	case core.TenantSuspended:
		return core.NewError(core.ErrorCodeTenantSuspended, op, "tenant is suspended", false)
	case core.TenantArchiving:
		return core.NewError(core.ErrorCodeTenantStateConflict, op, "tenant is archiving", true)
	case core.TenantArchived:
		return core.NewError(core.ErrorCodeTenantArchived, op, "tenant is archived", false)
	case core.TenantRestoring:
		return core.NewError(core.ErrorCodeTenantRestoring, op, "tenant is restoring", true)
	case core.TenantDeleting:
		return core.NewError(core.ErrorCodeTenantDeleting, op, "tenant is deleting", true)
	case core.TenantDeleted, core.TenantPurging, core.TenantPurged:
		return core.NewError(core.ErrorCodeTenantDeleted, op, "tenant is deleted", false)
	case core.TenantErasing:
		return core.NewError(core.ErrorCodeTenantErasing, op, "tenant is erasing", true)
	case core.TenantErased:
		return core.NewError(core.ErrorCodeTenantErased, op, "tenant is erased", false)
	default:
		return core.NewError(core.ErrorCodeTenantStateConflict, op, "tenant state does not admit access", true)
	}
}

// ValidateDatabaseAccess validates lifecycle state, placement owner identity,
// owner epoch/fence state, and tenant/database incarnation coherence. The
// expected epoch is optional because manager generations are not owner epochs;
// engine callers pass 0 when they only need current-authority validation.
func (v StaticAccessValidator) ValidateDatabaseAccess(ctx context.Context, tenantKey core.TenantKey, databaseID core.DatabaseId, expectedOwnerEpoch int64) error {
	op := "ownership.validate"
	if v.Directory == nil || v.Ownership == nil || v.InstanceID == "" {
		return core.NewError(core.ErrorCodeOwnerNotFound, op, "static ownership validator is incompletely configured", false)
	}
	tenant, err := v.Directory.GetTenantByKey(ctx, tenantKey)
	if err != nil {
		return err
	}
	if err := lifecycleError(op, tenant.State); err != nil {
		return err
	}
	if tenant.DatabaseId == nil || *tenant.DatabaseId != databaseID {
		return core.NewError(core.ErrorCodeOwnerMoved, op, "tenant database incarnation moved", false)
	}
	placement, err := v.Ownership.ResolvePlacement(ctx, databaseID)
	if err != nil {
		return err
	}
	if placement.TenantKey == nil || *placement.TenantKey != tenantKey {
		return core.NewError(core.ErrorCodeOwnerMoved, op, "placement tenant incarnation mismatch", false)
	}
	if placement.OwnerInstanceId != v.InstanceID {
		return core.NewError(core.ErrorCodeOwnerMoved, op, "database is owned by another instance", false).WithOwnerEpoch(placement.OwnerEpoch)
	}
	if expectedOwnerEpoch > 0 && placement.OwnerEpoch != expectedOwnerEpoch {
		if placement.OwnerEpoch > expectedOwnerEpoch {
			return core.NewError(core.ErrorCodeStaleEpoch, op, "database owner epoch is stale", false).WithOwnerEpoch(placement.OwnerEpoch)
		}
		return core.NewError(core.ErrorCodeOwnerMoved, op, "database owner epoch regressed", false).WithOwnerEpoch(placement.OwnerEpoch)
	}
	if placement.State != core.PlacementActive || placement.TargetInstanceId != nil || placement.ActiveMovementId != nil || placement.WriteFenceId != nil {
		return core.NewError(core.ErrorCodeOwnerFenced, op, "database is fenced or not actively owned", false).WithOwnerEpoch(placement.OwnerEpoch)
	}
	return nil
}

// ValidateSchemaMutation validates that DDL/schema reconciliation is not under
// a durable schema freeze. It is intentionally separate from write admission:
// a write fence blocks all writes, while a schema freeze blocks only schema work.
func (v StaticAccessValidator) ValidateSchemaMutation(ctx context.Context, databaseID core.DatabaseId) error {
	op := "ownership.validateSchema"
	if v.Ownership == nil {
		return core.NewError(core.ErrorCodeOwnerNotFound, op, "static ownership validator is incompletely configured", false)
	}
	placement, err := v.Ownership.ResolvePlacement(ctx, databaseID)
	if err != nil {
		return err
	}
	if placement.SchemaFreezeId != nil {
		return core.NewError(core.ErrorCodeSchemaFrozen, op, "schema is frozen by durable ownership evidence", true)
	}
	return nil
}
