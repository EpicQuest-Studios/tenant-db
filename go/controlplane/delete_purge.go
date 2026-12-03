package controlplane

import (
	"context"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// DeleteOptions adds the durable/idempotent lifecycle boundary around the
// Phase-1 verified-close/file-set quarantine implementation.
type DeleteOptions struct {
	RetentionClass string
	RetentionFor   time.Duration
	Inventory      *core.TenantDataInventory
	ActorRef       string
	Reason         string
}

type DeleteResult struct {
	Operation core.LifecycleOperationRecord
	Tenant    core.TenantRecord
}

// DeleteTenantWithOptions is the canonical Phase-2 operational deletion API.
// DATABASE mode fences/drains/verified-closes and quarantines .db/-wal/-shm as
// one file set. sqlite-query mode performs inventory-driven row deletion and a
// lifecycle tombstone; it never quarantines the shared physical shard.
func (s *Standalone) DeleteTenantWithOptions(ctx context.Context, tenantKey core.TenantKey, options DeleteOptions, idempotencyKey string) (*DeleteResult, error) {
	tenant, err := s.Store.GetTenantByKey(ctx, tenantKey)
	if err != nil {
		return nil, err
	}
	if tenant.Isolation == core.IsolationSQLiteQuery && options.Inventory == nil {
		return nil, core.NewError(core.ErrorCodePrivacyInventoryMissing, "controlplane.tenant.delete", "sqlite-query deletion requires a versioned tenant data inventory", false)
	}
	operation, err := s.beginLifecycleOperation(ctx, tenantKey, core.LifecycleOperationDelete, idempotencyKey, options.ActorRef, options.Reason, core.TenantDeleted, core.JSONObject{})
	if err != nil {
		return nil, err
	}
	var deletedTenant *core.TenantRecord
	finalOperation, runErr := s.runLifecycleOperation(ctx, operation, func(opCtx context.Context, operation *core.LifecycleOperationRecord) ([]core.ArtifactId, core.JSONObject, error) {
		checkpoint := operation.Checkpoint
		if checkpoint == nil {
			checkpoint = core.JSONObject{}
		}
		current, err := s.Store.GetTenantByKey(opCtx, tenantKey)
		if err != nil {
			return nil, checkpoint, err
		}
		if options.RetentionClass != "" || options.RetentionFor != 0 {
			retentionClass := options.RetentionClass
			if retentionClass == "" {
				retentionClass = "operational-delete"
			}
			retentionUntil := time.Now().UTC().Add(options.RetentionFor).Truncate(time.Millisecond)
			evidence := map[string]any{"retentionClass": retentionClass}
			if options.RetentionFor != 0 {
				evidence["retentionUntil"] = retentionUntil.Format("2006-01-02T15:04:05.000Z")
			}
			current, err = s.Store.CompareAndSwapTenant(opCtx, tenantKey, current.RecordVersion, core.Transition{Evidence: evidence})
			if err != nil {
				return nil, checkpoint, err
			}
		}
		if current.Isolation == core.IsolationSQLiteQuery {
			if current.State != core.TenantDeleting && current.State != core.TenantDeleted {
				current, err = s.Store.CompareAndSwapTenant(opCtx, tenantKey, current.RecordVersion, core.Transition{TargetState: string(core.TenantDeleting)})
				if err != nil {
					return nil, checkpoint, err
				}
			}
			if _, err := s.DeleteQueryTenantRows(opCtx, tenantKey, *options.Inventory); err != nil {
				return nil, checkpoint, err
			}
			latest, err := s.Store.GetTenantByKey(opCtx, tenantKey)
			if err != nil {
				return nil, checkpoint, err
			}
			if latest.State == core.TenantDeleting {
				latest, err = s.Store.CompareAndSwapTenant(opCtx, tenantKey, latest.RecordVersion, core.Transition{ExpectedState: string(core.TenantDeleting), TargetState: string(core.TenantDeleted)})
				if err != nil {
					return nil, checkpoint, err
				}
			}
			deletedTenant = latest
		} else {
			deleted, err := s.deleteTenantFileSetInternal(opCtx, tenantKey, options.Reason)
			if err != nil {
				return nil, checkpoint, err
			}
			deletedTenant = deleted
		}
		_ = s.emitAudit(opCtx, "tenant.delete.completed", operation.ActorRef, core.AuditOutcomeSuccess, core.AuditPrivacyControlPlaneConfidential, map[string]any{"operationId": string(operation.OperationId), "tenantKey": string(tenantKey)})
		return nil, checkpoint, nil
	})
	if runErr != nil {
		return nil, runErr
	}
	if deletedTenant == nil {
		deletedTenant, err = s.Store.GetTenantByKey(ctx, tenantKey)
		if err != nil {
			return nil, err
		}
	}
	return &DeleteResult{Operation: *finalOperation, Tenant: *deletedTenant}, nil
}
