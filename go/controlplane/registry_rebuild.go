package controlplane

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// ObservedDatabase is machine-local evidence discovered after control-plane
// registry loss. ClaimedOwnerEpoch is local evidence only; rebuild always
// advances it before any reconstructed placement can serve.
type ObservedDatabase struct {
	InstanceId         core.InstanceId
	DatabaseId         core.DatabaseId
	TenantKey          *core.TenantKey
	ShardId            int
	PhysicalShardIndex *int
	StorageURI         string
	SchemaFingerprint  *core.SchemaFingerprint
	ClaimedOwnerEpoch  int64
	DataReadiness      core.DataReadiness
	Complete           bool
}

type RegistryScanner interface {
	ScanInstance(ctx context.Context, instance core.InstanceRecord) ([]ObservedDatabase, error)
}

type RegistryRebuildReport struct {
	ScannedInstances   int
	Rebuilt            int
	Quarantined        int
	AmbiguousDatabases []core.DatabaseId
	Errors             []string
}

type RegistryRebuilder struct {
	Instances core.InstanceDirectory
	Store     core.OwnershipStore
	Scanner   RegistryScanner
	Audit     core.AuditSink
	Now       func() time.Time
}

func (r *RegistryRebuilder) now() time.Time {
	if r.Now != nil {
		return r.Now().UTC()
	}
	return time.Now().UTC()
}
func (r *RegistryRebuilder) audit(ctx context.Context, eventType string, outcome core.AuditOutcome) {
	if r.Audit == nil {
		return
	}
	if event, err := core.NewAuditEvent(eventType, "system:registry-rebuild", outcome, core.AuditPrivacyControlPlaneConfidential, r.now()); err == nil {
		_ = r.Audit.AppendAuditEvent(ctx, event)
	}
}

// Rebuild reconstructs placement authority from independently scanned machine
// evidence. Exactly one complete claimant is reactivated with an epoch strictly
// greater than its local claim. Any duplicate/incomplete evidence is placed in
// quarantine (or left absent when no claimant identity is usable) so rebuild
// never creates ambiguous active ownership.
func (r *RegistryRebuilder) Rebuild(ctx context.Context, namespaceId string) (*RegistryRebuildReport, error) {
	if r.Instances == nil || r.Store == nil || r.Scanner == nil {
		return nil, fmt.Errorf("registry rebuilder requires instances, ownership store, and scanner")
	}
	report := &RegistryRebuildReport{}
	observations := map[core.DatabaseId][]ObservedDatabase{}
	cursor := ""
	for {
		page, err := r.Instances.ListEligible(ctx, core.InstanceFilter{States: []core.InstanceState{core.InstanceActive}}, core.PageRequest{Cursor: cursor})
		if err != nil {
			return nil, err
		}
		for _, instance := range page.Items {
			report.ScannedInstances++
			found, err := r.Scanner.ScanInstance(ctx, instance)
			if err != nil {
				report.Errors = append(report.Errors, fmt.Sprintf("%s: %v", instance.InstanceId, err))
				continue
			}
			for _, observed := range found {
				if observed.DatabaseId == "" || observed.InstanceId == "" {
					observed.InstanceId = instance.InstanceId
				}
				observations[observed.DatabaseId] = append(observations[observed.DatabaseId], observed)
			}
		}
		if page.NextCursor == "" {
			break
		}
		cursor = page.NextCursor
	}
	ids := make([]string, 0, len(observations))
	for id := range observations {
		ids = append(ids, string(id))
	}
	sort.Strings(ids)
	for _, idText := range ids {
		databaseID := core.DatabaseId(idText)
		claims := observations[databaseID]
		complete := make([]ObservedDatabase, 0)
		maxEpoch := int64(0)
		for _, claim := range claims {
			// Zero means the machine has no durable pre-loss epoch evidence. Such a
			// claimant can never be safely reactivated because rebuild cannot prove
			// the reconstructed epoch is newer than every stale router/owner token.
			if claim.Complete && claim.ClaimedOwnerEpoch > 0 && claim.DataReadiness != core.DataReadinessUnknown && claim.StorageURI != "" && claim.InstanceId != "" {
				complete = append(complete, claim)
			}
			if claim.ClaimedOwnerEpoch > maxEpoch {
				maxEpoch = claim.ClaimedOwnerEpoch
			}
		}
		state := core.PlacementActive
		chosen := ObservedDatabase{}
		ambiguous := len(complete) != 1
		if ambiguous {
			state = core.PlacementQuarantined
			report.Quarantined++
			report.AmbiguousDatabases = append(report.AmbiguousDatabases, databaseID)
			if len(claims) == 0 {
				continue
			}
			chosen = claims[0]
		} else {
			chosen = complete[0]
			report.Rebuilt++
		}
		// Rebuild authority is always newer than local claims. This invalidates
		// stale routers/owners even when scans disagree about exact pre-loss epochs.
		epoch := maxEpoch + 1
		if epoch < 1 {
			epoch = 1
		}
		placement := core.PlacementRecord{DatabaseId: databaseID, TenantKey: chosen.TenantKey, ShardId: chosen.ShardId, PhysicalShardIndex: chosen.PhysicalShardIndex, OwnerInstanceId: chosen.InstanceId, OwnerEpoch: epoch, State: state, DataReadiness: chosen.DataReadiness, StorageUri: chosen.StorageURI, SchemaFingerprint: chosen.SchemaFingerprint}
		if ambiguous {
			placement.DataReadiness = core.DataReadinessUnknown
		}
		if existing, err := r.Store.GetPlacement(ctx, databaseID); err == nil {
			if existing.OwnerEpoch >= epoch {
				epoch = existing.OwnerEpoch + 1
			}
			_, err = r.Store.CompareAndSwapPlacement(ctx, databaseID, existing.RecordVersion, core.Transition{ExpectedState: string(existing.State), TargetState: string(state), Evidence: core.JSONObject{"ownerInstanceId": string(chosen.InstanceId), "ownerEpoch": epoch, "dataReadiness": string(placement.DataReadiness), "storageUri": chosen.StorageURI}})
			if err != nil {
				report.Errors = append(report.Errors, fmt.Sprintf("%s rebuild CAS: %v", databaseID, err))
			}
		} else {
			placement.OwnerEpoch = epoch
			if _, err := r.Store.CreatePlacement(ctx, placement, "registry-rebuild:"+string(databaseID)); err != nil {
				report.Errors = append(report.Errors, fmt.Sprintf("%s rebuild create: %v", databaseID, err))
			}
		}
	}
	if len(report.AmbiguousDatabases) != 0 {
		r.audit(ctx, "registry.rebuild.ambiguity-quarantined", core.AuditOutcomeFailure)
	} else {
		r.audit(ctx, "registry.rebuild.completed", core.AuditOutcomeSuccess)
	}
	return report, nil
}

type RebuiltPlacementResolution struct {
	DatabaseId       core.DatabaseId
	OwnerInstanceId  core.InstanceId
	DataReadiness    core.DataReadiness
	OperatorProofRef string
}

// ResolveQuarantinedPlacement is the explicit operator repair path for rebuild
// ambiguity. It never reuses the quarantined epoch: activation always advances
// OwnerEpoch again and requires a live target plus operator proof reference.
func (r *RegistryRebuilder) ResolveQuarantinedPlacement(ctx context.Context, input RebuiltPlacementResolution) (*core.PlacementRecord, error) {
	op := "controlplane.registry-rebuild.resolve"
	if r.Instances == nil || r.Store == nil {
		return nil, fmt.Errorf("registry rebuilder requires instances and ownership store")
	}
	if input.OperatorProofRef == "" {
		return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "operator proof reference is required to resolve rebuild ambiguity", false)
	}
	if input.DataReadiness != core.DataReadinessCopyVerified && input.DataReadiness != core.DataReadinessRestoreVerified && input.DataReadiness != core.DataReadinessLocalReady {
		return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "resolved placement lacks verified data readiness", false)
	}
	instance, err := r.Instances.GetInstance(ctx, input.OwnerInstanceId)
	if err != nil {
		return nil, err
	}
	if instance.State != core.InstanceActive {
		return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "resolved owner instance is not active", false)
	}
	placement, err := r.Store.GetPlacement(ctx, input.DatabaseId)
	if err != nil {
		return nil, err
	}
	if placement.State != core.PlacementQuarantined {
		return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "placement is not rebuild-quarantined", false).WithRecordVersion(placement.RecordVersion)
	}
	nextEpoch := placement.OwnerEpoch + 1
	return r.Store.CompareAndSwapPlacement(ctx, input.DatabaseId, placement.RecordVersion, core.Transition{ExpectedState: string(core.PlacementQuarantined), TargetState: string(core.PlacementActive), Evidence: core.JSONObject{"ownerInstanceId": string(input.OwnerInstanceId), "ownerEpoch": nextEpoch, "dataReadiness": string(input.DataReadiness)}})
}
