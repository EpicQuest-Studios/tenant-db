package controlplane

import (
	"context"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// InstanceDrainReport is control-plane evidence for the drain lifecycle. It is
// intentionally separate from heartbeat liveness: heartbeats never prove death.
type InstanceDrainReport struct {
	Instance              core.InstanceRecord       `json:"instance"`
	OwnedPlacements       []core.PlacementRecord    `json:"ownedPlacements"`
	IncompleteMovements   []core.MovementRecord     `json:"incompleteMovements"`
	OwnedShardAssignments []core.ShardAssignment    `json:"ownedShardAssignments"`
	UncommittedBatches    []core.ShardMovementBatch `json:"uncommittedBatches"`
}

// BeginInstanceDrain durably marks the instance draining and scans ownership
// obligations. It does not pretend scan+mark are one distributed transaction;
// local SQLite callers use the same embedded store file and recovery scanner is
// idempotent after crashes.
func BeginInstanceDrain(ctx context.Context, store core.OwnershipStore, instances core.InstanceDirectory, instanceID core.InstanceId) (*InstanceDrainReport, error) {
	instance, err := instances.GetInstance(ctx, instanceID)
	if err != nil {
		return nil, err
	}
	if instance.State != core.InstanceDraining && instance.State != core.InstanceOffline && instance.State != core.InstanceDecommissioned {
		instance, err = instances.MarkDraining(ctx, instanceID, instance.RecordVersion)
		if err != nil {
			return nil, err
		}
	}
	return ScanInstanceRecovery(ctx, store, instanceID)
}

func collectRegistryPages[T any](fetch func(core.PageRequest) (*core.Page[T], error)) ([]T, error) {
	out := make([]T, 0)
	cursor := ""
	for {
		limit := 500
		page, err := fetch(core.PageRequest{Limit: &limit, Cursor: cursor})
		if err != nil {
			return nil, err
		}
		out = append(out, page.Items...)
		if page.NextCursor == "" {
			return out, nil
		}
		cursor = page.NextCursor
	}
}

// ScanInstanceRecovery is the idempotent restart/crash scanner. It returns
// obligations rather than silently unfreezing sources or activating targets;
// resolution requires terminal commit/abort evidence or operator attestation.
func ScanInstanceRecovery(ctx context.Context, store core.OwnershipStore, instanceID core.InstanceId) (*InstanceDrainReport, error) {
	placements, err := collectRegistryPages(func(page core.PageRequest) (*core.Page[core.PlacementRecord], error) {
		return store.ListPlacements(ctx, core.PlacementFilter{OwnerInstanceId: &instanceID}, page)
	})
	if err != nil {
		return nil, err
	}
	movements, err := collectRegistryPages(func(page core.PageRequest) (*core.Page[core.MovementRecord], error) {
		return store.ListMovements(ctx, core.MovementFilter{}, page)
	})
	if err != nil {
		return nil, err
	}
	assignments, err := collectRegistryPages(func(page core.PageRequest) (*core.Page[core.ShardAssignment], error) {
		return store.ListShardAssignments(ctx, core.ShardAssignmentFilter{Owner: &instanceID}, page)
	})
	if err != nil {
		return nil, err
	}
	batches, err := collectRegistryPages(func(page core.PageRequest) (*core.Page[core.ShardMovementBatch], error) {
		return store.ListShardMovementBatches(ctx, core.ShardMovementBatchFilter{}, page)
	})
	if err != nil {
		return nil, err
	}
	report := &InstanceDrainReport{Instance: core.InstanceRecord{InstanceId: instanceID}}
	for _, movement := range movements {
		if movement.SourceInstanceId == instanceID && movement.State != core.MovementCompleted && movement.State != core.MovementAborted && movement.State != core.MovementFailed {
			report.IncompleteMovements = append(report.IncompleteMovements, movement)
		}
	}
	report.OwnedPlacements = placements
	report.OwnedShardAssignments = assignments
	for _, batch := range batches {
		if batch.SourceInstanceId == instanceID && batch.State != core.ShardMovementBatchCommitted && batch.State != core.ShardMovementBatchAborted && batch.State != core.ShardMovementBatchFailed {
			report.UncommittedBatches = append(report.UncommittedBatches, batch)
		}
	}
	if dir, ok := store.(core.InstanceDirectory); ok {
		if instance, err := dir.GetInstance(ctx, instanceID); err == nil {
			report.Instance = *instance
		}
	}
	return report, nil
}

// ValidateRestoreFailoverAttestation implements the operator-attestation gate:
// heartbeats/suspected unavailability are never sufficient proof of source death
// and automatic-with-rpo-ack is not a safe default.
func ValidateRestoreFailoverAttestation(evidence core.AttestationEvidence) error {
	if err := evidence.Validate(); err != nil {
		return err
	}
	switch evidence.Kind {
	case core.AttestationOperatorApproved, core.AttestationOrchestratorDeleted, core.AttestationStorageDetached, core.AttestationInstanceTerminated:
	default:
		return core.NewError(core.ErrorCodeMovementBlocked, "controlplane.instance.attestation", "restore failover requires explicit non-reversible source-death attestation", false)
	}
	if evidence.Reversible {
		return core.NewError(core.ErrorCodeMovementBlocked, "controlplane.instance.attestation", "reversible evidence cannot attest source death", false)
	}
	if evidence.ExpiresAt != nil && !evidence.ExpiresAt.After(time.Now().UTC()) {
		return core.NewError(core.ErrorCodeMovementBlocked, "controlplane.instance.attestation", "source-death attestation is expired", false)
	}
	return nil
}

// AttestInstanceDecommissioned validates proof shape before delegating durable
// attestation to the instance directory.
func AttestInstanceDecommissioned(ctx context.Context, instances core.InstanceDirectory, instanceID core.InstanceId, evidence core.AttestationEvidence) (*core.InstanceRecord, error) {
	if err := ValidateRestoreFailoverAttestation(evidence); err != nil {
		return nil, err
	}
	return instances.AttestDecommissioned(ctx, instanceID, evidence)
}
