package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func instanceKey(id core.InstanceId) string { return string(id) }

func instanceNotFound(op string) *core.Error {
	return typedNotFound(core.ErrorCodeOwnerNotFound, op, "instance record not found")
}

func validateAttestationForFailover(evidence core.AttestationEvidence) error {
	op := "sqlite.registry.attestDecommissioned"
	if err := evidence.Validate(); err != nil {
		return err
	}
	if err := evidence.Kind.Validate(); err != nil {
		return err
	}
	if evidence.Reversible {
		return core.NewError(core.ErrorCodeMovementBlocked, op, "reversible evidence is not source-death attestation", false)
	}
	if evidence.Kind == core.AttestationHeartbeatTimeoutSuspect {
		return core.NewError(core.ErrorCodeMovementBlocked, op, "heartbeat timeout is liveness suspicion and never proves source death", false)
	}
	if evidence.ExpiresAt != nil && !time.Now().UTC().Before(*evidence.ExpiresAt) {
		return core.NewError(core.ErrorCodeMovementBlocked, op, "decommission attestation is expired", false)
	}
	return nil
}

func attestationObject(evidence core.AttestationEvidence) core.JSONObject {
	out := core.JSONObject{
		"kind":         string(evidence.Kind),
		"authorityRef": evidence.AuthorityRef,
		"createdAt":    evidence.CreatedAt.UTC().Format(time.RFC3339Nano),
		"reversible":   evidence.Reversible,
	}
	if evidence.ProofRef != nil {
		out["proofRef"] = *evidence.ProofRef
	}
	if evidence.ExpiresAt != nil {
		out["expiresAt"] = evidence.ExpiresAt.UTC().Format(time.RFC3339Nano)
	}
	return out
}

// RegisterInstance registers or re-registers one logical instance incarnation.
// A draining/decommissioned instance is never silently resurrected by a process
// boot; operators must explicitly repair or replace that control-plane state.
func (s *EmbeddedStore) RegisterInstance(ctx context.Context, record core.InstanceRecord) (*core.InstanceRecord, error) {
	op := "sqlite.registry.instance.register"
	if err := record.InstanceId.Validate(); err != nil {
		return nil, err
	}
	if err := record.IncarnationId.Validate(); err != nil {
		return nil, err
	}
	if err := record.State.Validate(); err != nil {
		return nil, err
	}
	if err := record.Validate(); err != nil {
		return nil, err
	}
	var result *core.InstanceRecord
	err := s.writeTx(ctx, func(conn *sql.Conn) error {
		existing, err := loadConnRecord[core.InstanceRecord](ctx, conn, "instance_records", instanceKey(record.InstanceId))
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if errors.Is(err, sql.ErrNoRows) {
			if record.RecordVersion == 0 {
				record.RecordVersion = 1
			}
			if record.StartedAt.IsZero() {
				record.StartedAt = nowMS()
			}
			if err := putConnRecord(ctx, conn, "instance_records", instanceKey(record.InstanceId), &record); err != nil {
				return err
			}
			copy := record
			result = &copy
			return nil
		}
		if existing.State == core.InstanceDecommissioned {
			return core.NewError(core.ErrorCodeLifecycleOperationConflict, op, "decommissioned instance identity cannot be re-registered", false)
		}
		if existing.IncarnationId == record.IncarnationId && existing.State == record.State && existing.StorageAffinity == record.StorageAffinity {
			copy := *existing
			result = &copy
			return nil
		}
		next := record
		next.RecordVersion = existing.RecordVersion + 1
		// Drain/decommission intent is control-plane evidence, not process-local
		// noise. Registration of a new incarnation preserves it; orchestrated
		// scale-in remains explicit even when the old process exits.
		if existing.State == core.InstanceDraining || existing.State == core.InstanceOffline {
			next.State = existing.State
		}
		if next.StartedAt.IsZero() {
			next.StartedAt = nowMS()
		}
		if err := putConnRecord(ctx, conn, "instance_records", instanceKey(record.InstanceId), &next); err != nil {
			return err
		}
		result = &next
		return nil
	})
	if err != nil {
		return nil, classifyDriverError(op, err)
	}
	return result, nil
}

func (s *EmbeddedStore) Heartbeat(ctx context.Context, instanceID core.InstanceId, incarnationID core.IncarnationId, expectedRecordVersion int64) (*core.InstanceRecord, error) {
	op := "sqlite.registry.instance.heartbeat"
	var result *core.InstanceRecord
	err := s.writeTx(ctx, func(conn *sql.Conn) error {
		record, err := loadConnRecord[core.InstanceRecord](ctx, conn, "instance_records", instanceKey(instanceID))
		if errors.Is(err, sql.ErrNoRows) {
			return instanceNotFound(op)
		}
		if err != nil {
			return err
		}
		if record.RecordVersion != expectedRecordVersion {
			return casConflict(op, record.RecordVersion)
		}
		if record.IncarnationId != incarnationID {
			return core.NewError(core.ErrorCodeOwnerMoved, op, "instance incarnation does not match heartbeat evidence", false).WithRecordVersion(record.RecordVersion)
		}
		now := nowMS()
		record.LastHeartbeatAt = &now
		record.RecordVersion++
		if err := putConnRecord(ctx, conn, "instance_records", instanceKey(instanceID), record); err != nil {
			return err
		}
		result = record
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (s *EmbeddedStore) GetInstance(ctx context.Context, instanceID core.InstanceId) (*core.InstanceRecord, error) {
	return loadRecord[core.InstanceRecord](ctx, s.db, "instance_records", instanceKey(instanceID), core.ErrorCodeOwnerNotFound)
}

func (s *EmbeddedStore) Self(ctx context.Context) (*core.InstanceRecord, error) {
	if s.selfInstanceID == "" {
		return nil, core.NewError(core.ErrorCodeOwnerNotFound, "sqlite.registry.instance.self", "local registry has no configured self instance identity", false)
	}
	return s.GetInstance(ctx, s.selfInstanceID)
}

// ListEligible returns only instances eligible to receive new placement work.
// Joining instances become eligible only after an explicit active transition,
// while draining/offline/decommissioned instances are always ineligible even if
// a heartbeat row continues to exist.
func (s *EmbeddedStore) ListEligible(ctx context.Context, filter core.InstanceFilter, page core.PageRequest) (*core.Page[core.InstanceRecord], error) {
	return listRecords(ctx, s.db, "instance_records", func(r *core.InstanceRecord) bool {
		if r.State != core.InstanceActive {
			return false
		}
		if filter.StorageAffinity != nil && r.StorageAffinity != *filter.StorageAffinity {
			return false
		}
		if len(filter.States) != 0 && !matchStrings(r.State, filter.States) {
			return false
		}
		return true
	}, page)
}

func (s *EmbeddedStore) MarkDraining(ctx context.Context, instanceID core.InstanceId, expectedRecordVersion int64) (*core.InstanceRecord, error) {
	op := "sqlite.registry.instance.markDraining"
	var result *core.InstanceRecord
	err := s.writeTx(ctx, func(conn *sql.Conn) error {
		record, err := loadConnRecord[core.InstanceRecord](ctx, conn, "instance_records", instanceKey(instanceID))
		if errors.Is(err, sql.ErrNoRows) {
			return instanceNotFound(op)
		}
		if err != nil {
			return err
		}
		if record.RecordVersion != expectedRecordVersion {
			return casConflict(op, record.RecordVersion)
		}
		if record.State == core.InstanceDecommissioned {
			return core.NewError(core.ErrorCodeLifecycleOperationConflict, op, "decommissioned instance cannot enter planned drain", false)
		}
		if record.State != core.InstanceDraining {
			record.State = core.InstanceDraining
			record.RecordVersion++
			if err := putConnRecord(ctx, conn, "instance_records", instanceKey(instanceID), record); err != nil {
				return err
			}
		}
		result = record
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// IsStorageCompatible is deliberately conservative: equal non-empty storage
// affinity is the reference local-machine proof of the exact same attachment;
// any difference or missing evidence requires the copy path.
func (s *EmbeddedStore) IsStorageCompatible(ctx context.Context, sourceInstanceID, targetInstanceID core.InstanceId) (bool, error) {
	if sourceInstanceID == targetInstanceID {
		return true, nil
	}
	source, err := s.GetInstance(ctx, sourceInstanceID)
	if err != nil {
		return false, err
	}
	target, err := s.GetInstance(ctx, targetInstanceID)
	if err != nil {
		return false, err
	}
	if source.State == core.InstanceDecommissioned || target.State == core.InstanceDecommissioned {
		return false, nil
	}
	return source.StorageAffinity != "" && source.StorageAffinity == target.StorageAffinity, nil
}

// AttestDecommissioned records privileged high-assurance source-death evidence.
// It is deliberately not heartbeat inference: heartbeat-timeout-suspect is
// rejected at the durable control-plane boundary.
func (s *EmbeddedStore) AttestDecommissioned(ctx context.Context, instanceID core.InstanceId, evidence core.AttestationEvidence) (*core.InstanceRecord, error) {
	op := "sqlite.registry.instance.attestDecommissioned"
	if err := validateAttestationForFailover(evidence); err != nil {
		return nil, err
	}
	var result *core.InstanceRecord
	err := s.writeTx(ctx, func(conn *sql.Conn) error {
		record, err := loadConnRecord[core.InstanceRecord](ctx, conn, "instance_records", instanceKey(instanceID))
		if errors.Is(err, sql.ErrNoRows) {
			return instanceNotFound(op)
		}
		if err != nil {
			return err
		}
		record.State = core.InstanceDecommissioned
		if record.Metadata == nil {
			record.Metadata = core.JSONObject{}
		}
		record.Metadata["decommissionAttestation"] = map[string]any(attestationObject(evidence))
		record.RecordVersion++
		if err := putConnRecord(ctx, conn, "instance_records", instanceKey(instanceID), record); err != nil {
			return err
		}
		result = record
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

var _ core.InstanceDirectory = (*EmbeddedStore)(nil)
