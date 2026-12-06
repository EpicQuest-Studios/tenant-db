package postgres

import (
	"context"
	"errors"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/jackc/pgx/v5"
)

func instanceKey(id core.InstanceId) string { return string(id) }

func instanceNotFound(op string) *core.Error {
	return typedNotFound(core.ErrorCodeOwnerNotFound, op, "instance record not found")
}

func validateAttestationForFailover(evidence core.AttestationEvidence) error {
	op := "postgres.registry.attestDecommissioned"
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

const storageIdentityMetadataKey = "tenantDb.localStorageIdentity"
const storageIdentityProof = "realpath-device-inode"

type localStorageIdentity struct {
	realPath string
	device   uint64
	inode    uint64
}

func localStoragePath(value string) (string, bool) {
	if value == "" {
		return "", false
	}
	if strings.HasPrefix(value, "file://") {
		u, err := url.Parse(value)
		if err != nil || u.Scheme != "file" || (u.Host != "" && u.Host != "localhost") || u.Path == "" {
			return "", false
		}
		return u.Path, true
	}
	if filepath.IsAbs(value) {
		return value, true
	}
	return "", false
}

func currentStorageIdentity(storageAffinity string) (localStorageIdentity, bool) {
	local, ok := localStoragePath(storageAffinity)
	if !ok {
		return localStorageIdentity{}, false
	}
	realPath, err := filepath.EvalSymlinks(local)
	if err != nil {
		return localStorageIdentity{}, false
	}
	stat, err := os.Stat(realPath)
	if err != nil || !stat.IsDir() {
		return localStorageIdentity{}, false
	}
	sys, ok := stat.Sys().(*syscall.Stat_t)
	if !ok {
		return localStorageIdentity{}, false
	}
	return localStorageIdentity{realPath: realPath, device: uint64(sys.Dev), inode: uint64(sys.Ino)}, true
}

func canonicalJSONNumber(value any) (uint64, bool) {
	switch n := value.(type) {
	case float64:
		if math.IsNaN(n) || math.IsInf(n, 0) || math.Trunc(n) != n || n < 0 || n > (1<<53)-1 {
			return 0, false
		}
		return uint64(n), true
	case float32:
		return canonicalJSONNumber(float64(n))
	case int:
		if n < 0 {
			return 0, false
		}
		return uint64(n), true
	case int8:
		if n < 0 {
			return 0, false
		}
		return uint64(n), true
	case int16:
		if n < 0 {
			return 0, false
		}
		return uint64(n), true
	case int32:
		if n < 0 {
			return 0, false
		}
		return uint64(n), true
	case int64:
		if n < 0 {
			return 0, false
		}
		return uint64(n), true
	case uint:
		return uint64(n), true
	case uint8:
		return uint64(n), true
	case uint16:
		return uint64(n), true
	case uint32:
		return uint64(n), true
	case uint64:
		return n, true
	default:
		return 0, false
	}
}

func durableStorageIdentity(metadata core.JSONObject) (localStorageIdentity, bool) {
	if metadata == nil {
		return localStorageIdentity{}, false
	}
	value, ok := metadata[storageIdentityMetadataKey]
	if !ok {
		return localStorageIdentity{}, false
	}
	object, ok := value.(map[string]any)
	if !ok {
		if typed, typedOK := value.(core.JSONObject); typedOK {
			object = map[string]any(typed)
			ok = true
		}
	}
	if !ok || object["proof"] != storageIdentityProof {
		return localStorageIdentity{}, false
	}
	realPath, ok := object["realPath"].(string)
	if !ok || realPath == "" {
		return localStorageIdentity{}, false
	}
	device, ok := canonicalJSONNumber(object["device"])
	if !ok {
		return localStorageIdentity{}, false
	}
	inode, ok := canonicalJSONNumber(object["inode"])
	if !ok {
		return localStorageIdentity{}, false
	}
	return localStorageIdentity{realPath: realPath, device: device, inode: inode}, true
}

func sameStorageIdentity(a, b localStorageIdentity) bool {
	return a.realPath == b.realPath && a.device == b.device && a.inode == b.inode
}

func withVerifiedStorageIdentity(record core.InstanceRecord) core.InstanceRecord {
	metadata := core.JSONObject{}
	for key, value := range record.Metadata {
		if key != storageIdentityMetadataKey {
			metadata[key] = value
		}
	}
	if identity, ok := currentStorageIdentity(record.StorageAffinity); ok {
		metadata[storageIdentityMetadataKey] = map[string]any{"proof": storageIdentityProof, "realPath": identity.realPath, "device": float64(identity.device), "inode": float64(identity.inode)}
	}
	if len(metadata) == 0 {
		record.Metadata = nil
	} else {
		record.Metadata = metadata
	}
	return record
}

func verifiedStorageIdentity(record *core.InstanceRecord) (localStorageIdentity, bool) {
	durable, ok := durableStorageIdentity(record.Metadata)
	if !ok {
		return localStorageIdentity{}, false
	}
	current, ok := currentStorageIdentity(record.StorageAffinity)
	if !ok || !sameStorageIdentity(durable, current) {
		return localStorageIdentity{}, false
	}
	return current, true
}

// RegisterInstance registers or re-registers one logical instance incarnation.
// A draining/decommissioned instance is never silently resurrected by a process
// boot; operators must explicitly repair or replace that control-plane state.
func (s *Registry) RegisterInstance(ctx context.Context, record core.InstanceRecord) (*core.InstanceRecord, error) {
	op := "postgres.registry.instance.register"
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
	record = withVerifiedStorageIdentity(record)
	var result *core.InstanceRecord
	err := s.writeTx(ctx, func(conn *registryConn) error {
		existing, err := loadConnRecord[core.InstanceRecord](ctx, conn, "instance_records", instanceKey(record.InstanceId))
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if errors.Is(err, pgx.ErrNoRows) {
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
		return nil, classifyPGError(op, err)
	}
	return result, nil
}

func (s *Registry) Heartbeat(ctx context.Context, instanceID core.InstanceId, incarnationID core.IncarnationId, expectedRecordVersion int64) (*core.InstanceRecord, error) {
	op := "postgres.registry.instance.heartbeat"
	var result *core.InstanceRecord
	err := s.writeTx(ctx, func(conn *registryConn) error {
		record, err := loadConnRecord[core.InstanceRecord](ctx, conn, "instance_records", instanceKey(instanceID))
		if errors.Is(err, pgx.ErrNoRows) {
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

func (s *Registry) GetInstance(ctx context.Context, instanceID core.InstanceId) (*core.InstanceRecord, error) {
	return loadRecord[core.InstanceRecord](ctx, s.pool, "instance_records", instanceKey(instanceID), core.ErrorCodeOwnerNotFound)
}

func (s *Registry) Self(ctx context.Context) (*core.InstanceRecord, error) {
	if s.selfInstanceID == "" {
		return nil, core.NewError(core.ErrorCodeOwnerNotFound, "postgres.registry.instance.self", "local registry has no configured self instance identity", false)
	}
	return s.GetInstance(ctx, s.selfInstanceID)
}

// ListEligible returns only instances eligible to receive new placement work.
// Joining instances become eligible only after an explicit active transition,
// while draining/offline/decommissioned instances are always ineligible even if
// a heartbeat row continues to exist.
func (s *Registry) ListEligible(ctx context.Context, filter core.InstanceFilter, page core.PageRequest) (*core.Page[core.InstanceRecord], error) {
	return listRecords(ctx, s.pool, "instance_records", func(r *core.InstanceRecord) bool {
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

func (s *Registry) MarkDraining(ctx context.Context, instanceID core.InstanceId, expectedRecordVersion int64) (*core.InstanceRecord, error) {
	op := "postgres.registry.instance.markDraining"
	var result *core.InstanceRecord
	err := s.writeTx(ctx, func(conn *registryConn) error {
		record, err := loadConnRecord[core.InstanceRecord](ctx, conn, "instance_records", instanceKey(instanceID))
		if errors.Is(err, pgx.ErrNoRows) {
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

// IsStorageCompatible fails closed unless both instance records contain
// machine-local realpath/device/inode evidence that still verifies on the
// machine performing the same-storage decision. Equal instance IDs, matching
// storageAffinity strings, hostnames, or volume labels are never sufficient:
// they are claims, not verifiable attachment evidence.
func (s *Registry) IsStorageCompatible(ctx context.Context, sourceInstanceID, targetInstanceID core.InstanceId) (bool, error) {
	source, err := s.GetInstance(ctx, sourceInstanceID)
	if err != nil {
		if core.IsRecordNotFound(err) {
			return false, nil
		}
		return false, err
	}
	target, err := s.GetInstance(ctx, targetInstanceID)
	if err != nil {
		if core.IsRecordNotFound(err) {
			return false, nil
		}
		return false, err
	}
	if source.State == core.InstanceDecommissioned || target.State == core.InstanceDecommissioned {
		return false, nil
	}
	left, ok := verifiedStorageIdentity(source)
	if !ok {
		return false, nil
	}
	right, ok := verifiedStorageIdentity(target)
	if !ok {
		return false, nil
	}
	return sameStorageIdentity(left, right), nil
}

// AttestDecommissioned records privileged high-assurance source-death evidence.
// It is deliberately not heartbeat inference: heartbeat-timeout-suspect is
// rejected at the durable control-plane boundary.
func (s *Registry) AttestDecommissioned(ctx context.Context, instanceID core.InstanceId, evidence core.AttestationEvidence) (*core.InstanceRecord, error) {
	op := "postgres.registry.instance.attestDecommissioned"
	if err := validateAttestationForFailover(evidence); err != nil {
		return nil, err
	}
	var result *core.InstanceRecord
	err := s.writeTx(ctx, func(conn *registryConn) error {
		record, err := loadConnRecord[core.InstanceRecord](ctx, conn, "instance_records", instanceKey(instanceID))
		if errors.Is(err, pgx.ErrNoRows) {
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

var _ core.InstanceDirectory = (*Registry)(nil)
