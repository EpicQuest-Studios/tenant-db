package core

import (
	"fmt"
	"time"
)

// RestoreKind is the exact restore semantics discriminator in SPEC.md §6.5.
type RestoreKind string

const (
	RestoreKindSameOwnerRepair RestoreKind = "same-owner-repair"
	RestoreKindRestoreFailover RestoreKind = "restore-failover"
	RestoreKindArchiveRestore  RestoreKind = "archive-restore"
	RestoreKindExportImport    RestoreKind = "export-import"
	RestoreKindRestoreTest     RestoreKind = "restore-test"
)

func (v RestoreKind) Validate() error {
	return validateStringEnum("restore kind", string(v), string(RestoreKindSameOwnerRepair), string(RestoreKindRestoreFailover),
		string(RestoreKindArchiveRestore), string(RestoreKindExportImport), string(RestoreKindRestoreTest))
}

// TombstoneRecord is the minimized privacy-suppression projection retained
// after erasure. It intentionally contains no raw TenantId, row data, export
// contents, SQL, or copy payloads. ErasureRecord remains the full control-plane
// propagation record; TombstoneRecord is the small lookup/evidence shape used
// when restore paths prove suppression.
type TombstoneRecord struct {
	ErasureId                ErasureId    `json:"erasureId"`
	TenantKey                *TenantKey   `json:"tenantKey,omitempty"`
	DataSubjectRef           *string      `json:"dataSubjectRef,omitempty"`
	Scope                    ErasureScope `json:"scope"`
	SuppressionRequiredUntil time.Time    `json:"suppressionRequiredUntil"`
	EvidenceHash             string       `json:"evidenceHash"`
	CompletedAt              time.Time    `json:"completedAt"`
	RecordVersion            int64        `json:"recordVersion"`
}

func (r TombstoneRecord) Validate() error {
	if r.TenantKey == nil && r.DataSubjectRef == nil {
		return fmt.Errorf("tombstone requires tenantKey or dataSubjectRef")
	}
	if err := validateOptionalNonEmptyString("dataSubjectRef", r.DataSubjectRef); err != nil {
		return err
	}
	if err := ValidateSchemaFingerprint(r.EvidenceHash); err != nil {
		return fmt.Errorf("evidenceHash: %w", err)
	}
	return r.Scope.Validate()
}

// TombstoneFromErasure minimizes a completed erasure record for restore
// suppression. It returns false when the erasure is not completed evidence.
func TombstoneFromErasure(record ErasureRecord) (TombstoneRecord, bool) {
	if record.State != ErasureCompleted || record.CompletedAt == nil || record.EvidenceHash == nil {
		return TombstoneRecord{}, false
	}
	return TombstoneRecord{
		ErasureId: record.ErasureId, TenantKey: record.TenantKey, DataSubjectRef: record.DataSubjectRef,
		Scope: record.Scope, SuppressionRequiredUntil: record.SuppressionRequiredUntil,
		EvidenceHash: *record.EvidenceHash, CompletedAt: *record.CompletedAt, RecordVersion: record.RecordVersion,
	}, true
}

// ErasureReceipt is honest completion evidence for privacy propagation. It
// distinguishes immediate physical-copy destruction from delayed/exceptional
// copy classes instead of claiming cryptographic or bit-level erasure.
type ErasureReceipt struct {
	ErasureId                ErasureId    `json:"erasureId"`
	TenantKey                *TenantKey   `json:"tenantKey,omitempty"`
	DataSubjectRef           *string      `json:"dataSubjectRef,omitempty"`
	Scope                    ErasureScope `json:"scope"`
	State                    ErasureState `json:"state"`
	CopyPropagation          JSONObject   `json:"copyPropagation"`
	EvidenceHash             string       `json:"evidenceHash"`
	SuppressionRequiredUntil time.Time    `json:"suppressionRequiredUntil"`
	BestEffortPhysical       bool         `json:"bestEffortPhysical"`
	CryptographicErasure     bool         `json:"cryptographicErasure"`
	CompletedAt              time.Time    `json:"completedAt"`
}

func (r ErasureReceipt) Validate() error {
	if err := validateCopyPropagation(r.CopyPropagation); err != nil {
		return err
	}
	if err := ValidateSchemaFingerprint(r.EvidenceHash); err != nil {
		return fmt.Errorf("evidenceHash: %w", err)
	}
	if r.CryptographicErasure {
		return fmt.Errorf("cryptographic erasure claims are forbidden in v1")
	}
	return nil
}

// MarshalJSON emits canonical tenant-db JSON for TombstoneRecord.
func (r TombstoneRecord) MarshalJSON() ([]byte, error) { return MarshalCanonical(r) }

// UnmarshalJSON strictly parses canonical tenant-db JSON for TombstoneRecord.
func (r *TombstoneRecord) UnmarshalJSON(data []byte) error { return UnmarshalCanonical(data, r) }

// MarshalJSON emits canonical tenant-db JSON for ErasureReceipt.
func (r ErasureReceipt) MarshalJSON() ([]byte, error) { return MarshalCanonical(r) }

// UnmarshalJSON strictly parses canonical tenant-db JSON for ErasureReceipt.
func (r *ErasureReceipt) UnmarshalJSON(data []byte) error { return UnmarshalCanonical(data, r) }
