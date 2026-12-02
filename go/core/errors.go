package core

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
)

// ErrorCode is one of the 48 stable tenant-db wire error codes.
type ErrorCode string

const (
	ErrorCodeTenantNotFound             ErrorCode = "TENANT_NOT_FOUND"
	ErrorCodeTenantContextMissing       ErrorCode = "TENANT_CONTEXT_MISSING"
	ErrorCodeTenantUnauthorized         ErrorCode = "TENANT_UNAUTHORIZED"
	ErrorCodeTenantProvisioning         ErrorCode = "TENANT_PROVISIONING"
	ErrorCodeTenantSuspended            ErrorCode = "TENANT_SUSPENDED"
	ErrorCodeTenantArchived             ErrorCode = "TENANT_ARCHIVED"
	ErrorCodeTenantRestoring            ErrorCode = "TENANT_RESTORING"
	ErrorCodeTenantDeleting             ErrorCode = "TENANT_DELETING"
	ErrorCodeTenantDeleted              ErrorCode = "TENANT_DELETED"
	ErrorCodeTenantErasing              ErrorCode = "TENANT_ERASING"
	ErrorCodeTenantErased               ErrorCode = "TENANT_ERASED"
	ErrorCodeTenantStateConflict        ErrorCode = "TENANT_STATE_CONFLICT"
	ErrorCodeProvisioningFailed         ErrorCode = "PROVISIONING_FAILED"
	ErrorCodeProvisioningBlocked        ErrorCode = "PROVISIONING_BLOCKED"
	ErrorCodeLifecycleOperationConflict ErrorCode = "LIFECYCLE_OPERATION_CONFLICT"
	ErrorCodeExportNotFound             ErrorCode = "EXPORT_NOT_FOUND"
	ErrorCodeDownloadGrantExpired       ErrorCode = "DOWNLOAD_GRANT_EXPIRED"
	ErrorCodeArchiveNotFound            ErrorCode = "ARCHIVE_NOT_FOUND"
	ErrorCodeRestoreAfterErasure        ErrorCode = "RESTORE_AFTER_ERASURE"
	ErrorCodeLegalHoldActive            ErrorCode = "LEGAL_HOLD_ACTIVE"
	ErrorCodeRetentionNotExpired        ErrorCode = "RETENTION_NOT_EXPIRED"
	ErrorCodePrivacyInventoryMissing    ErrorCode = "PRIVACY_INVENTORY_MISSING"
	ErrorCodeHandleExhausted            ErrorCode = "HANDLE_EXHAUSTED"
	ErrorCodeDatabaseBusy               ErrorCode = "DATABASE_BUSY"
	ErrorCodeDatabaseClosed             ErrorCode = "DATABASE_CLOSED"
	ErrorCodeDatabaseCorrupt            ErrorCode = "DATABASE_CORRUPT"
	ErrorCodeOwnerNotFound              ErrorCode = "OWNER_NOT_FOUND"
	ErrorCodeOwnerFenced                ErrorCode = "OWNER_FENCED"
	ErrorCodeStaleEpoch                 ErrorCode = "STALE_EPOCH"
	ErrorCodeOwnerMoved                 ErrorCode = "OWNER_MOVED"
	ErrorCodeMigrationFailed            ErrorCode = "MIGRATION_FAILED"
	ErrorCodeSchemaFrozen               ErrorCode = "SCHEMA_FROZEN"
	ErrorCodeResourceExhausted          ErrorCode = "RESOURCE_EXHAUSTED"
	ErrorCodeBackupFailed               ErrorCode = "BACKUP_FAILED"
	ErrorCodeRestoreFailed              ErrorCode = "RESTORE_FAILED"
	ErrorCodeRegistryUnavailable        ErrorCode = "REGISTRY_UNAVAILABLE"
	ErrorCodeRegistryConflict           ErrorCode = "REGISTRY_CONFLICT"
	ErrorCodeMovementBlocked            ErrorCode = "MOVEMENT_BLOCKED"
	ErrorCodeTransferFailed             ErrorCode = "TRANSFER_FAILED"
	ErrorCodeArtifactNotFound           ErrorCode = "ARTIFACT_NOT_FOUND"
	ErrorCodeArtifactCorrupt            ErrorCode = "ARTIFACT_CORRUPT"
	ErrorCodeArtifactFormatUnsupported  ErrorCode = "ARTIFACT_FORMAT_UNSUPPORTED"
	ErrorCodeArtifactAccessDenied       ErrorCode = "ARTIFACT_ACCESS_DENIED"
	ErrorCodeStorageFenceUnavailable    ErrorCode = "STORAGE_FENCE_UNAVAILABLE"
	ErrorCodeReplicationUnavailable     ErrorCode = "REPLICATION_UNAVAILABLE"
	ErrorCodeReplicationBarrierFailed   ErrorCode = "REPLICATION_BARRIER_FAILED"
	ErrorCodeCancelled                  ErrorCode = "CANCELLED"
	ErrorCodeDeadlineExceeded           ErrorCode = "DEADLINE_EXCEEDED"
)

var allErrorCodes = []ErrorCode{
	ErrorCodeTenantNotFound, ErrorCodeTenantContextMissing, ErrorCodeTenantUnauthorized,
	ErrorCodeTenantProvisioning, ErrorCodeTenantSuspended, ErrorCodeTenantArchived,
	ErrorCodeTenantRestoring, ErrorCodeTenantDeleting, ErrorCodeTenantDeleted,
	ErrorCodeTenantErasing, ErrorCodeTenantErased, ErrorCodeTenantStateConflict,
	ErrorCodeProvisioningFailed, ErrorCodeProvisioningBlocked, ErrorCodeLifecycleOperationConflict,
	ErrorCodeExportNotFound, ErrorCodeDownloadGrantExpired, ErrorCodeArchiveNotFound,
	ErrorCodeRestoreAfterErasure, ErrorCodeLegalHoldActive, ErrorCodeRetentionNotExpired,
	ErrorCodePrivacyInventoryMissing, ErrorCodeHandleExhausted, ErrorCodeDatabaseBusy,
	ErrorCodeDatabaseClosed, ErrorCodeDatabaseCorrupt, ErrorCodeOwnerNotFound,
	ErrorCodeOwnerFenced, ErrorCodeStaleEpoch, ErrorCodeOwnerMoved,
	ErrorCodeMigrationFailed, ErrorCodeSchemaFrozen, ErrorCodeResourceExhausted,
	ErrorCodeBackupFailed, ErrorCodeRestoreFailed, ErrorCodeRegistryUnavailable,
	ErrorCodeRegistryConflict, ErrorCodeMovementBlocked, ErrorCodeTransferFailed,
	ErrorCodeArtifactNotFound, ErrorCodeArtifactCorrupt, ErrorCodeArtifactFormatUnsupported,
	ErrorCodeArtifactAccessDenied, ErrorCodeStorageFenceUnavailable, ErrorCodeReplicationUnavailable,
	ErrorCodeReplicationBarrierFailed, ErrorCodeCancelled, ErrorCodeDeadlineExceeded,
}

// Validate verifies that the code is one of the stable v1 codes.
func (c ErrorCode) Validate() error {
	for _, candidate := range allErrorCodes {
		if c == candidate {
			return nil
		}
	}
	return fmt.Errorf("unknown tenant-db error code %q", string(c))
}

// ErrorBackend is the bounded backend discriminator in typed errors.
type ErrorBackend string

const (
	ErrorBackendSQLite      ErrorBackend = "sqlite"
	ErrorBackendPostgres    ErrorBackend = "postgres"
	ErrorBackendRegistry    ErrorBackend = "registry"
	ErrorBackendTransport   ErrorBackend = "transport"
	ErrorBackendReplication ErrorBackend = "replication"
)

func (v ErrorBackend) Validate() error {
	return validateStringEnum("error backend", string(v), string(ErrorBackendSQLite), string(ErrorBackendPostgres), string(ErrorBackendRegistry), string(ErrorBackendTransport), string(ErrorBackendReplication))
}

// Error is the canonical typed tenant-db error. Message and Details must be
// privacy-minimized; constructors do not make untrusted backend text safe.
type Error struct {
	Code          ErrorCode      `json:"code"`
	Op            string         `json:"op"`
	Backend       *ErrorBackend  `json:"backend,omitempty"`
	Isolation     *IsolationMode `json:"isolation,omitempty"`
	Retryable     bool           `json:"retryable"`
	Message       string         `json:"message"`
	Details       JSONObject     `json:"details,omitempty"`
	OwnerEpoch    *int64         `json:"ownerEpoch,omitempty"`
	RecordVersion *int64         `json:"recordVersion,omitempty"`
	Cause         error          `json:"-"`
}

// Error returns a compact diagnostic string containing only the typed code,
// operation, and privacy-minimized message.
func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Op == "" {
		return string(e.Code) + ": " + e.Message
	}
	return string(e.Code) + " " + e.Op + ": " + e.Message
}

// Unwrap returns the internal cause for errors.Is/errors.As traversal.
func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// Is compares sentinel errors by stable ErrorCode rather than by pointer or
// message. This preserves errors.Is across copies and wire reconstruction.
func (e *Error) Is(target error) bool {
	if e == nil || target == nil {
		return false
	}
	t, ok := target.(*Error)
	return ok && e.Code != "" && e.Code == t.Code
}

// Validate validates the wire shape's bounded fields.
func (e Error) Validate() error {
	if err := e.Code.Validate(); err != nil {
		return err
	}
	if e.Op == "" {
		return fmt.Errorf("op must be a non-empty string")
	}
	if e.Backend != nil {
		if err := e.Backend.Validate(); err != nil {
			return err
		}
	}
	if e.Isolation != nil {
		if err := e.Isolation.Validate(); err != nil {
			return err
		}
	}
	return nil
}

// NewError constructs a typed error without a cause.
func NewError(code ErrorCode, op, message string, retryable bool) *Error {
	return &Error{Code: code, Op: op, Message: message, Retryable: retryable}
}

// WrapError constructs a typed error whose Cause participates in %w unwrapping.
func WrapError(code ErrorCode, op, message string, retryable bool, cause error) *Error {
	return &Error{Code: code, Op: op, Message: message, Retryable: retryable, Cause: cause}
}

// WithCause returns a copy of e with cause installed. It is nil-safe.
func (e *Error) WithCause(cause error) *Error {
	if e == nil {
		return nil
	}
	copy := *e
	copy.Cause = cause
	return &copy
}

// WithDetails returns a copy of e with privacy-classified details installed.
// Callers remain responsible for ensuring details contain no tenant data or secrets.
func (e *Error) WithDetails(details JSONObject) *Error {
	if e == nil {
		return nil
	}
	copy := *e
	copy.Details = details
	return &copy
}

func newSentinel(code ErrorCode) *Error {
	return &Error{Code: code, Op: "sentinel", Message: strings.ToLower(strings.ReplaceAll(string(code), "_", " ")), Retryable: false}
}

var (
	ErrTenantNotFound             = newSentinel(ErrorCodeTenantNotFound)
	ErrTenantContextMissing       = newSentinel(ErrorCodeTenantContextMissing)
	ErrTenantUnauthorized         = newSentinel(ErrorCodeTenantUnauthorized)
	ErrTenantProvisioning         = newSentinel(ErrorCodeTenantProvisioning)
	ErrTenantSuspended            = newSentinel(ErrorCodeTenantSuspended)
	ErrTenantArchived             = newSentinel(ErrorCodeTenantArchived)
	ErrTenantRestoring            = newSentinel(ErrorCodeTenantRestoring)
	ErrTenantDeleting             = newSentinel(ErrorCodeTenantDeleting)
	ErrTenantDeleted              = newSentinel(ErrorCodeTenantDeleted)
	ErrTenantErasing              = newSentinel(ErrorCodeTenantErasing)
	ErrTenantErased               = newSentinel(ErrorCodeTenantErased)
	ErrTenantStateConflict        = newSentinel(ErrorCodeTenantStateConflict)
	ErrProvisioningFailed         = newSentinel(ErrorCodeProvisioningFailed)
	ErrProvisioningBlocked        = newSentinel(ErrorCodeProvisioningBlocked)
	ErrLifecycleOperationConflict = newSentinel(ErrorCodeLifecycleOperationConflict)
	ErrExportNotFound             = newSentinel(ErrorCodeExportNotFound)
	ErrDownloadGrantExpired       = newSentinel(ErrorCodeDownloadGrantExpired)
	ErrArchiveNotFound            = newSentinel(ErrorCodeArchiveNotFound)
	ErrRestoreAfterErasure        = newSentinel(ErrorCodeRestoreAfterErasure)
	ErrLegalHoldActive            = newSentinel(ErrorCodeLegalHoldActive)
	ErrRetentionNotExpired        = newSentinel(ErrorCodeRetentionNotExpired)
	ErrPrivacyInventoryMissing    = newSentinel(ErrorCodePrivacyInventoryMissing)
	ErrHandleExhausted            = newSentinel(ErrorCodeHandleExhausted)
	ErrDatabaseBusy               = newSentinel(ErrorCodeDatabaseBusy)
	ErrDatabaseClosed             = newSentinel(ErrorCodeDatabaseClosed)
	ErrDatabaseCorrupt            = newSentinel(ErrorCodeDatabaseCorrupt)
	ErrOwnerNotFound              = newSentinel(ErrorCodeOwnerNotFound)
	ErrOwnerFenced                = newSentinel(ErrorCodeOwnerFenced)
	ErrStaleEpoch                 = newSentinel(ErrorCodeStaleEpoch)
	ErrOwnerMoved                 = newSentinel(ErrorCodeOwnerMoved)
	ErrMigrationFailed            = newSentinel(ErrorCodeMigrationFailed)
	ErrSchemaFrozen               = newSentinel(ErrorCodeSchemaFrozen)
	ErrResourceExhausted          = newSentinel(ErrorCodeResourceExhausted)
	ErrBackupFailed               = newSentinel(ErrorCodeBackupFailed)
	ErrRestoreFailed              = newSentinel(ErrorCodeRestoreFailed)
	ErrRegistryUnavailable        = newSentinel(ErrorCodeRegistryUnavailable)
	ErrRegistryConflict           = newSentinel(ErrorCodeRegistryConflict)
	ErrMovementBlocked            = newSentinel(ErrorCodeMovementBlocked)
	ErrTransferFailed             = newSentinel(ErrorCodeTransferFailed)
	ErrArtifactNotFound           = newSentinel(ErrorCodeArtifactNotFound)
	ErrArtifactCorrupt            = newSentinel(ErrorCodeArtifactCorrupt)
	ErrArtifactFormatUnsupported  = newSentinel(ErrorCodeArtifactFormatUnsupported)
	ErrArtifactAccessDenied       = newSentinel(ErrorCodeArtifactAccessDenied)
	ErrStorageFenceUnavailable    = newSentinel(ErrorCodeStorageFenceUnavailable)
	ErrReplicationUnavailable     = newSentinel(ErrorCodeReplicationUnavailable)
	ErrReplicationBarrierFailed   = newSentinel(ErrorCodeReplicationBarrierFailed)
	ErrCancelled                  = newSentinel(ErrorCodeCancelled)
	ErrDeadlineExceeded           = newSentinel(ErrorCodeDeadlineExceeded)
)

var sentinelByCode = map[ErrorCode]*Error{
	ErrorCodeTenantNotFound: ErrTenantNotFound, ErrorCodeTenantContextMissing: ErrTenantContextMissing, ErrorCodeTenantUnauthorized: ErrTenantUnauthorized,
	ErrorCodeTenantProvisioning: ErrTenantProvisioning, ErrorCodeTenantSuspended: ErrTenantSuspended, ErrorCodeTenantArchived: ErrTenantArchived,
	ErrorCodeTenantRestoring: ErrTenantRestoring, ErrorCodeTenantDeleting: ErrTenantDeleting, ErrorCodeTenantDeleted: ErrTenantDeleted,
	ErrorCodeTenantErasing: ErrTenantErasing, ErrorCodeTenantErased: ErrTenantErased, ErrorCodeTenantStateConflict: ErrTenantStateConflict,
	ErrorCodeProvisioningFailed: ErrProvisioningFailed, ErrorCodeProvisioningBlocked: ErrProvisioningBlocked, ErrorCodeLifecycleOperationConflict: ErrLifecycleOperationConflict,
	ErrorCodeExportNotFound: ErrExportNotFound, ErrorCodeDownloadGrantExpired: ErrDownloadGrantExpired, ErrorCodeArchiveNotFound: ErrArchiveNotFound,
	ErrorCodeRestoreAfterErasure: ErrRestoreAfterErasure, ErrorCodeLegalHoldActive: ErrLegalHoldActive, ErrorCodeRetentionNotExpired: ErrRetentionNotExpired,
	ErrorCodePrivacyInventoryMissing: ErrPrivacyInventoryMissing, ErrorCodeHandleExhausted: ErrHandleExhausted, ErrorCodeDatabaseBusy: ErrDatabaseBusy,
	ErrorCodeDatabaseClosed: ErrDatabaseClosed, ErrorCodeDatabaseCorrupt: ErrDatabaseCorrupt, ErrorCodeOwnerNotFound: ErrOwnerNotFound,
	ErrorCodeOwnerFenced: ErrOwnerFenced, ErrorCodeStaleEpoch: ErrStaleEpoch, ErrorCodeOwnerMoved: ErrOwnerMoved,
	ErrorCodeMigrationFailed: ErrMigrationFailed, ErrorCodeSchemaFrozen: ErrSchemaFrozen, ErrorCodeResourceExhausted: ErrResourceExhausted,
	ErrorCodeBackupFailed: ErrBackupFailed, ErrorCodeRestoreFailed: ErrRestoreFailed, ErrorCodeRegistryUnavailable: ErrRegistryUnavailable,
	ErrorCodeRegistryConflict: ErrRegistryConflict, ErrorCodeMovementBlocked: ErrMovementBlocked, ErrorCodeTransferFailed: ErrTransferFailed,
	ErrorCodeArtifactNotFound: ErrArtifactNotFound, ErrorCodeArtifactCorrupt: ErrArtifactCorrupt, ErrorCodeArtifactFormatUnsupported: ErrArtifactFormatUnsupported,
	ErrorCodeArtifactAccessDenied: ErrArtifactAccessDenied, ErrorCodeStorageFenceUnavailable: ErrStorageFenceUnavailable, ErrorCodeReplicationUnavailable: ErrReplicationUnavailable,
	ErrorCodeReplicationBarrierFailed: ErrReplicationBarrierFailed, ErrorCodeCancelled: ErrCancelled, ErrorCodeDeadlineExceeded: ErrDeadlineExceeded,
}

// SentinelForCode returns the package sentinel matching code.
func SentinelForCode(code ErrorCode) (*Error, bool) {
	sentinel, ok := sentinelByCode[code]
	return sentinel, ok
}

// IsCode reports whether err or any wrapped cause carries code.
func IsCode(err error, code ErrorCode) bool {
	sentinel, ok := SentinelForCode(code)
	return ok && errors.Is(err, sentinel)
}

// CodeOf returns the first tenant-db error code in an unwrap chain.
func CodeOf(err error) (ErrorCode, bool) {
	var typed *Error
	if errors.As(err, &typed) && typed != nil {
		return typed.Code, true
	}
	return "", false
}

// ContextError maps context cancellation/deadline errors to stable typed errors.
// It returns nil when err is nil and returns err unchanged otherwise.
func ContextError(op string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) {
		return WrapError(ErrorCodeCancelled, op, "operation cancelled", false, err)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return WrapError(ErrorCodeDeadlineExceeded, op, "operation deadline exceeded", true, err)
	}
	return err
}

// SerializedCause is the binding-defined canonical representation of one
// element in a cause chain. Untyped causes carry only type and message; callers
// must not attach privacy-unsafe error text.
type SerializedCause struct {
	Type    string    `json:"type"`
	Message string    `json:"message"`
	Code    ErrorCode `json:"code,omitempty"`
	Op      string    `json:"op,omitempty"`
}

func (c SerializedCause) Error() string { return c.Message }

type serializedCauseError struct {
	SerializedCause
	cause error
}

func (e *serializedCauseError) Error() string { return e.Message }
func (e *serializedCauseError) Unwrap() error { return e.cause }

type errorWire struct {
	Code          ErrorCode      `json:"code"`
	Op            string         `json:"op"`
	Backend       *ErrorBackend  `json:"backend,omitempty"`
	Isolation     *IsolationMode `json:"isolation,omitempty"`
	Retryable     bool           `json:"retryable"`
	Message       string         `json:"message"`
	Details       JSONObject     `json:"details,omitempty"`
	OwnerEpoch    *int64         `json:"ownerEpoch,omitempty"`
	RecordVersion *int64         `json:"recordVersion,omitempty"`
	Cause         any            `json:"cause,omitempty"`
}

func (e Error) canonicalWire() any {
	wire := errorWire{
		Code: e.Code, Op: e.Op, Backend: e.Backend, Isolation: e.Isolation, Retryable: e.Retryable,
		Message: e.Message, Details: e.Details, OwnerEpoch: e.OwnerEpoch, RecordVersion: e.RecordVersion,
	}
	// Only typed tenant-db causes are privacy-safe wire data. Arbitrary Go
	// causes remain internal to errors.Is/errors.As traversal, matching the
	// cross-language wire contract.
	if typed, ok := e.Cause.(*Error); ok && typed != nil {
		wire.Cause = typed.canonicalWire()
	}
	return wire
}

// MarshalJSON emits canonical wire JSON for Error.
func (e Error) MarshalJSON() ([]byte, error) { return MarshalCanonical(e) }

// UnmarshalJSON parses canonical wire JSON and reconstructs the typed error by code.
func (e *Error) UnmarshalJSON(data []byte) error {
	return UnmarshalCanonical(data, e)
}

func deserializeCauseChain(chain []SerializedCause) error {
	var cause error
	for i := len(chain) - 1; i >= 0; i-- {
		entry := chain[i]
		if entry.Code != "" {
			cause = &Error{Code: entry.Code, Op: entry.Op, Message: entry.Message, Cause: cause}
		} else {
			copied := entry
			cause = &serializedCauseError{SerializedCause: copied, cause: cause}
		}
	}
	return cause
}

func (e *Error) decodeCanonicalJSON(root any) error {
	var wire errorWire
	if err := decodeCanonicalValue(root, reflect.ValueOf(&wire).Elem(), "$"); err != nil {
		return err
	}
	var cause error
	switch encodedCause := wire.Cause.(type) {
	case nil:
	case map[string]any:
		nested := new(Error)
		if err := nested.decodeCanonicalJSON(encodedCause); err != nil {
			return fmt.Errorf("$.cause: %w", err)
		}
		cause = nested
	case []any:
		// Accept the original Go binding's array chain for compatibility with
		// already-persisted Phase 0 payloads. New serialization always uses the
		// cross-language nested typed-cause object.
		var chain []SerializedCause
		if err := decodeCanonicalValue(encodedCause, reflect.ValueOf(&chain).Elem(), "$.cause"); err != nil {
			return err
		}
		cause = deserializeCauseChain(chain)
	default:
		return fmt.Errorf("$.cause: expected typed-error object")
	}
	*e = Error{
		Code: wire.Code, Op: wire.Op, Backend: wire.Backend, Isolation: wire.Isolation, Retryable: wire.Retryable,
		Message: wire.Message, Details: wire.Details, OwnerEpoch: wire.OwnerEpoch, RecordVersion: wire.RecordVersion,
		Cause: cause,
	}
	return e.Validate()
}
