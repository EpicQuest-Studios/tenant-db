package core

import (
	"encoding/base64"
	"fmt"
	"time"
)

// JSONObject is the canonical representation for extension objects whose
// detailed schema is delegated to a later versioned contract. Numbers inside
// these objects use finite IEEE-754 binary64 values, matching TypeScript.
type JSONObject map[string]any

// TableArtifactEntry is deliberately represented as a canonical object in
// Phase 0 because SPEC.md §5.4 names its required information but does not yet
// freeze the member field schema. Duplicate keys are still rejected and keys
// are canonically sorted. The concrete typed schema is a Phase 1 conformance
// deliverable shared with TypeScript.
type TableArtifactEntry JSONObject

// SharedDependencyEntry is the canonical-object representation described for
// TableArtifactEntry.
type SharedDependencyEntry JSONObject

// ArtifactLocator is backend-specific but serializable catalog metadata. It
// must use random artifact/database identifiers and must never contain a raw
// TenantId.
type ArtifactLocator JSONObject

type IsolationMode string

const (
	IsolationSQLiteQuery    IsolationMode = "sqlite-query"
	IsolationSQLiteDatabase IsolationMode = "sqlite-database"
	IsolationPostgresQuery  IsolationMode = "postgres-query"
	IsolationPostgresSchema IsolationMode = "postgres-schema"
)

func (v IsolationMode) Validate() error {
	return validateStringEnum("isolation", string(v), string(IsolationSQLiteQuery), string(IsolationSQLiteDatabase), string(IsolationPostgresQuery), string(IsolationPostgresSchema))
}

type TenantLifecycleState string

const (
	TenantProvisioning TenantLifecycleState = "provisioning"
	TenantActive       TenantLifecycleState = "active"
	TenantSuspended    TenantLifecycleState = "suspended"
	TenantArchiving    TenantLifecycleState = "archiving"
	TenantArchived     TenantLifecycleState = "archived"
	TenantRestoring    TenantLifecycleState = "restoring"
	TenantDeleting     TenantLifecycleState = "deleting"
	TenantDeleted      TenantLifecycleState = "deleted"
	TenantPurging      TenantLifecycleState = "purging"
	TenantPurged       TenantLifecycleState = "purged"
	TenantErasing      TenantLifecycleState = "erasing"
	TenantErased       TenantLifecycleState = "erased"
)

func (v TenantLifecycleState) Validate() error {
	return validateStringEnum("tenant lifecycle state", string(v),
		string(TenantProvisioning), string(TenantActive), string(TenantSuspended), string(TenantArchiving), string(TenantArchived), string(TenantRestoring),
		string(TenantDeleting), string(TenantDeleted), string(TenantPurging), string(TenantPurged), string(TenantErasing), string(TenantErased))
}

// TenantRecord is the durable tenant lifecycle/privacy catalog record.
type TenantRecord struct {
	TenantId            *TenantId            `json:"tenantId,omitempty"`
	TenantKey           TenantKey            `json:"tenantKey"`
	Isolation           IsolationMode        `json:"isolation"`
	State               TenantLifecycleState `json:"state"`
	NamespaceId         *string              `json:"namespaceId,omitempty"`
	DatabaseId          *DatabaseId          `json:"databaseId,omitempty"`
	ShardId             *uint32              `json:"shardId,omitempty"`
	PhysicalShardIndex  *uint32              `json:"physicalShardIndex,omitempty"`
	SchemaName          *string              `json:"schemaName,omitempty"`
	SchemaUnitId        *SchemaUnitId        `json:"schemaUnitId,omitempty"`
	RetentionClass      *string              `json:"retentionClass,omitempty"`
	RetentionUntil      *time.Time           `json:"retentionUntil,omitempty"`
	LegalHoldId         *string              `json:"legalHoldId,omitempty"`
	LifecycleGeneration int64                `json:"lifecycleGeneration"`
	CreatedAt           time.Time            `json:"createdAt"`
	UpdatedAt           time.Time            `json:"updatedAt"`
	RecordVersion       int64                `json:"recordVersion"`
}

func (r TenantRecord) Validate() error {
	if err := validateOptionalNonEmptyString("namespaceId", r.NamespaceId); err != nil {
		return err
	}
	if err := validateOptionalNonEmptyString("schemaName", r.SchemaName); err != nil {
		return err
	}
	if err := validateOptionalNonEmptyString("retentionClass", r.RetentionClass); err != nil {
		return err
	}
	if err := validateOptionalNonEmptyString("legalHoldId", r.LegalHoldId); err != nil {
		return err
	}
	if r.State != TenantErased && r.TenantId == nil {
		return fmt.Errorf("tenantId is required except in minimized erased tombstones")
	}
	if r.ShardId != nil {
		if err := ValidateVirtualShardId(*r.ShardId); err != nil {
			return fmt.Errorf("shardId: %w", err)
		}
	}
	if r.Isolation == IsolationSQLiteDatabase {
		if r.DatabaseId == nil {
			return fmt.Errorf("databaseId is required for sqlite-database")
		}
		if err := ValidateSQLiteDatabaseId(string(*r.DatabaseId)); err != nil {
			return err
		}
	} else if r.DatabaseId != nil {
		return fmt.Errorf("databaseId is forbidden unless isolation is sqlite-database")
	}
	if r.Isolation == IsolationSQLiteQuery {
		if r.PhysicalShardIndex == nil {
			return fmt.Errorf("physicalShardIndex is required for sqlite-query")
		}
		if err := ValidatePhysicalShardIndex(*r.PhysicalShardIndex); err != nil {
			return fmt.Errorf("physicalShardIndex: %w", err)
		}
	} else if r.PhysicalShardIndex != nil {
		return fmt.Errorf("physicalShardIndex is forbidden unless isolation is sqlite-query")
	}
	if r.SchemaName != nil && r.Isolation != IsolationPostgresSchema {
		return fmt.Errorf("schemaName is postgres-schema only")
	}
	return nil
}

type LifecycleOperationKind string

const (
	LifecycleOperationProvision LifecycleOperationKind = "provision"
	LifecycleOperationSuspend   LifecycleOperationKind = "suspend"
	LifecycleOperationResume    LifecycleOperationKind = "resume"
	LifecycleOperationArchive   LifecycleOperationKind = "archive"
	LifecycleOperationRestore   LifecycleOperationKind = "restore"
	LifecycleOperationExport    LifecycleOperationKind = "export"
	LifecycleOperationDelete    LifecycleOperationKind = "delete"
	LifecycleOperationPurge     LifecycleOperationKind = "purge"
	LifecycleOperationErase     LifecycleOperationKind = "erase"
)

func (v LifecycleOperationKind) Validate() error {
	return validateStringEnum("lifecycle operation kind", string(v),
		string(LifecycleOperationProvision), string(LifecycleOperationSuspend), string(LifecycleOperationResume), string(LifecycleOperationArchive),
		string(LifecycleOperationRestore), string(LifecycleOperationExport), string(LifecycleOperationDelete), string(LifecycleOperationPurge), string(LifecycleOperationErase))
}

type LifecycleOperationState string

const (
	LifecycleOperationPending         LifecycleOperationState = "pending"
	LifecycleOperationRunning         LifecycleOperationState = "running"
	LifecycleOperationBlocked         LifecycleOperationState = "blocked"
	LifecycleOperationWaitingApproval LifecycleOperationState = "waiting-approval"
	LifecycleOperationCompleted       LifecycleOperationState = "completed"
	LifecycleOperationFailed          LifecycleOperationState = "failed"
	LifecycleOperationCancelled       LifecycleOperationState = "cancelled"
)

func (v LifecycleOperationState) Validate() error {
	return validateStringEnum("lifecycle operation state", string(v),
		string(LifecycleOperationPending), string(LifecycleOperationRunning), string(LifecycleOperationBlocked), string(LifecycleOperationWaitingApproval),
		string(LifecycleOperationCompleted), string(LifecycleOperationFailed), string(LifecycleOperationCancelled))
}

// LifecycleOperationRecord is durable before side effects and supports
// idempotent/crash-recoverable lifecycle execution.
type LifecycleOperationRecord struct {
	OperationId       OperationId             `json:"operationId"`
	IdempotencyKey    string                  `json:"idempotencyKey"`
	TenantKey         TenantKey               `json:"tenantKey"`
	TenantIdHash      *string                 `json:"tenantIdHash,omitempty"`
	Kind              LifecycleOperationKind  `json:"kind"`
	State             LifecycleOperationState `json:"state"`
	PriorTenantState  *TenantLifecycleState   `json:"priorTenantState,omitempty"`
	TargetTenantState *TenantLifecycleState   `json:"targetTenantState,omitempty"`
	ArtifactIds       []ArtifactId            `json:"artifactIds,omitempty"`
	Checkpoint        JSONObject              `json:"checkpoint,omitempty"`
	ErrorCode         *ErrorCode              `json:"errorCode,omitempty"`
	ActorRef          string                  `json:"actorRef"`
	Reason            string                  `json:"reason"`
	ApprovalRef       *string                 `json:"approvalRef,omitempty"`
	CreatedAt         time.Time               `json:"createdAt"`
	UpdatedAt         time.Time               `json:"updatedAt"`
	CompletedAt       *time.Time              `json:"completedAt,omitempty"`
	RecordVersion     int64                   `json:"recordVersion"`
}

// RetentionPolicy durations use Go time.Duration internally and canonical
// signed-nanosecond decimal strings on the wire.
type RetentionPolicy struct {
	RetentionClass                  string        `json:"retentionClass"`
	MovementArtifactRetention       time.Duration `json:"movementArtifactRetention"`
	QuarantineRetention             time.Duration `json:"quarantineRetention"`
	BackupRetention                 time.Duration `json:"backupRetention"`
	ArchiveRetention                time.Duration `json:"archiveRetention"`
	ExportRetention                 time.Duration `json:"exportRetention"`
	DownloadGrantTtl                time.Duration `json:"downloadGrantTtl"`
	PrivacyTombstoneRetention       time.Duration `json:"privacyTombstoneRetention"`
	RequireExplicitProductionReview bool          `json:"requireExplicitProductionReview"`
	RecordVersion                   int64         `json:"recordVersion"`
}

func (r RetentionPolicy) Validate() error {
	if r.RetentionClass == "" {
		return fmt.Errorf("retentionClass must not be empty")
	}
	return nil
}

type LegalHoldState string

const (
	LegalHoldActive   LegalHoldState = "active"
	LegalHoldExpired  LegalHoldState = "expired"
	LegalHoldReleased LegalHoldState = "released"
)

func (v LegalHoldState) Validate() error {
	return validateStringEnum("legal hold state", string(v), string(LegalHoldActive), string(LegalHoldExpired), string(LegalHoldReleased))
}

type LegalHold struct {
	LegalHoldId   string         `json:"legalHoldId"`
	TenantKey     *TenantKey     `json:"tenantKey,omitempty"`
	Scope         string         `json:"scope"`
	AuthorityRef  string         `json:"authorityRef"`
	Reason        string         `json:"reason"`
	CreatedAt     time.Time      `json:"createdAt"`
	ExpiresAt     time.Time      `json:"expiresAt"`
	State         LegalHoldState `json:"state"`
	RecordVersion int64          `json:"recordVersion"`
}

type ArtifactPurpose string

const (
	ArtifactPurposeMovementPrefetch ArtifactPurpose = "movement-prefetch"
	ArtifactPurposeMovementFinal    ArtifactPurpose = "movement-final"
	ArtifactPurposeBackup           ArtifactPurpose = "backup"
	ArtifactPurposeArchive          ArtifactPurpose = "archive"
	ArtifactPurposeExport           ArtifactPurpose = "export"
	ArtifactPurposeRestoreTest      ArtifactPurpose = "restore-test"
)

func (v ArtifactPurpose) Validate() error {
	return validateStringEnum("artifact purpose", string(v), string(ArtifactPurposeMovementPrefetch), string(ArtifactPurposeMovementFinal),
		string(ArtifactPurposeBackup), string(ArtifactPurposeArchive), string(ArtifactPurposeExport), string(ArtifactPurposeRestoreTest))
}

type ArtifactState string

const (
	ArtifactStateStaging      ArtifactState = "staging"
	ArtifactStatePublished    ArtifactState = "published"
	ArtifactStateAvailable    ArtifactState = "available"
	ArtifactStateExpired      ArtifactState = "expired"
	ArtifactStatePurgePending ArtifactState = "purge-pending"
	ArtifactStatePurged       ArtifactState = "purged"
	ArtifactStateFailed       ArtifactState = "failed"
)

func (v ArtifactState) Validate() error {
	return validateStringEnum("artifact state", string(v), string(ArtifactStateStaging), string(ArtifactStatePublished), string(ArtifactStateAvailable),
		string(ArtifactStateExpired), string(ArtifactStatePurgePending), string(ArtifactStatePurged), string(ArtifactStateFailed))
}

// ArtifactRecord is catalog metadata. The object bytes are immutable once published.
type ArtifactRecord struct {
	ArtifactId       ArtifactId       `json:"artifactId"`
	TenantKey        *TenantKey       `json:"tenantKey,omitempty"`
	DatabaseId       *DatabaseId      `json:"databaseId,omitempty"`
	Purpose          ArtifactPurpose  `json:"purpose"`
	Coverage         ArtifactCoverage `json:"coverage,omitempty"`
	State            ArtifactState    `json:"state"`
	Locator          ArtifactLocator  `json:"locator"`
	ManifestSha256   string           `json:"manifestSha256"`
	StoredByteLength int64            `json:"storedByteLength,omitempty"`
	StoredSha256     string           `json:"storedSha256,omitempty"`
	RetentionClass   string           `json:"retentionClass"`
	RetainUntil      *time.Time       `json:"retainUntil,omitempty"`
	LegalHoldId      *string          `json:"legalHoldId,omitempty"`
	CreatedAt        time.Time        `json:"createdAt"`
	ValidatedAt      *time.Time       `json:"validatedAt,omitempty"`
	PurgedAt         *time.Time       `json:"purgedAt,omitempty"`
	RecordVersion    int64            `json:"recordVersion"`
}

func (r ArtifactRecord) Validate() error {
	if err := validateNonEmptyString("retentionClass", r.RetentionClass); err != nil {
		return err
	}
	if err := validateOptionalNonEmptyString("legalHoldId", r.LegalHoldId); err != nil {
		return err
	}
	if err := ValidateSchemaFingerprint(r.ManifestSha256); err != nil {
		return fmt.Errorf("manifestSha256: %w", err)
	}
	return nil
}

type ArtifactEnvelopeFormat string

const ArtifactEnvelopeTDBA1 ArtifactEnvelopeFormat = "tdba1"

func (v ArtifactEnvelopeFormat) Validate() error {
	return validateStringEnum("artifact envelope", string(v), string(ArtifactEnvelopeTDBA1))
}

type ArtifactKind string

const (
	ArtifactKindSQLiteDatabaseImage ArtifactKind = "sqlite-database-image"
	ArtifactKindSQLiteLogicalExport ArtifactKind = "sqlite-logical-export"
	ArtifactKindPostgresCopyBundle  ArtifactKind = "postgres-copy-bundle"
	ArtifactKindPostgresSchemaDump  ArtifactKind = "postgres-schema-dump"
	ArtifactKindJSONLTableBundle    ArtifactKind = "jsonl-table-bundle"
)

func (v ArtifactKind) Validate() error {
	return validateStringEnum("artifact kind", string(v), string(ArtifactKindSQLiteDatabaseImage), string(ArtifactKindSQLiteLogicalExport),
		string(ArtifactKindPostgresCopyBundle), string(ArtifactKindPostgresSchemaDump), string(ArtifactKindJSONLTableBundle))
}

type Engine string

const (
	EngineSQLite   Engine = "sqlite"
	EnginePostgres Engine = "postgres"
)

func (v Engine) Validate() error {
	return validateStringEnum("engine", string(v), string(EngineSQLite), string(EnginePostgres))
}

type ArtifactCoverage string

const (
	ArtifactCoveragePrefetchNonauthoritative ArtifactCoverage = "prefetch-nonauthoritative"
	ArtifactCoverageConsistentSnapshot       ArtifactCoverage = "consistent-snapshot"
	ArtifactCoverageCompletePostFreeze       ArtifactCoverage = "complete-post-freeze"
	ArtifactCoverageArchivePoint             ArtifactCoverage = "archive-point"
	ArtifactCoverageExportSnapshot           ArtifactCoverage = "export-snapshot"
)

func (v ArtifactCoverage) Validate() error {
	return validateStringEnum("artifact coverage", string(v), string(ArtifactCoveragePrefetchNonauthoritative), string(ArtifactCoverageConsistentSnapshot),
		string(ArtifactCoverageCompletePostFreeze), string(ArtifactCoverageArchivePoint), string(ArtifactCoverageExportSnapshot))
}

type ArtifactCompression string

const (
	ArtifactCompressionNone ArtifactCompression = "none"
	ArtifactCompressionZstd ArtifactCompression = "zstd"
)

func (v ArtifactCompression) Validate() error {
	return validateStringEnum("artifact compression", string(v), string(ArtifactCompressionNone), string(ArtifactCompressionZstd))
}

type ArtifactEncryptionAlgorithm string

const ArtifactEncryptionAlgorithmAES256GCM ArtifactEncryptionAlgorithm = "AES-256-GCM"

func (v ArtifactEncryptionAlgorithm) Validate() error {
	return validateStringEnum("artifact encryption algorithm", string(v), string(ArtifactEncryptionAlgorithmAES256GCM))
}

type ArtifactAADProfile string

const ArtifactAADProfileTDBA1v1 ArtifactAADProfile = "tdba1-v1"

func (v ArtifactAADProfile) Validate() error {
	return validateStringEnum("artifact aad profile", string(v), string(ArtifactAADProfileTDBA1v1))
}

// ArtifactEncryption carries key-custody metadata, never plaintext key material.
type ArtifactEncryption struct {
	Algorithm      ArtifactEncryptionAlgorithm `json:"algorithm"`
	KeyId          string                      `json:"keyId"`
	WrappedDataKey string                      `json:"wrappedDataKey"`
	Nonce          string                      `json:"nonce"`
	AADProfile     ArtifactAADProfile          `json:"aadProfile"`
}

func (e ArtifactEncryption) Validate() error {
	if e.KeyId == "" {
		return fmt.Errorf("keyId must not be empty")
	}
	if _, err := base64.RawURLEncoding.DecodeString(e.WrappedDataKey); err != nil || e.WrappedDataKey == "" {
		return fmt.Errorf("wrappedDataKey must be non-empty base64url without padding")
	}
	nonce, err := base64.RawURLEncoding.DecodeString(e.Nonce)
	if err != nil {
		return fmt.Errorf("nonce must be base64url without padding")
	}
	if len(nonce) != 12 {
		return fmt.Errorf("nonce must decode to 12 bytes")
	}
	return nil
}

// TenantArtifactManifest is the immutable artifact description. In the tdba1
// header, storedByteLength and storedSha256 are excluded as catalog-only values.
type TenantArtifactManifest struct {
	FormatVersion            int                     `json:"formatVersion"`
	Envelope                 ArtifactEnvelopeFormat  `json:"envelope"`
	ArtifactId               ArtifactId              `json:"artifactId"`
	Purpose                  ArtifactPurpose         `json:"purpose"`
	ArtifactKind             ArtifactKind            `json:"artifactKind"`
	Engine                   Engine                  `json:"engine"`
	Isolation                IsolationMode           `json:"isolation"`
	TenantKey                *TenantKey              `json:"tenantKey,omitempty"`
	DatabaseId               *DatabaseId             `json:"databaseId,omitempty"`
	SchemaName               *string                 `json:"schemaName,omitempty"`
	ShardId                  *uint32                 `json:"shardId,omitempty"`
	SourceInstanceId         *InstanceId             `json:"sourceInstanceId,omitempty"`
	SourceOwnerEpoch         *int64                  `json:"sourceOwnerEpoch,omitempty"`
	MovementId               *MovementId             `json:"movementId,omitempty"`
	WriteFenceId             *FenceId                `json:"writeFenceId,omitempty"`
	WriteFenceSequence       *int64                  `json:"writeFenceSequence,omitempty"`
	BackupSequence           *int64                  `json:"backupSequence,omitempty"`
	Coverage                 ArtifactCoverage        `json:"coverage"`
	SchemaUnitId             *SchemaUnitId           `json:"schemaUnitId,omitempty"`
	TargetSchemaVersion      *int64                  `json:"targetSchemaVersion,omitempty"`
	AppliedSchemaVersion     *int64                  `json:"appliedSchemaVersion,omitempty"`
	SchemaFingerprint        *SchemaFingerprint      `json:"schemaFingerprint,omitempty"`
	SQLiteApplicationId      *int32                  `json:"sqliteApplicationId,omitempty"`
	TenantDbMetadataVersion  *int64                  `json:"tenantDbMetadataVersion,omitempty"`
	TableManifest            []TableArtifactEntry    `json:"tableManifest,omitempty"`
	SharedDependencyManifest []SharedDependencyEntry `json:"sharedDependencyManifest,omitempty"`
	PayloadMediaType         string                  `json:"payloadMediaType"`
	Compression              ArtifactCompression     `json:"compression"`
	Encryption               *ArtifactEncryption     `json:"encryption,omitempty"`
	PayloadByteLength        int64                   `json:"payloadByteLength"`
	PayloadSha256            *string                 `json:"payloadSha256,omitempty"`
	StoredByteLength         int64                   `json:"storedByteLength"`
	StoredSha256             string                  `json:"storedSha256"`
	CreatedAt                time.Time               `json:"createdAt"`
}

func (m TenantArtifactManifest) Validate() error {
	return m.validate(true)
}

// ValidateHeader validates the catalog-independent tdba1 header projection of
// a manifest. Catalog-only stored* fields are forbidden inside tdba1 headers
// and therefore are not required or interpreted here.
func (m TenantArtifactManifest) ValidateHeader() error {
	return m.validate(false)
}

func (m TenantArtifactManifest) validate(requireStoredSha256 bool) error {
	if err := validateOptionalNonEmptyString("schemaName", m.SchemaName); err != nil {
		return err
	}
	if err := validateNonEmptyString("payloadMediaType", m.PayloadMediaType); err != nil {
		return err
	}
	if requireStoredSha256 {
		if err := ValidateSchemaFingerprint(m.StoredSha256); err != nil {
			return fmt.Errorf("storedSha256: %w", err)
		}
	} else if m.StoredSha256 != "" {
		if err := ValidateSchemaFingerprint(m.StoredSha256); err != nil {
			return fmt.Errorf("storedSha256: %w", err)
		}
	}
	if m.ShardId != nil {
		if err := ValidateVirtualShardId(*m.ShardId); err != nil {
			return fmt.Errorf("shardId: %w", err)
		}
	}
	if m.FormatVersion != 1 {
		return fmt.Errorf("formatVersion must be 1")
	}
	if m.PayloadByteLength < 0 || m.StoredByteLength < 0 {
		return fmt.Errorf("byte lengths must not be negative")
	}
	if m.PayloadSha256 != nil {
		if err := ValidateSchemaFingerprint(*m.PayloadSha256); err != nil {
			return fmt.Errorf("payloadSha256: %w", err)
		}
	}
	if m.Encryption != nil {
		if m.PayloadSha256 != nil {
			return fmt.Errorf("payloadSha256 must be omitted from cleartext headers for encrypted artifacts")
		}
	} else if m.PayloadSha256 == nil {
		return fmt.Errorf("unencrypted artifact headers must include payloadSha256")
	}
	return nil
}

type DownloadGrantState string

const (
	DownloadGrantActive    DownloadGrantState = "active"
	DownloadGrantExpired   DownloadGrantState = "expired"
	DownloadGrantRevoked   DownloadGrantState = "revoked"
	DownloadGrantExhausted DownloadGrantState = "exhausted"
	DownloadGrantPurged    DownloadGrantState = "purged"
)

func (v DownloadGrantState) Validate() error {
	return validateStringEnum("download grant state", string(v), string(DownloadGrantActive), string(DownloadGrantExpired), string(DownloadGrantRevoked), string(DownloadGrantExhausted), string(DownloadGrantPurged))
}

type DownloadGrantDelivery string

const (
	DownloadGrantDeliveryApplicationMediated DownloadGrantDelivery = "application-mediated"
	DownloadGrantDeliverySignedURL           DownloadGrantDelivery = "signed-url"
)

func (v DownloadGrantDelivery) Validate() error {
	return validateStringEnum("download grant delivery", string(v), string(DownloadGrantDeliveryApplicationMediated), string(DownloadGrantDeliverySignedURL))
}

type DownloadGrant struct {
	GrantId          GrantId               `json:"grantId"`
	ExportId         ArtifactId            `json:"exportId"`
	TenantKey        TenantKey             `json:"tenantKey"`
	State            DownloadGrantState    `json:"state"`
	RequesterRef     string                `json:"requesterRef"`
	Delivery         DownloadGrantDelivery `json:"delivery"`
	ExpiresAt        time.Time             `json:"expiresAt"`
	MaxDownloads     *int                  `json:"maxDownloads,omitempty"`
	DownloadCount    int                   `json:"downloadCount"`
	CreatedAt        time.Time             `json:"createdAt"`
	LastDownloadedAt *time.Time            `json:"lastDownloadedAt,omitempty"`
	RevokedAt        *time.Time            `json:"revokedAt,omitempty"`
	RecordVersion    int64                 `json:"recordVersion"`
}

type InventoryTableOwnership string

const (
	InventoryOwnershipTenant          InventoryTableOwnership = "tenant"
	InventoryOwnershipSharedReference InventoryTableOwnership = "shared-reference"
	InventoryOwnershipInternal        InventoryTableOwnership = "internal"
	InventoryOwnershipDerived         InventoryTableOwnership = "derived"
)

func (v InventoryTableOwnership) Validate() error {
	return validateStringEnum("inventory table ownership", string(v), string(InventoryOwnershipTenant), string(InventoryOwnershipSharedReference), string(InventoryOwnershipInternal), string(InventoryOwnershipDerived))
}

type TenantDataInventoryTable struct {
	Table                 string                  `json:"table"`
	TenantKeyColumn       string                  `json:"tenantKeyColumn"`
	Ownership             InventoryTableOwnership `json:"ownership"`
	IncludeInTenantExport bool                    `json:"includeInTenantExport"`
	ExportOrder           int                     `json:"exportOrder"`
	EraseOrder            int                     `json:"eraseOrder"`
	ForeignKeys           []JSONObject            `json:"foreignKeys"`
	PIIColumns            []string                `json:"piiColumns,omitempty"`
	ExclusionReason       *string                 `json:"exclusionReason,omitempty"`
}

type TenantDataInventory struct {
	InventoryVersion   string                     `json:"inventoryVersion"`
	Tables             []TenantDataInventoryTable `json:"tables"`
	ExternalObjectRefs []JSONObject               `json:"externalObjectRefs,omitempty"`
}

type ErasureScope string

const (
	ErasureScopeTenant      ErasureScope = "tenant"
	ErasureScopeDataSubject ErasureScope = "data-subject"
)

func (v ErasureScope) Validate() error {
	return validateStringEnum("erasure scope", string(v), string(ErasureScopeTenant), string(ErasureScopeDataSubject))
}

type ErasureState string

const (
	ErasurePending     ErasureState = "pending"
	ErasureApproved    ErasureState = "approved"
	ErasureQuiescing   ErasureState = "quiescing"
	ErasureDeleting    ErasureState = "deleting"
	ErasurePropagating ErasureState = "propagating"
	ErasureCompleted   ErasureState = "completed"
	ErasureBlocked     ErasureState = "blocked"
	ErasureFailed      ErasureState = "failed"
	ErasureCancelled   ErasureState = "cancelled"
)

func (v ErasureState) Validate() error {
	return validateStringEnum("erasure state", string(v), string(ErasurePending), string(ErasureApproved), string(ErasureQuiescing), string(ErasureDeleting),
		string(ErasurePropagating), string(ErasureCompleted), string(ErasureBlocked), string(ErasureFailed), string(ErasureCancelled))
}

type CopyPropagationState string

const (
	CopyPropagationPending            CopyPropagationState = "pending"
	CopyPropagationInProgress         CopyPropagationState = "in-progress"
	CopyPropagationCompleted          CopyPropagationState = "completed"
	CopyPropagationBlocked            CopyPropagationState = "blocked"
	CopyPropagationNotApplicable      CopyPropagationState = "not-applicable"
	CopyPropagationRetentionException CopyPropagationState = "retention-exception"
)

func (v CopyPropagationState) Validate() error {
	return validateStringEnum("copy propagation state", string(v), string(CopyPropagationPending), string(CopyPropagationInProgress), string(CopyPropagationCompleted),
		string(CopyPropagationBlocked), string(CopyPropagationNotApplicable), string(CopyPropagationRetentionException))
}

type CopyClass string

const (
	CopyClassPrimary            CopyClass = "primary"
	CopyClassQuarantine         CopyClass = "quarantine"
	CopyClassTransferArtifact   CopyClass = "transfer-artifact"
	CopyClassBackupArtifact     CopyClass = "backup-artifact"
	CopyClassArchiveArtifact    CopyClass = "archive-artifact"
	CopyClassExportArtifact     CopyClass = "export-artifact"
	CopyClassDownloadCache      CopyClass = "download-cache"
	CopyClassReplica            CopyClass = "replica"
	CopyClassObjectVersion      CopyClass = "object-version"
	CopyClassControlPlane       CopyClass = "control-plane"
	CopyClassControlPlaneBackup CopyClass = "control-plane-backup"
	CopyClassLogTrace           CopyClass = "log-trace"
	CopyClassDeliveredCopy      CopyClass = "delivered-copy"
)

func (v CopyClass) Validate() error {
	return validateStringEnum("copy class", string(v), string(CopyClassPrimary), string(CopyClassQuarantine), string(CopyClassTransferArtifact),
		string(CopyClassBackupArtifact), string(CopyClassArchiveArtifact), string(CopyClassExportArtifact), string(CopyClassDownloadCache),
		string(CopyClassReplica), string(CopyClassObjectVersion), string(CopyClassControlPlane), string(CopyClassControlPlaneBackup),
		string(CopyClassLogTrace), string(CopyClassDeliveredCopy))
}

type LegalException struct {
	Type         string    `json:"type"`
	AuthorityRef string    `json:"authorityRef"`
	ExpiresAt    time.Time `json:"expiresAt"`
}

// ErasureRecord is a privacy-minimized erasure state/propagation tombstone.
type ErasureRecord struct {
	ErasureId                ErasureId       `json:"erasureId"`
	TenantKey                *TenantKey      `json:"tenantKey,omitempty"`
	DataSubjectRef           *string         `json:"dataSubjectRef,omitempty"`
	Scope                    ErasureScope    `json:"scope"`
	State                    ErasureState    `json:"state"`
	LegalException           *LegalException `json:"legalException,omitempty"`
	RequestedAt              time.Time       `json:"requestedAt"`
	DueAt                    time.Time       `json:"dueAt"`
	CopyPropagation          JSONObject      `json:"copyPropagation"`
	SuppressionRequiredUntil time.Time       `json:"suppressionRequiredUntil"`
	EvidenceHash             *string         `json:"evidenceHash,omitempty"`
	CompletedAt              *time.Time      `json:"completedAt,omitempty"`
	RecordVersion            int64           `json:"recordVersion"`
}

type PlacementNamespaceHashAlgorithm string

const PlacementHashSHA256First8BEModV PlacementNamespaceHashAlgorithm = "sha256-first8be-mod-v"

func (v PlacementNamespaceHashAlgorithm) Validate() error {
	return validateStringEnum("placement hash algorithm", string(v), string(PlacementHashSHA256First8BEModV))
}

type PlacementNamespaceState string

const (
	PlacementNamespaceActive  PlacementNamespaceState = "active"
	PlacementNamespaceFrozen  PlacementNamespaceState = "frozen"
	PlacementNamespaceRetired PlacementNamespaceState = "retired"
)

func (v PlacementNamespaceState) Validate() error {
	return validateStringEnum("placement namespace state", string(v), string(PlacementNamespaceActive), string(PlacementNamespaceFrozen), string(PlacementNamespaceRetired))
}

type PlacementNamespace struct {
	NamespaceId                 string                          `json:"namespaceId"`
	VirtualShardCount           int                             `json:"virtualShardCount"`
	QueryPhysicalShardGroupSize int                             `json:"queryPhysicalShardGroupSize"`
	HashAlgorithm               PlacementNamespaceHashAlgorithm `json:"hashAlgorithm"`
	HashVersion                 int                             `json:"hashVersion"`
	State                       PlacementNamespaceState         `json:"state"`
	CreatedAt                   time.Time                       `json:"createdAt"`
	RecordVersion               int64                           `json:"recordVersion"`
}

func (r PlacementNamespace) Validate() error {
	if r.NamespaceId == "" {
		return fmt.Errorf("namespaceId must not be empty")
	}
	if r.VirtualShardCount < 0 || r.VirtualShardCount > MaxVirtualShardCount {
		return fmt.Errorf("virtualShardCount outside int32 conversion bounds")
	}
	if err := ValidateVirtualShardCount(uint32(r.VirtualShardCount)); err != nil {
		return err
	}
	if r.QueryPhysicalShardGroupSize < 0 || r.QueryPhysicalShardGroupSize > MaxQueryPhysicalShardGroupSize {
		return fmt.Errorf("queryPhysicalShardGroupSize outside int32 conversion bounds")
	}
	if err := ValidateQueryPhysicalShardGroupSize(uint32(r.QueryPhysicalShardGroupSize)); err != nil {
		return err
	}
	if r.HashVersion != 1 {
		return fmt.Errorf("hashVersion must be 1")
	}
	return nil
}

type PhysicalShardState string

const (
	PhysicalShardPlanned      PhysicalShardState = "planned"
	PhysicalShardProvisioning PhysicalShardState = "provisioning"
	PhysicalShardActive       PhysicalShardState = "active"
	PhysicalShardDeleting     PhysicalShardState = "deleting"
	PhysicalShardRetired      PhysicalShardState = "retired"
)

func (v PhysicalShardState) Validate() error {
	return validateStringEnum("physical shard state", string(v), string(PhysicalShardPlanned), string(PhysicalShardProvisioning), string(PhysicalShardActive), string(PhysicalShardDeleting), string(PhysicalShardRetired))
}

type PhysicalShardRecord struct {
	NamespaceId        string             `json:"namespaceId"`
	PhysicalShardIndex int                `json:"physicalShardIndex"`
	DatabaseId         DatabaseId         `json:"databaseId"`
	FirstShardId       int                `json:"firstShardId"`
	ShardCount         int                `json:"shardCount"`
	State              PhysicalShardState `json:"state"`
	SchemaUnitId       SchemaUnitId       `json:"schemaUnitId"`
	CreatedAt          time.Time          `json:"createdAt"`
	UpdatedAt          time.Time          `json:"updatedAt"`
	RecordVersion      int64              `json:"recordVersion"`
}

func (r PhysicalShardRecord) Validate() error {
	if err := validateNonEmptyString("namespaceId", r.NamespaceId); err != nil {
		return err
	}
	if err := validatePhysicalShardIndexInt(r.PhysicalShardIndex); err != nil {
		return fmt.Errorf("physicalShardIndex: %w", err)
	}
	if r.ShardCount < 1 || r.ShardCount > MaxQueryPhysicalShardGroupSize || !isPowerOfTwo(uint32(r.ShardCount)) {
		return fmt.Errorf("shardCount must be a power of two in [1,%d]", MaxQueryPhysicalShardGroupSize)
	}
	if err := validateVirtualShardIdInt(r.FirstShardId); err != nil {
		return fmt.Errorf("firstShardId: %w", err)
	}
	return nil
}

type InstanceState string

const (
	InstanceJoining        InstanceState = "joining"
	InstanceActive         InstanceState = "active"
	InstanceDraining       InstanceState = "draining"
	InstanceOffline        InstanceState = "offline"
	InstanceDecommissioned InstanceState = "decommissioned"
)

func (v InstanceState) Validate() error {
	return validateStringEnum("instance state", string(v), string(InstanceJoining), string(InstanceActive), string(InstanceDraining), string(InstanceOffline), string(InstanceDecommissioned))
}

type InstanceRecord struct {
	InstanceId      InstanceId    `json:"instanceId"`
	IncarnationId   IncarnationId `json:"incarnationId"`
	State           InstanceState `json:"state"`
	StorageAffinity string        `json:"storageAffinity"`
	CapacityWeight  *float64      `json:"capacityWeight,omitempty"`
	Endpoint        *string       `json:"endpoint,omitempty"`
	StartedAt       time.Time     `json:"startedAt"`
	LastHeartbeatAt *time.Time    `json:"lastHeartbeatAt,omitempty"`
	Metadata        JSONObject    `json:"metadata,omitempty"`
	RecordVersion   int64         `json:"recordVersion"`
}

type ShardAssignmentState string

const (
	ShardAssignmentActive         ShardAssignmentState = "active"
	ShardAssignmentRedistributing ShardAssignmentState = "redistributing"
	ShardAssignmentDraining       ShardAssignmentState = "draining"
	ShardAssignmentInactive       ShardAssignmentState = "inactive"
)

func (v ShardAssignmentState) Validate() error {
	return validateStringEnum("shard assignment state", string(v), string(ShardAssignmentActive), string(ShardAssignmentRedistributing), string(ShardAssignmentDraining), string(ShardAssignmentInactive))
}

// ShardAssignment is deterministic provisioning/redistribution intent, never
// serving authority for an existing database.
type ShardAssignment struct {
	NamespaceId      string               `json:"namespaceId"`
	ShardId          int                  `json:"shardId"`
	OwnerInstanceId  InstanceId           `json:"ownerInstanceId"`
	State            ShardAssignmentState `json:"state"`
	Generation       int64                `json:"generation"`
	TargetInstanceId *InstanceId          `json:"targetInstanceId,omitempty"`
	ActiveBatchId    *BatchId             `json:"activeBatchId,omitempty"`
	UpdatedAt        time.Time            `json:"updatedAt"`
	RecordVersion    int64                `json:"recordVersion"`
}

func (r ShardAssignment) Validate() error {
	if err := validateNonEmptyString("namespaceId", r.NamespaceId); err != nil {
		return err
	}
	if err := validateVirtualShardIdInt(r.ShardId); err != nil {
		return fmt.Errorf("shardId: %w", err)
	}
	return nil
}

type PlacementState string

const (
	PlacementInactive     PlacementState = "inactive"
	PlacementProvisioning PlacementState = "provisioning"
	PlacementActivating   PlacementState = "activating"
	PlacementActive       PlacementState = "active"
	PlacementMovingOut    PlacementState = "moving-out"
	PlacementMovingIn     PlacementState = "moving-in"
	PlacementQuiesced     PlacementState = "quiesced"
	PlacementRestoring    PlacementState = "restoring"
	PlacementFenced       PlacementState = "fenced"
	PlacementDeleting     PlacementState = "deleting"
	PlacementQuarantined  PlacementState = "quarantined"
	PlacementFailed       PlacementState = "failed"
)

func (v PlacementState) Validate() error {
	return validateStringEnum("placement state", string(v), string(PlacementInactive), string(PlacementProvisioning), string(PlacementActivating),
		string(PlacementActive), string(PlacementMovingOut), string(PlacementMovingIn), string(PlacementQuiesced), string(PlacementRestoring),
		string(PlacementFenced), string(PlacementDeleting), string(PlacementQuarantined), string(PlacementFailed))
}

type DataReadiness string

const (
	DataReadinessUnknown         DataReadiness = "unknown"
	DataReadinessLocalReady      DataReadiness = "local-ready"
	DataReadinessCopyVerified    DataReadiness = "copy-verified"
	DataReadinessRestoreVerified DataReadiness = "restore-verified"
	DataReadinessHandoffClosed   DataReadiness = "handoff-closed"
)

func (v DataReadiness) Validate() error {
	return validateStringEnum("data readiness", string(v), string(DataReadinessUnknown), string(DataReadinessLocalReady), string(DataReadinessCopyVerified), string(DataReadinessRestoreVerified), string(DataReadinessHandoffClosed))
}

// PlacementRecord is the only serving authority for SQLite ownership.
type PlacementRecord struct {
	DatabaseId               DatabaseId         `json:"databaseId"`
	TenantKey                *TenantKey         `json:"tenantKey,omitempty"`
	ShardId                  int                `json:"shardId"`
	PhysicalShardIndex       *int               `json:"physicalShardIndex,omitempty"`
	OwnerInstanceId          InstanceId         `json:"ownerInstanceId"`
	OwnerEpoch               int64              `json:"ownerEpoch"`
	PlacementGeneration      *int64             `json:"placementGeneration,omitempty"`
	State                    PlacementState     `json:"state"`
	DataReadiness            DataReadiness      `json:"dataReadiness"`
	TargetInstanceId         *InstanceId        `json:"targetInstanceId,omitempty"`
	ActiveMovementId         *MovementId        `json:"activeMovementId,omitempty"`
	ActivationBarrierBatchId *BatchId           `json:"activationBarrierBatchId,omitempty"`
	WriteFenceId             *FenceId           `json:"writeFenceId,omitempty"`
	WriteFenceSequence       *int64             `json:"writeFenceSequence,omitempty"`
	SchemaFreezeId           *FenceId           `json:"schemaFreezeId,omitempty"`
	StorageUri               string             `json:"storageUri"`
	SchemaFingerprint        *SchemaFingerprint `json:"schemaFingerprint,omitempty"`
	RecordVersion            int64              `json:"recordVersion"`
	UpdatedAt                time.Time          `json:"updatedAt"`
}

func (r PlacementRecord) Validate() error {
	if r.PhysicalShardIndex != nil {
		if err := validatePhysicalShardIndexInt(*r.PhysicalShardIndex); err != nil {
			return fmt.Errorf("physicalShardIndex: %w", err)
		}
	}
	if err := validateNonEmptyString("storageUri", r.StorageUri); err != nil {
		return err
	}
	if err := validateVirtualShardIdInt(r.ShardId); err != nil {
		return fmt.Errorf("shardId: %w", err)
	}
	return nil
}

type MovementKind string

const (
	MovementKindRebalance          MovementKind = "rebalance"
	MovementKindScaleIn            MovementKind = "scale-in"
	MovementKindScaleOut           MovementKind = "scale-out"
	MovementKindOperatorMove       MovementKind = "operator-move"
	MovementKindRestoreFailover    MovementKind = "restore-failover"
	MovementKindHotTenantMove      MovementKind = "hot-tenant-move"
	MovementKindSameStorageHandoff MovementKind = "same-storage-handoff"
)

func (v MovementKind) Validate() error {
	return validateStringEnum("movement kind", string(v), string(MovementKindRebalance), string(MovementKindScaleIn), string(MovementKindScaleOut),
		string(MovementKindOperatorMove), string(MovementKindRestoreFailover), string(MovementKindHotTenantMove), string(MovementKindSameStorageHandoff))
}

type SourceParticipation string

const (
	SourceParticipationParticipatingSource SourceParticipation = "participating-source"
	SourceParticipationAttestedSourceDeath SourceParticipation = "attested-source-death"
)

func (v SourceParticipation) Validate() error {
	return validateStringEnum("source participation", string(v), string(SourceParticipationParticipatingSource), string(SourceParticipationAttestedSourceDeath))
}

type MovementState string

const (
	MovementPlanned        MovementState = "planned"
	MovementInitiated      MovementState = "initiated"
	MovementPrefetching    MovementState = "prefetching"
	MovementQuiescing      MovementState = "quiescing"
	MovementFinalCopying   MovementState = "final-copying"
	MovementHandoffClosing MovementState = "handoff-closing"
	MovementVerifying      MovementState = "verifying"
	MovementSwitching      MovementState = "switching"
	MovementCompleted      MovementState = "completed"
	MovementAborting       MovementState = "aborting"
	MovementAborted        MovementState = "aborted"
	MovementBlocked        MovementState = "blocked"
	MovementFailed         MovementState = "failed"
)

func (v MovementState) Validate() error {
	return validateStringEnum("movement state", string(v), string(MovementPlanned), string(MovementInitiated), string(MovementPrefetching),
		string(MovementQuiescing), string(MovementFinalCopying), string(MovementHandoffClosing), string(MovementVerifying), string(MovementSwitching),
		string(MovementCompleted), string(MovementAborting), string(MovementAborted), string(MovementBlocked), string(MovementFailed))
}

type MovementRecord struct {
	MovementId          MovementId          `json:"movementId"`
	IdempotencyKey      string              `json:"idempotencyKey"`
	DatabaseId          DatabaseId          `json:"databaseId"`
	ShardId             int                 `json:"shardId"`
	BatchId             *BatchId            `json:"batchId,omitempty"`
	Kind                MovementKind        `json:"kind"`
	SourceInstanceId    InstanceId          `json:"sourceInstanceId"`
	TargetInstanceId    InstanceId          `json:"targetInstanceId"`
	SourceOwnerEpoch    int64               `json:"sourceOwnerEpoch"`
	SourceParticipation SourceParticipation `json:"sourceParticipation"`
	State               MovementState       `json:"state"`
	SchemaFreezeId      *FenceId            `json:"schemaFreezeId,omitempty"`
	WriteFenceId        *FenceId            `json:"writeFenceId,omitempty"`
	PrefetchArtifactId  *ArtifactId         `json:"prefetchArtifactId,omitempty"`
	FinalArtifactId     *ArtifactId         `json:"finalArtifactId,omitempty"`
	BytesCopied         *int64              `json:"bytesCopied,omitempty"`
	ErrorCode           *ErrorCode          `json:"errorCode,omitempty"`
	Evidence            JSONObject          `json:"evidence,omitempty"`
	CreatedAt           time.Time           `json:"createdAt"`
	UpdatedAt           time.Time           `json:"updatedAt"`
	RecordVersion       int64               `json:"recordVersion"`
}

func (r MovementRecord) Validate() error {
	if err := validateNonEmptyString("idempotencyKey", r.IdempotencyKey); err != nil {
		return err
	}
	if err := validateVirtualShardIdInt(r.ShardId); err != nil {
		return fmt.Errorf("shardId: %w", err)
	}
	return nil
}

type RedistributionPlanState string

const (
	RedistributionPlanPlanned   RedistributionPlanState = "planned"
	RedistributionPlanExecuting RedistributionPlanState = "executing"
	RedistributionPlanCompleted RedistributionPlanState = "completed"
	RedistributionPlanAborted   RedistributionPlanState = "aborted"
	RedistributionPlanFailed    RedistributionPlanState = "failed"
)

func (v RedistributionPlanState) Validate() error {
	return validateStringEnum("redistribution plan state", string(v), string(RedistributionPlanPlanned), string(RedistributionPlanExecuting),
		string(RedistributionPlanCompleted), string(RedistributionPlanAborted), string(RedistributionPlanFailed))
}

type RedistributionPlan struct {
	PlanId             PlanId                  `json:"planId"`
	NamespaceId        string                  `json:"namespaceId"`
	State              RedistributionPlanState `json:"state"`
	MembershipSnapshot JSONObject              `json:"membershipSnapshot"`
	BatchIds           []BatchId               `json:"batchIds"`
	Reason             string                  `json:"reason"`
	CreatedAt          time.Time               `json:"createdAt"`
	UpdatedAt          time.Time               `json:"updatedAt"`
	RecordVersion      int64                   `json:"recordVersion"`
}

type ShardMovementBatchState string

const (
	ShardMovementBatchPlanned    ShardMovementBatchState = "planned"
	ShardMovementBatchExecuting  ShardMovementBatchState = "executing"
	ShardMovementBatchCompleting ShardMovementBatchState = "completing"
	ShardMovementBatchCommitted  ShardMovementBatchState = "committed"
	ShardMovementBatchAborting   ShardMovementBatchState = "aborting"
	ShardMovementBatchAborted    ShardMovementBatchState = "aborted"
	ShardMovementBatchFailed     ShardMovementBatchState = "failed"
)

func (v ShardMovementBatchState) Validate() error {
	return validateStringEnum("shard movement batch state", string(v), string(ShardMovementBatchPlanned), string(ShardMovementBatchExecuting),
		string(ShardMovementBatchCompleting), string(ShardMovementBatchCommitted), string(ShardMovementBatchAborting), string(ShardMovementBatchAborted), string(ShardMovementBatchFailed))
}

type ShardMovementBatchItem struct {
	DatabaseId        DatabaseId  `json:"databaseId"`
	MovementId        *MovementId `json:"movementId,omitempty"`
	State             string      `json:"state"`
	DirectProvisioned bool        `json:"directProvisioned"`
}

type ShardMovementBatch struct {
	BatchId              BatchId                  `json:"batchId"`
	PlanId               PlanId                   `json:"planId"`
	FirstShardId         int                      `json:"firstShardId"`
	ShardCount           int                      `json:"shardCount"`
	SourceInstanceId     InstanceId               `json:"sourceInstanceId"`
	TargetInstanceId     InstanceId               `json:"targetInstanceId"`
	AssignmentGeneration int64                    `json:"assignmentGeneration"`
	State                ShardMovementBatchState  `json:"state"`
	Items                []ShardMovementBatchItem `json:"items"`
	CreatedAt            time.Time                `json:"createdAt"`
	UpdatedAt            time.Time                `json:"updatedAt"`
	RecordVersion        int64                    `json:"recordVersion"`
}

func (r ShardMovementBatch) Validate() error {
	if r.ShardCount < 1 || r.ShardCount > MaxQueryPhysicalShardGroupSize || !isPowerOfTwo(uint32(r.ShardCount)) {
		return fmt.Errorf("shardCount must be a power of two in [1,%d]", MaxQueryPhysicalShardGroupSize)
	}
	if err := validateVirtualShardIdInt(r.FirstShardId); err != nil {
		return fmt.Errorf("firstShardId: %w", err)
	}
	return nil
}

type SchemaUnitScope string

const (
	SchemaUnitScopeSQLiteDatabase      SchemaUnitScope = "sqlite-database"
	SchemaUnitScopeSQLitePhysicalShard SchemaUnitScope = "sqlite-physical-shard"
	SchemaUnitScopePostgresQueryShared SchemaUnitScope = "postgres-query-shared"
	SchemaUnitScopePostgresSchema      SchemaUnitScope = "postgres-schema"
)

func (v SchemaUnitScope) Validate() error {
	return validateStringEnum("schema unit scope", string(v), string(SchemaUnitScopeSQLiteDatabase), string(SchemaUnitScopeSQLitePhysicalShard), string(SchemaUnitScopePostgresQueryShared), string(SchemaUnitScopePostgresSchema))
}

type SchemaUnitState string

const (
	SchemaUnitPending         SchemaUnitState = "pending"
	SchemaUnitClaimed         SchemaUnitState = "claimed"
	SchemaUnitReconciling     SchemaUnitState = "reconciling"
	SchemaUnitVerifying       SchemaUnitState = "verifying"
	SchemaUnitCurrent         SchemaUnitState = "current"
	SchemaUnitFailedRetryable SchemaUnitState = "failed-retryable"
	SchemaUnitFailedFinal     SchemaUnitState = "failed-final"
	SchemaUnitBlocked         SchemaUnitState = "blocked"
)

func (v SchemaUnitState) Validate() error {
	return validateStringEnum("schema unit state", string(v), string(SchemaUnitPending), string(SchemaUnitClaimed), string(SchemaUnitReconciling),
		string(SchemaUnitVerifying), string(SchemaUnitCurrent), string(SchemaUnitFailedRetryable), string(SchemaUnitFailedFinal), string(SchemaUnitBlocked))
}

type SchemaUnitRecord struct {
	SchemaUnitId                  SchemaUnitId       `json:"schemaUnitId"`
	Engine                        Engine             `json:"engine"`
	Scope                         SchemaUnitScope    `json:"scope"`
	DatabaseId                    *DatabaseId        `json:"databaseId,omitempty"`
	TenantKey                     *TenantKey         `json:"tenantKey,omitempty"`
	SchemaName                    *string            `json:"schemaName,omitempty"`
	TargetSchemaVersion           int64              `json:"targetSchemaVersion"`
	AppliedSchemaVersion          *int64             `json:"appliedSchemaVersion,omitempty"`
	MinimumToleratedSchemaVersion int64              `json:"minimumToleratedSchemaVersion"`
	SchemaFingerprint             *SchemaFingerprint `json:"schemaFingerprint,omitempty"`
	State                         SchemaUnitState    `json:"state"`
	ClaimedBy                     *string            `json:"claimedBy,omitempty"`
	ClaimToken                    *string            `json:"claimToken,omitempty"`
	ClaimExpiresAt                *time.Time         `json:"claimExpiresAt,omitempty"`
	Attempts                      int                `json:"attempts"`
	LastError                     *string            `json:"lastError,omitempty"`
	UpdatedAt                     time.Time          `json:"updatedAt"`
	RecordVersion                 int64              `json:"recordVersion"`
}

type WriteFenceScope string

const WriteFenceScopeApplicationWritesAndTenantDBContent WriteFenceScope = "application-writes-and-tenantdb-content"

func (v WriteFenceScope) Validate() error {
	return validateStringEnum("write fence scope", string(v), string(WriteFenceScopeApplicationWritesAndTenantDBContent))
}

type WriteFenceState string

const (
	WriteFenceActive     WriteFenceState = "active"
	WriteFenceReleased   WriteFenceState = "released"
	WriteFenceSuperseded WriteFenceState = "superseded"
)

func (v WriteFenceState) Validate() error {
	return validateStringEnum("write fence state", string(v), string(WriteFenceActive), string(WriteFenceReleased), string(WriteFenceSuperseded))
}

// WriteFence is durable control-plane/local-journal evidence, not merely memory.
type WriteFence struct {
	FenceId       FenceId         `json:"fenceId"`
	DatabaseId    DatabaseId      `json:"databaseId"`
	OwnerEpoch    int64           `json:"ownerEpoch"`
	MovementId    *MovementId     `json:"movementId,omitempty"`
	FenceSequence int64           `json:"fenceSequence"`
	Scope         WriteFenceScope `json:"scope"`
	State         WriteFenceState `json:"state"`
	CreatedAt     time.Time       `json:"createdAt"`
	ReleasedAt    *time.Time      `json:"releasedAt,omitempty"`
}

func (r LifecycleOperationRecord) Validate() error {
	if err := validateNonEmptyString("idempotencyKey", r.IdempotencyKey); err != nil {
		return err
	}
	if err := validateOptionalNonEmptyString("tenantIdHash", r.TenantIdHash); err != nil {
		return err
	}
	if err := validateNonEmptyString("actorRef", r.ActorRef); err != nil {
		return err
	}
	return validateOptionalNonEmptyString("approvalRef", r.ApprovalRef)
}

func (r LegalHold) Validate() error {
	if err := validateNonEmptyString("legalHoldId", r.LegalHoldId); err != nil {
		return err
	}
	if err := validateNonEmptyString("scope", r.Scope); err != nil {
		return err
	}
	return validateNonEmptyString("authorityRef", r.AuthorityRef)
}

func (r DownloadGrant) Validate() error {
	if err := validateNonEmptyString("requesterRef", r.RequesterRef); err != nil {
		return err
	}
	if r.MaxDownloads != nil && *r.MaxDownloads < 1 {
		return fmt.Errorf("maxDownloads must be at least 1")
	}
	if r.DownloadCount < 0 {
		return fmt.Errorf("downloadCount must not be negative")
	}
	return nil
}

func (r TenantDataInventory) Validate() error {
	return validateNonEmptyString("inventoryVersion", r.InventoryVersion)
}

func (r TenantDataInventoryTable) Validate() error {
	if err := validateNonEmptyString("table", r.Table); err != nil {
		return err
	}
	if err := validateNonEmptyString("tenantKeyColumn", r.TenantKeyColumn); err != nil {
		return err
	}
	if r.ExportOrder < 0 || r.EraseOrder < 0 {
		return fmt.Errorf("exportOrder and eraseOrder must not be negative")
	}
	for _, column := range r.PIIColumns {
		if err := validateNonEmptyString("piiColumns member", column); err != nil {
			return err
		}
	}
	return validateOptionalNonEmptyString("exclusionReason", r.ExclusionReason)
}

func (r LegalException) Validate() error {
	if err := validateNonEmptyString("type", r.Type); err != nil {
		return err
	}
	return validateNonEmptyString("authorityRef", r.AuthorityRef)
}

func copyPropagationEntryObject(value any) (map[string]any, bool) {
	switch entry := value.(type) {
	case map[string]any:
		return entry, true
	case JSONObject:
		return map[string]any(entry), true
	default:
		return nil, false
	}
}

func validateCopyPropagationTimestamp(path string, value any) error {
	text, ok := value.(string)
	if !ok {
		return fmt.Errorf("%s: expected string", path)
	}
	if _, err := ParseCanonicalTimestamp(text); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}

func validateCopyPropagation(copyPropagation JSONObject) error {
	if copyPropagation == nil {
		return fmt.Errorf("copyPropagation must not be nil")
	}
	for key, value := range copyPropagation {
		if err := CopyClass(key).Validate(); err != nil {
			return fmt.Errorf("copyPropagation key must be a stable copy class: %w", err)
		}
		path := "copyPropagation." + key
		entry, ok := copyPropagationEntryObject(value)
		if !ok {
			return fmt.Errorf("%s: expected object for propagation entry", path)
		}
		for field := range entry {
			switch field {
			case "state", "evidenceRef", "retentionExceptionExpiresAt", "updatedAt":
			default:
				return fmt.Errorf("%s: unknown field %q", path, field)
			}
		}
		stateValue, exists := entry["state"]
		if !exists {
			return fmt.Errorf("%s: missing required field %q", path, "state")
		}
		stateText, ok := stateValue.(string)
		if !ok {
			return fmt.Errorf("%s.state: expected string", path)
		}
		state := CopyPropagationState(stateText)
		if err := state.Validate(); err != nil {
			return fmt.Errorf("%s.state: %w", path, err)
		}
		if evidenceValue, exists := entry["evidenceRef"]; exists {
			evidence, ok := evidenceValue.(string)
			if !ok {
				return fmt.Errorf("%s.evidenceRef: expected string", path)
			}
			if evidence == "" {
				return fmt.Errorf("%s.evidenceRef must not be empty", path)
			}
		}
		for _, field := range []string{"retentionExceptionExpiresAt", "updatedAt"} {
			if timestampValue, exists := entry[field]; exists {
				if err := validateCopyPropagationTimestamp(path+"."+field, timestampValue); err != nil {
					return err
				}
			}
		}
		if state == CopyPropagationRetentionException {
			if _, exists := entry["evidenceRef"]; !exists {
				return fmt.Errorf("%s: missing required field %q", path, "evidenceRef")
			}
			if _, exists := entry["retentionExceptionExpiresAt"]; !exists {
				return fmt.Errorf("%s: missing required field %q", path, "retentionExceptionExpiresAt")
			}
		}
	}
	return nil
}

func (r ErasureRecord) Validate() error {
	if err := validateOptionalNonEmptyString("dataSubjectRef", r.DataSubjectRef); err != nil {
		return err
	}
	if err := validateOptionalNonEmptyString("evidenceHash", r.EvidenceHash); err != nil {
		return err
	}
	return validateCopyPropagation(r.CopyPropagation)
}

func (r InstanceRecord) Validate() error {
	if err := validateNonEmptyString("storageAffinity", r.StorageAffinity); err != nil {
		return err
	}
	return validateOptionalNonEmptyString("endpoint", r.Endpoint)
}

func (r RedistributionPlan) Validate() error {
	return validateNonEmptyString("namespaceId", r.NamespaceId)
}

func (r ShardMovementBatchItem) Validate() error {
	return validateNonEmptyString("state", r.State)
}

func (r SchemaUnitRecord) Validate() error {
	if err := validateOptionalNonEmptyString("schemaName", r.SchemaName); err != nil {
		return err
	}
	if err := validateOptionalNonEmptyString("claimedBy", r.ClaimedBy); err != nil {
		return err
	}
	if err := validateOptionalNonEmptyString("claimToken", r.ClaimToken); err != nil {
		return err
	}
	if err := validateOptionalNonEmptyString("lastError", r.LastError); err != nil {
		return err
	}
	if r.Attempts < 0 {
		return fmt.Errorf("attempts must not be negative")
	}
	return nil
}

func validateStringEnum(label, value string, allowed ...string) error {
	for _, candidate := range allowed {
		if value == candidate {
			return nil
		}
	}
	return fmt.Errorf("invalid %s %q", label, value)
}
