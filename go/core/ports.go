package core

import (
	"context"
	"io"
	"time"
)

// Transition is the serializable discriminated-union carrier used by CAS
// methods. Kind selects a backend-validated transition schema; Evidence must be
// privacy-minimized canonical data, never a closure or raw tenant payload.
type Transition struct {
	Kind          string     `json:"kind"`
	ExpectedState string     `json:"expectedState,omitempty"`
	TargetState   string     `json:"targetState,omitempty"`
	Evidence      JSONObject `json:"evidence,omitempty"`
	ActorRef      string     `json:"actorRef,omitempty"`
	Reason        string     `json:"reason,omitempty"`
}

type TenantFilter struct {
	TenantKey         *TenantKey             `json:"tenantKey,omitempty"`
	Isolation         *IsolationMode         `json:"isolation,omitempty"`
	States            []TenantLifecycleState `json:"states,omitempty"`
	NamespaceId       *string                `json:"namespaceId,omitempty"`
	IncludeTombstones bool                   `json:"includeTombstones,omitempty"`
}

type LifecycleOperationFilter struct {
	TenantKey *TenantKey                `json:"tenantKey,omitempty"`
	Kinds     []LifecycleOperationKind  `json:"kinds,omitempty"`
	States    []LifecycleOperationState `json:"states,omitempty"`
}

type ArtifactFilter struct {
	TenantKey  *TenantKey        `json:"tenantKey,omitempty"`
	DatabaseId *DatabaseId       `json:"databaseId,omitempty"`
	Purposes   []ArtifactPurpose `json:"purposes,omitempty"`
	States     []ArtifactState   `json:"states,omitempty"`
}

type DownloadGrantFilter struct {
	TenantKey *TenantKey           `json:"tenantKey,omitempty"`
	ExportId  *ArtifactId          `json:"exportId,omitempty"`
	States    []DownloadGrantState `json:"states,omitempty"`
}

type ErasureFilter struct {
	TenantKey *TenantKey     `json:"tenantKey,omitempty"`
	Scopes    []ErasureScope `json:"scopes,omitempty"`
	States    []ErasureState `json:"states,omitempty"`
}

type LegalHoldFilter struct {
	TenantKey *TenantKey       `json:"tenantKey,omitempty"`
	States    []LegalHoldState `json:"states,omitempty"`
}

type SchemaUnitFilter struct {
	Engine *Engine           `json:"engine,omitempty"`
	Scope  *SchemaUnitScope  `json:"scope,omitempty"`
	States []SchemaUnitState `json:"states,omitempty"`
}

// TenantDirectory is the durable tenant lifecycle/privacy catalog.
type TenantDirectory interface {
	GetTenantByID(ctx context.Context, tenantId TenantId) (*TenantRecord, error)
	GetTenantByKey(ctx context.Context, tenantKey TenantKey) (*TenantRecord, error)
	CreateTenant(ctx context.Context, record TenantRecord, idempotencyKey string) (*TenantRecord, error)
	CompareAndSwapTenant(ctx context.Context, tenantKey TenantKey, expectedRecordVersion int64, transition Transition) (*TenantRecord, error)
	ListTenants(ctx context.Context, filter TenantFilter, pageRequest PageRequest) (*Page[TenantRecord], error)

	CreateLifecycleOperation(ctx context.Context, record LifecycleOperationRecord, idempotencyKey string) (*LifecycleOperationRecord, error)
	GetLifecycleOperation(ctx context.Context, operationId OperationId) (*LifecycleOperationRecord, error)
	CompareAndSwapLifecycleOperation(ctx context.Context, operationId OperationId, expectedRecordVersion int64, transition Transition) (*LifecycleOperationRecord, error)
	ListLifecycleOperations(ctx context.Context, filter LifecycleOperationFilter, pageRequest PageRequest) (*Page[LifecycleOperationRecord], error)

	PutArtifactRecord(ctx context.Context, record ArtifactRecord) (*ArtifactRecord, error)
	GetArtifactRecord(ctx context.Context, artifactId ArtifactId) (*ArtifactRecord, error)
	CompareAndSwapArtifact(ctx context.Context, artifactId ArtifactId, expectedRecordVersion int64, transition Transition) (*ArtifactRecord, error)
	ListArtifacts(ctx context.Context, filter ArtifactFilter, pageRequest PageRequest) (*Page[ArtifactRecord], error)

	CreateDownloadGrant(ctx context.Context, record DownloadGrant, idempotencyKey string) (*DownloadGrant, error)
	GetDownloadGrant(ctx context.Context, grantId GrantId) (*DownloadGrant, error)
	CompareAndSwapDownloadGrant(ctx context.Context, grantId GrantId, expectedRecordVersion int64, transition Transition) (*DownloadGrant, error)
	ListDownloadGrants(ctx context.Context, filter DownloadGrantFilter, pageRequest PageRequest) (*Page[DownloadGrant], error)

	PutErasureRecord(ctx context.Context, record ErasureRecord, idempotencyKey string) (*ErasureRecord, error)
	GetErasureRecord(ctx context.Context, erasureId ErasureId) (*ErasureRecord, error)
	CompareAndSwapErasure(ctx context.Context, erasureId ErasureId, expectedRecordVersion int64, transition Transition) (*ErasureRecord, error)
	ListErasureTombstones(ctx context.Context, filter ErasureFilter, pageRequest PageRequest) (*Page[ErasureRecord], error)

	GetRetentionPolicy(ctx context.Context, retentionClass string) (*RetentionPolicy, error)
	PutRetentionPolicy(ctx context.Context, policy RetentionPolicy) (*RetentionPolicy, error)
	PutLegalHold(ctx context.Context, hold LegalHold) (*LegalHold, error)
	GetLegalHold(ctx context.Context, legalHoldId string) (*LegalHold, error)
	ListLegalHolds(ctx context.Context, filter LegalHoldFilter, pageRequest PageRequest) (*Page[LegalHold], error)
	CompareAndSwapLegalHold(ctx context.Context, legalHoldId string, expectedRecordVersion int64, transition Transition) (*LegalHold, error)

	GetSchemaUnit(ctx context.Context, schemaUnitId SchemaUnitId) (*SchemaUnitRecord, error)
	PutSchemaUnit(ctx context.Context, record SchemaUnitRecord) (*SchemaUnitRecord, error)
	CompareAndSwapSchemaUnit(ctx context.Context, schemaUnitId SchemaUnitId, expectedRecordVersion int64, transition Transition) (*SchemaUnitRecord, error)
	ListSchemaUnits(ctx context.Context, filter SchemaUnitFilter, pageRequest PageRequest) (*Page[SchemaUnitRecord], error)
}

type ShardAssignmentFilter struct {
	NamespaceId *string                `json:"namespaceId,omitempty"`
	States      []ShardAssignmentState `json:"states,omitempty"`
	Owner       *InstanceId            `json:"ownerInstanceId,omitempty"`
}

type PhysicalShardFilter struct {
	NamespaceId *string              `json:"namespaceId,omitempty"`
	States      []PhysicalShardState `json:"states,omitempty"`
}

type PlacementFilter struct {
	OwnerInstanceId *InstanceId      `json:"ownerInstanceId,omitempty"`
	States          []PlacementState `json:"states,omitempty"`
	TenantKey       *TenantKey       `json:"tenantKey,omitempty"`
}

type MovementFilter struct {
	DatabaseId *DatabaseId     `json:"databaseId,omitempty"`
	BatchId    *BatchId        `json:"batchId,omitempty"`
	States     []MovementState `json:"states,omitempty"`
}

type RedistributionPlanFilter struct {
	NamespaceId *string                   `json:"namespaceId,omitempty"`
	States      []RedistributionPlanState `json:"states,omitempty"`
}

type ShardMovementBatchFilter struct {
	PlanId *PlanId                   `json:"planId,omitempty"`
	States []ShardMovementBatchState `json:"states,omitempty"`
}

type MovementCommitRequest struct {
	MovementId                     MovementId     `json:"movementId"`
	ExpectedMovementRecordVersion  int64          `json:"expectedMovementRecordVersion"`
	ExpectedPlacementRecordVersion int64          `json:"expectedPlacementRecordVersion"`
	TargetDataReadiness            DataReadiness  `json:"targetDataReadiness"`
	FinalArtifactId                *ArtifactId    `json:"finalArtifactId,omitempty"`
	FinalManifestSha256            *string        `json:"finalManifestSha256,omitempty"`
	HandoffEvidence                JSONObject     `json:"handoffEvidence,omitempty"`
	WriteFenceId                   *FenceId       `json:"writeFenceId,omitempty"`
	WriteFenceSequence             *int64         `json:"writeFenceSequence,omitempty"`
	SchemaFreezeId                 *FenceId       `json:"schemaFreezeId,omitempty"`
	TargetState                    PlacementState `json:"targetState"`
	ShardBarrierUpdates            JSONObject     `json:"shardBarrierUpdates,omitempty"`
}

type MovementCommitResult struct {
	Movement         MovementRecord  `json:"movement"`
	Placement        PlacementRecord `json:"placement"`
	AlreadyCommitted bool            `json:"alreadyCommitted"`
}

type ShardBatchCommitRequest struct {
	BatchId                      BatchId    `json:"batchId"`
	ExpectedBatchRecordVersion   int64      `json:"expectedBatchRecordVersion"`
	ExpectedAssignmentGeneration int64      `json:"expectedAssignmentGeneration"`
	CompletedItemEvidence        JSONObject `json:"completedItemEvidence,omitempty"`
}

type ShardBatchCommitResult struct {
	Batch            ShardMovementBatch `json:"batch"`
	Assignment       ShardAssignment    `json:"assignment"`
	AlreadyCommitted bool               `json:"alreadyCommitted"`
}

// DirectProvisionedPlacementResult is the atomic target-placement/batch-item
// result used to close redistribution provisioning races.
type DirectProvisionedPlacementResult struct {
	Placement PlacementRecord    `json:"placement"`
	Batch     ShardMovementBatch `json:"batch"`
}

// MovementAbortRequest is the durable no-commit-proof abort/unfreeze contract.
// It is deliberately outside the required OwnershipStore interface so simple
// embedded stores can implement the smaller SPI; the reference local registry
// implements it atomically and movement recovery uses it when available.
type MovementAbortRequest struct {
	MovementId                     MovementId `json:"movementId"`
	ExpectedMovementRecordVersion  int64      `json:"expectedMovementRecordVersion"`
	ExpectedPlacementRecordVersion int64      `json:"expectedPlacementRecordVersion"`
	WriteFenceId                   *FenceId   `json:"writeFenceId,omitempty"`
	SchemaFreezeId                 *FenceId   `json:"schemaFreezeId,omitempty"`
	Reason                         string     `json:"reason,omitempty"`
	Evidence                       JSONObject `json:"evidence,omitempty"`
}

type MovementAbortResult struct {
	Movement       MovementRecord  `json:"movement"`
	Placement      PlacementRecord `json:"placement"`
	AlreadyAborted bool            `json:"alreadyAborted"`
}

// ShardBatchAbortRequest atomically compensates an uncommitted redistribution
// batch. Implementations keep the source assignment authoritative, advance the
// assignment generation to close provisioning races, and quarantine/disable
// direct-provisioned placements still carrying the batch activation barrier.
type ShardBatchAbortRequest struct {
	BatchId                      BatchId    `json:"batchId"`
	ExpectedBatchRecordVersion   int64      `json:"expectedBatchRecordVersion"`
	ExpectedAssignmentGeneration int64      `json:"expectedAssignmentGeneration"`
	Reason                       string     `json:"reason,omitempty"`
	Evidence                     JSONObject `json:"evidence,omitempty"`
}

type ShardBatchAbortResult struct {
	Batch          ShardMovementBatch `json:"batch"`
	Assignment     ShardAssignment    `json:"assignment"`
	AlreadyAborted bool               `json:"alreadyAborted"`
}

// OwnershipStore is the SQLite distribution control-plane CAS store. It is
// logically separate from TenantDirectory even when colocated physically.
type OwnershipStore interface {
	GetPlacementNamespace(ctx context.Context, namespaceId string) (*PlacementNamespace, error)
	CreatePlacementNamespace(ctx context.Context, record PlacementNamespace, idempotencyKey string) (*PlacementNamespace, error)

	GetShardAssignment(ctx context.Context, namespaceId string, shardId uint32) (*ShardAssignment, error)
	InitializeShardAssignment(ctx context.Context, record ShardAssignment, idempotencyKey string) (*ShardAssignment, error)
	CompareAndSwapShardAssignment(ctx context.Context, namespaceId string, shardId uint32, expectedRecordVersion int64, transition Transition) (*ShardAssignment, error)
	ListShardAssignments(ctx context.Context, filter ShardAssignmentFilter, pageRequest PageRequest) (*Page[ShardAssignment], error)

	GetPhysicalShard(ctx context.Context, namespaceId string, physicalShardIndex uint32) (*PhysicalShardRecord, error)
	CreatePhysicalShard(ctx context.Context, record PhysicalShardRecord, idempotencyKey string) (*PhysicalShardRecord, error)
	CompareAndSwapPhysicalShard(ctx context.Context, namespaceId string, physicalShardIndex uint32, expectedRecordVersion int64, transition Transition) (*PhysicalShardRecord, error)
	ListPhysicalShards(ctx context.Context, filter PhysicalShardFilter, pageRequest PageRequest) (*Page[PhysicalShardRecord], error)

	GetPlacement(ctx context.Context, databaseId DatabaseId) (*PlacementRecord, error)
	CreatePlacement(ctx context.Context, record PlacementRecord, idempotencyKey string) (*PlacementRecord, error)
	CompareAndSwapPlacement(ctx context.Context, databaseId DatabaseId, expectedRecordVersion int64, transition Transition) (*PlacementRecord, error)
	ResolvePlacement(ctx context.Context, databaseId DatabaseId) (*PlacementRecord, error)
	ListPlacements(ctx context.Context, filter PlacementFilter, pageRequest PageRequest) (*Page[PlacementRecord], error)

	CreateMovement(ctx context.Context, record MovementRecord, idempotencyKey string) (*MovementRecord, error)
	GetMovement(ctx context.Context, movementId MovementId) (*MovementRecord, error)
	CompareAndSwapMovement(ctx context.Context, movementId MovementId, expectedRecordVersion int64, transition Transition) (*MovementRecord, error)
	ListMovements(ctx context.Context, filter MovementFilter, pageRequest PageRequest) (*Page[MovementRecord], error)

	CreateRedistributionPlan(ctx context.Context, record RedistributionPlan, idempotencyKey string) (*RedistributionPlan, error)
	GetRedistributionPlan(ctx context.Context, planId PlanId) (*RedistributionPlan, error)
	ListRedistributionPlans(ctx context.Context, filter RedistributionPlanFilter, pageRequest PageRequest) (*Page[RedistributionPlan], error)
	CompareAndSwapRedistributionPlan(ctx context.Context, planId PlanId, expectedRecordVersion int64, transition Transition) (*RedistributionPlan, error)
	CreateShardMovementBatch(ctx context.Context, record ShardMovementBatch, idempotencyKey string) (*ShardMovementBatch, error)
	GetShardMovementBatch(ctx context.Context, batchId BatchId) (*ShardMovementBatch, error)
	ListShardMovementBatches(ctx context.Context, filter ShardMovementBatchFilter, pageRequest PageRequest) (*Page[ShardMovementBatch], error)
	CompareAndSwapShardMovementBatch(ctx context.Context, batchId BatchId, expectedRecordVersion int64, transition Transition) (*ShardMovementBatch, error)

	CommitMovement(ctx context.Context, commitRequest MovementCommitRequest) (*MovementCommitResult, error)
	AbortMovement(ctx context.Context, abortRequest MovementAbortRequest) (*MovementAbortResult, error)
	CommitShardBatch(ctx context.Context, batchCommitRequest ShardBatchCommitRequest) (*ShardBatchCommitResult, error)
	AbortShardBatch(ctx context.Context, batchAbortRequest ShardBatchAbortRequest) (*ShardBatchAbortResult, error)
	CreateDirectProvisionedPlacement(ctx context.Context, record PlacementRecord, idempotencyKey string) (*DirectProvisionedPlacementResult, error)
}

type InstanceFilter struct {
	States          []InstanceState `json:"states,omitempty"`
	StorageAffinity *string         `json:"storageAffinity,omitempty"`
}

type AttestationKind string

const (
	AttestationOperatorApproved        AttestationKind = "operator-approved"
	AttestationOrchestratorDeleted     AttestationKind = "orchestrator-deleted"
	AttestationStorageDetached         AttestationKind = "storage-detached"
	AttestationInstanceTerminated      AttestationKind = "instance-terminated"
	AttestationHeartbeatTimeoutSuspect AttestationKind = "heartbeat-timeout-suspect"
)

func (v AttestationKind) Validate() error {
	return validateStringEnum("attestation kind", string(v), string(AttestationOperatorApproved), string(AttestationOrchestratorDeleted), string(AttestationStorageDetached), string(AttestationInstanceTerminated), string(AttestationHeartbeatTimeoutSuspect))
}

type AttestationEvidence struct {
	Kind         AttestationKind `json:"kind"`
	AuthorityRef string          `json:"authorityRef"`
	ProofRef     *string         `json:"proofRef,omitempty"`
	CreatedAt    time.Time       `json:"createdAt"`
	ExpiresAt    *time.Time      `json:"expiresAt,omitempty"`
	Reversible   bool            `json:"reversible"`
}

func (r AttestationEvidence) Validate() error {
	if err := validateNonEmptyString("authorityRef", r.AuthorityRef); err != nil {
		return err
	}
	return validateOptionalNonEmptyString("proofRef", r.ProofRef)
}

// InstanceDirectory tracks logical instances. Heartbeats are liveness hints only.
type InstanceDirectory interface {
	RegisterInstance(ctx context.Context, record InstanceRecord) (*InstanceRecord, error)
	Heartbeat(ctx context.Context, instanceId InstanceId, incarnationId IncarnationId, expectedRecordVersion int64) (*InstanceRecord, error)
	GetInstance(ctx context.Context, instanceId InstanceId) (*InstanceRecord, error)
	Self(ctx context.Context) (*InstanceRecord, error)
	ListEligible(ctx context.Context, filter InstanceFilter, pageRequest PageRequest) (*Page[InstanceRecord], error)
	MarkDraining(ctx context.Context, instanceId InstanceId, expectedRecordVersion int64) (*InstanceRecord, error)
	IsStorageCompatible(ctx context.Context, sourceInstanceId, targetInstanceId InstanceId) (bool, error)
	AttestDecommissioned(ctx context.Context, instanceId InstanceId, evidence AttestationEvidence) (*InstanceRecord, error)
}

type OwnerDecision string

const (
	OwnerDecisionLocalOwner       OwnerDecision = "local-owner"
	OwnerDecisionForwardOnce      OwnerDecision = "forward-once"
	OwnerDecisionControlPlaneOnly OwnerDecision = "control-plane-only"
	OwnerDecisionError            OwnerDecision = "error"
)

type InvalidationKind string

const (
	InvalidationMinimumRecordVersion InvalidationKind = "minimum-record-version"
	InvalidationMinimumOwnerEpoch    InvalidationKind = "minimum-owner-epoch"
	InvalidationTerminalState        InvalidationKind = "terminal-state"
)

type PlacementInvalidation struct {
	Kind                 InvalidationKind `json:"kind"`
	MinimumRecordVersion *int64           `json:"minimumRecordVersion,omitempty"`
	MinimumOwnerEpoch    *int64           `json:"minimumOwnerEpoch,omitempty"`
	TerminalState        *PlacementState  `json:"terminalState,omitempty"`
}

type ResolvedTenant struct {
	Tenant     TenantRecord `json:"tenant"`
	ShardId    *uint32      `json:"shardId,omitempty"`
	DatabaseId *DatabaseId  `json:"databaseId,omitempty"`
	SchemaName *string      `json:"schemaName,omitempty"`
}

type ResolvedPlacement struct {
	Placement     PlacementRecord `json:"placement"`
	Owner         *InstanceRecord `json:"owner,omitempty"`
	Decision      OwnerDecision   `json:"decision"`
	RecordVersion int64           `json:"recordVersion"`
	OwnerEpoch    int64           `json:"ownerEpoch"`
}

// PlacementResolver resolves routing metadata without mutating placement state.
type PlacementResolver interface {
	ResolveTenant(ctx context.Context, tenantId TenantId) (*ResolvedTenant, error)
	ResolvePlacement(ctx context.Context, databaseId DatabaseId) (*ResolvedPlacement, error)
	Invalidate(ctx context.Context, databaseId DatabaseId, invalidation PlacementInvalidation) error
}

type TenantContext struct {
	TenantId  TenantId  `json:"tenantId"`
	TenantKey TenantKey `json:"tenantKey"`
}

type RequestMeta struct {
	RequestId       string     `json:"requestId,omitempty"`
	Method          string     `json:"method,omitempty"`
	Channel         string     `json:"channel,omitempty"`
	Forwarded       bool       `json:"forwarded"`
	ForwardingProof string     `json:"forwardingProof,omitempty"`
	Metadata        JSONObject `json:"metadata,omitempty"`
}

type RoutingDecision struct {
	Decision       OwnerDecision      `json:"decision"`
	TargetEndpoint string             `json:"targetEndpoint,omitempty"`
	Placement      *ResolvedPlacement `json:"placement,omitempty"`
	Error          *Error             `json:"error,omitempty"`
}

// ForwardingRequest is channel-neutral and stream-oriented. Implementations
// must propagate cancellation, preserve at-most-once markers, and avoid retries.
type ForwardingRequest struct {
	TargetEndpoint  string        `json:"targetEndpoint"`
	TenantContext   TenantContext `json:"tenantContext"`
	Metadata        RequestMeta   `json:"metadata"`
	Deadline        time.Duration `json:"-"`
	Body            io.Reader     `json:"-"`
	MarkedForwarded bool          `json:"markedForwarded"`
}

type ForwardingResponse struct {
	StatusCode int           `json:"statusCode,omitempty"`
	Metadata   JSONObject    `json:"metadata,omitempty"`
	Body       io.ReadCloser `json:"-"`
}

// Router exposes the library routing primitives of SPEC.md §8.5. It is not an
// ingress product: implementations resolve complete units of work, enforce the
// current owner, and preserve the explicit at-most-once forwarding marker.
type Router interface {
	RouteRequest(ctx context.Context, tenantContext TenantContext, requestMeta RequestMeta) (*RoutingDecision, error)
	ValidateOwner(ctx context.Context, tenantContext TenantContext, presentedOwnerEpoch int64) error
	MarkForwarded(requestMeta RequestMeta) RequestMeta
}

type ForwardingAdapter interface {
	ForwardOnce(ctx context.Context, request ForwardingRequest) (*ForwardingResponse, error)
}

// TransferTransport is the immutable artifact transport boundary.
type TransferTransport interface {
	PutArtifact(ctx context.Context, manifest TenantArtifactManifest, stream io.Reader) (ArtifactLocator, error)
	GetArtifact(ctx context.Context, locator ArtifactLocator) (*TenantArtifactManifest, io.ReadCloser, error)
	VerifyArtifact(ctx context.Context, locator ArtifactLocator, expectedManifest TenantArtifactManifest) (*ArtifactVerificationResult, error)
	DeleteArtifact(ctx context.Context, locator ArtifactLocator, deletionRequest ArtifactDeletionRequest) (*ArtifactDeletionReceipt, error)
}

type ArtifactVerificationResult struct {
	Verified             bool       `json:"verified"`
	StoredByteLength     int64      `json:"storedByteLength"`
	StoredSha256         string     `json:"storedSha256"`
	PayloadByteLength    *int64     `json:"payloadByteLength,omitempty"`
	PayloadSha256        *string    `json:"payloadSha256,omitempty"`
	ManifestSha256       string     `json:"manifestSha256"`
	VerificationEvidence JSONObject `json:"verificationEvidence,omitempty"`
}

type ArtifactDeletionRequest struct {
	Reason          string     `json:"reason"`
	RetentionClass  string     `json:"retentionClass,omitempty"`
	LegalHoldId     *string    `json:"legalHoldId,omitempty"`
	IncludeVersions bool       `json:"includeVersions"`
	Evidence        JSONObject `json:"evidence,omitempty"`
}

type ArtifactDeletionReceipt struct {
	Deleted      bool       `json:"deleted"`
	Blocked      bool       `json:"blocked"`
	BlockReason  string     `json:"blockReason,omitempty"`
	DeletedBytes int64      `json:"deletedBytes"`
	Evidence     JSONObject `json:"evidence,omitempty"`
}

type SafePath struct {
	RootedPath string `json:"rootedPath"`
}

type FileSetPurpose string

const (
	FileSetPurposeTenantPrimary FileSetPurpose = "tenant-primary"
	FileSetPurposeStaging       FileSetPurpose = "staging"
	FileSetPurposeQuarantine    FileSetPurpose = "quarantine"
	FileSetPurposeRestore       FileSetPurpose = "restore"
)

type FileSet struct {
	DatabaseId DatabaseId `json:"databaseId"`
	Paths      []string   `json:"paths"`
	Purpose    string     `json:"purpose"`
}

type QuarantineRecord struct {
	QuarantineId string       `json:"quarantineId"`
	OriginalPath string       `json:"originalPath"`
	CurrentPath  string       `json:"currentPath"`
	Reason       string       `json:"reason"`
	OperationId  *OperationId `json:"operationId,omitempty"`
	State        string       `json:"state"`
	CreatedAt    time.Time    `json:"createdAt"`
	ExpiresAt    time.Time    `json:"expiresAt"`
	Disposition  string       `json:"disposition,omitempty"`
}

type PublishMode string

const (
	PublishModeAtomicRename      PublishMode = "atomic-rename"
	PublishModeConditionalCreate PublishMode = "conditional-create"
)

type PublishReceipt struct {
	PublishedPath  string `json:"publishedPath"`
	Bytes          int64  `json:"bytes"`
	Sha256         string `json:"sha256"`
	AlreadyExisted bool   `json:"alreadyExisted"`
}

type StorageReport struct {
	Ok       bool       `json:"ok"`
	Findings JSONObject `json:"findings,omitempty"`
}

type FileSetInventory struct {
	DatabaseId DatabaseId `json:"databaseId"`
	Paths      []string   `json:"paths"`
	Bytes      int64      `json:"bytes"`
	State      string     `json:"state"`
}

type FileSetFilter struct {
	DatabaseId *DatabaseId `json:"databaseId,omitempty"`
	State      *string     `json:"state,omitempty"`
}

// StorageAdapter owns safe local file-set operations. Paths remain under the
// configured root; symlink traversal and cross-filesystem rename are forbidden.
type StorageAdapter interface {
	ResolveDatabasePath(ctx context.Context, databaseId DatabaseId, shardId uint32) (*SafePath, error)
	CreateTenantFileSet(ctx context.Context, databaseId DatabaseId, purpose FileSetPurpose) (*FileSet, error)
	QuarantineFileSet(ctx context.Context, databaseId DatabaseId, reason string) (*QuarantineRecord, error)
	PublishStagedFile(ctx context.Context, stagedPath, finalPath SafePath, publishMode PublishMode) (*PublishReceipt, error)
	FsyncDatabaseAndDirectory(ctx context.Context, path SafePath) error
	VerifyLocalLayout(ctx context.Context) (*StorageReport, error)
	ScanFileSets(ctx context.Context, filter FileSetFilter, pageRequest PageRequest) (*Page[FileSetInventory], error)
}

type StorageFenceScope struct {
	DatabaseId DatabaseId `json:"databaseId"`
	OwnerEpoch int64      `json:"ownerEpoch"`
	StorageUri string     `json:"storageUri,omitempty"`
}

type StorageFenceLease struct {
	FenceId   FenceId           `json:"fenceId"`
	Scope     StorageFenceScope `json:"scope"`
	ExpiresAt *time.Time        `json:"expiresAt,omitempty"`
	Evidence  JSONObject        `json:"evidence,omitempty"`
}

type FenceValidation struct {
	Valid    bool       `json:"valid"`
	Reason   string     `json:"reason,omitempty"`
	Evidence JSONObject `json:"evidence,omitempty"`
}

type StorageFence interface {
	AcquireFence(ctx context.Context, scope StorageFenceScope) (*StorageFenceLease, error)
	ValidateFence(ctx context.Context, lease StorageFenceLease) (*FenceValidation, error)
	ReleaseFence(ctx context.Context, lease StorageFenceLease) error
}

type ReplicaEnrollment struct {
	DatabaseId DatabaseId `json:"databaseId"`
	Locator    string     `json:"locator"`
	Evidence   JSONObject `json:"evidence,omitempty"`
}

type ReplicaPosition struct {
	DatabaseId DatabaseId `json:"databaseId"`
	Position   string     `json:"position"`
	Evidence   JSONObject `json:"evidence,omitempty"`
}

type ReplicaBarrierReport struct {
	DatabaseId DatabaseId `json:"databaseId"`
	WriteFence WriteFence `json:"writeFence"`
	Reached    bool       `json:"reached"`
	Evidence   JSONObject `json:"evidence,omitempty"`
}

type ReplicaPauseReport struct {
	DatabaseId DatabaseId `json:"databaseId"`
	Paused     bool       `json:"paused"`
	Evidence   JSONObject `json:"evidence,omitempty"`
}

type ReplicaDetachReport struct {
	DatabaseId DatabaseId `json:"databaseId"`
	Detached   bool       `json:"detached"`
	Evidence   JSONObject `json:"evidence,omitempty"`
}

type ReplicaPurgeReceipt struct {
	Locator  string     `json:"locator"`
	Purged   bool       `json:"purged"`
	Blocked  bool       `json:"blocked"`
	Evidence JSONObject `json:"evidence,omitempty"`
}

type OwnedObjectInventory struct {
	Objects []JSONObject `json:"objects"`
}

type CheckpointMode string

const (
	CheckpointModePassive  CheckpointMode = "passive"
	CheckpointModeFull     CheckpointMode = "full"
	CheckpointModeRestart  CheckpointMode = "restart"
	CheckpointModeTruncate CheckpointMode = "truncate"
)

func (v CheckpointMode) Validate() error {
	return validateStringEnum("checkpoint mode", string(v), string(CheckpointModePassive), string(CheckpointModeFull), string(CheckpointModeRestart), string(CheckpointModeTruncate))
}

type CheckpointReport struct {
	DatabaseId DatabaseId     `json:"databaseId"`
	Mode       CheckpointMode `json:"mode"`
	Success    bool           `json:"success"`
	Evidence   JSONObject     `json:"evidence,omitempty"`
}

type ReplicaConfig JSONObject
type PurgeScope JSONObject

// ReplicationAdapter is the engine-neutral replication boundary. Until an
// implementation passes this contract, replication is out-of-band DR only.
type ReplicationAdapter interface {
	EnrollReplica(ctx context.Context, databaseId DatabaseId, localPath SafePath, replicaConfig ReplicaConfig) (*ReplicaEnrollment, error)
	GetReplicaPosition(ctx context.Context, databaseId DatabaseId) (*ReplicaPosition, error)
	WaitForReplicaBarrier(ctx context.Context, databaseId DatabaseId, writeFence WriteFence) (*ReplicaBarrierReport, error)
	PauseReplica(ctx context.Context, databaseId DatabaseId, reason string) (*ReplicaPauseReport, error)
	ResumeReplica(ctx context.Context, databaseId DatabaseId) error
	DetachReplica(ctx context.Context, databaseId DatabaseId, finalBarrier *WriteFence) (*ReplicaDetachReport, error)
	PurgeReplica(ctx context.Context, replicaLocator string, purgeScope PurgeScope) (*ReplicaPurgeReceipt, error)
	OwnedObjects(ctx context.Context, replicaTechnologyVersion string) (*OwnedObjectInventory, error)
	CheckpointReplicaAware(ctx context.Context, databaseId DatabaseId, mode CheckpointMode) (*CheckpointReport, error)
}

type KeyState string

const (
	KeyStateActive    KeyState = "active"
	KeyStateRotating  KeyState = "rotating"
	KeyStateRetired   KeyState = "retired"
	KeyStateDestroyed KeyState = "destroyed"
)

func (v KeyState) Validate() error {
	return validateStringEnum("key state", string(v), string(KeyStateActive), string(KeyStateRotating), string(KeyStateRetired), string(KeyStateDestroyed))
}

type KeyDestructionReceipt struct {
	KeyId     string     `json:"keyId"`
	Destroyed bool       `json:"destroyed"`
	Evidence  JSONObject `json:"evidence,omitempty"`
}

// KeyProvider is the key-custody boundary. Plaintext key material must never
// enter logs, audit, metrics, traces, or error details.
type KeyProvider interface {
	WrapDataKey(ctx context.Context, keyId string, plaintextDataKey []byte) ([]byte, error)
	UnwrapDataKey(ctx context.Context, keyId string, wrappedDataKey []byte) ([]byte, error)
	GetKeyState(ctx context.Context, keyId string) (KeyState, error)
	DestroyKey(ctx context.Context, keyId string, evidence JSONObject) (*KeyDestructionReceipt, error)
}

type AuditOutcome string

const (
	AuditOutcomeSuccess AuditOutcome = "success"
	AuditOutcomeFailure AuditOutcome = "failure"
	AuditOutcomeDenied  AuditOutcome = "denied"
)

func (v AuditOutcome) Validate() error {
	return validateStringEnum("audit outcome", string(v), string(AuditOutcomeSuccess), string(AuditOutcomeFailure), string(AuditOutcomeDenied))
}

type AuditPrivacyClass string

const (
	AuditPrivacyPublicOperational        AuditPrivacyClass = "public-operational"
	AuditPrivacyControlPlaneConfidential AuditPrivacyClass = "control-plane-confidential"
	AuditPrivacyPrivileged               AuditPrivacyClass = "privileged"
)

func (v AuditPrivacyClass) Validate() error {
	return validateStringEnum("audit privacy class", string(v), string(AuditPrivacyPublicOperational), string(AuditPrivacyControlPlaneConfidential), string(AuditPrivacyPrivileged))
}

type AuditEvent struct {
	EventId      string            `json:"eventId"`
	EventType    string            `json:"eventType"`
	ActorRef     string            `json:"actorRef"`
	TenantKey    *TenantKey        `json:"tenantKey,omitempty"`
	OperationId  *OperationId      `json:"operationId,omitempty"`
	ArtifactId   *ArtifactId       `json:"artifactId,omitempty"`
	Outcome      AuditOutcome      `json:"outcome"`
	Reason       *string           `json:"reason,omitempty"`
	EvidenceHash *string           `json:"evidenceHash,omitempty"`
	CreatedAt    time.Time         `json:"createdAt"`
	PrivacyClass AuditPrivacyClass `json:"privacyClass"`
}

func (r AuditEvent) Validate() error {
	if err := validateNonEmptyString("eventId", r.EventId); err != nil {
		return err
	}
	if err := validateNonEmptyString("eventType", r.EventType); err != nil {
		return err
	}
	if err := validateNonEmptyString("actorRef", r.ActorRef); err != nil {
		return err
	}
	return validateOptionalNonEmptyString("evidenceHash", r.EvidenceHash)
}

// AuditSink is append-oriented. Implementations must reject or redact raw
// tenant IDs, row payloads, SQL/bind values, export contents, and secrets.
type AuditSink interface {
	AppendAuditEvent(ctx context.Context, event AuditEvent) error
	Flush(ctx context.Context) error
	Close(ctx context.Context) error
}

// MetricsHook and LogHook are intentionally small implementation-injected
// observability ports. Name/label keys are allow-listed by implementations;
// raw TenantId is forbidden as a label/value by default.
type MetricsHook interface {
	Observe(ctx context.Context, name string, value float64, labels map[string]string)
	Increment(ctx context.Context, name string, labels map[string]string)
}

type LogHook interface {
	Log(ctx context.Context, level string, message string, fields map[string]string)
}

type DesiredSchemaRef struct {
	Ref      string     `json:"ref"`
	Format   string     `json:"format,omitempty"`
	Metadata JSONObject `json:"metadata,omitempty"`
}

type ScratchTargetRef struct {
	Ref      string     `json:"ref"`
	Engine   Engine     `json:"engine"`
	Metadata JSONObject `json:"metadata,omitempty"`
}

type TargetRef struct {
	Ref        string      `json:"ref"`
	Engine     Engine      `json:"engine"`
	DatabaseId *DatabaseId `json:"databaseId,omitempty"`
	SchemaName *string     `json:"schemaName,omitempty"`
	Metadata   JSONObject  `json:"metadata,omitempty"`
}

type ReconcileOptions struct {
	OwnerEpoch               *int64     `json:"ownerEpoch,omitempty"`
	LifecycleValidationToken string     `json:"lifecycleValidationToken,omitempty"`
	SingleConnectionRequired bool       `json:"singleConnectionRequired"`
	IgnoredObjects           []string   `json:"ignoredObjects,omitempty"`
	LockTimeoutMillis        *int64     `json:"lockTimeoutMillis,omitempty"`
	Evidence                 JSONObject `json:"evidence,omitempty"`
}

type SchemaVerificationReport struct {
	Verified          bool               `json:"verified"`
	SchemaFingerprint *SchemaFingerprint `json:"schemaFingerprint,omitempty"`
	Findings          JSONObject         `json:"findings,omitempty"`
}

type EngineSchemaState struct {
	AppliedSchemaVersion *int64             `json:"appliedSchemaVersion,omitempty"`
	SchemaFingerprint    *SchemaFingerprint `json:"schemaFingerprint,omitempty"`
	Objects              JSONObject         `json:"objects,omitempty"`
}

type ReconcileReport struct {
	SchemaUnitId           SchemaUnitId              `json:"schemaUnitId"`
	TargetSchemaVersion    int64                     `json:"targetSchemaVersion"`
	AppliedSchemaVersion   *int64                    `json:"appliedSchemaVersion,omitempty"`
	SchemaFingerprint      *SchemaFingerprint        `json:"schemaFingerprint,omitempty"`
	AppliedObjectSummary   JSONObject                `json:"appliedObjectSummary,omitempty"`
	Verification           *SchemaVerificationReport `json:"verification,omitempty"`
	ScratchCleanupEvidence JSONObject                `json:"scratchCleanupEvidence,omitempty"`
	Duration               time.Duration             `json:"duration"`
	Attempts               int                       `json:"attempts"`
	Error                  *Error                    `json:"error,omitempty"`
}

// ReconcilerAdapter is the backend-neutral schema-reconciler SPI. Concrete
// integration is wired in the reconciler module and never in engine packages.
type ReconcilerAdapter interface {
	FingerprintDesiredSchema(ctx context.Context, desiredSchemaRef DesiredSchemaRef, scratchTargetRef ScratchTargetRef, options ReconcileOptions) (SchemaFingerprint, error)
	ReconcileTarget(ctx context.Context, targetRef TargetRef, desiredSchemaRef DesiredSchemaRef, options ReconcileOptions) (*ReconcileReport, error)
	VerifyTarget(ctx context.Context, targetRef TargetRef, desiredSchemaRef DesiredSchemaRef) (*SchemaVerificationReport, error)
	ReadSchemaState(ctx context.Context, targetRef TargetRef) (*EngineSchemaState, error)
}

// ReconciliationExecutor is the narrow backend port implemented by sqlite or
// postgres and injected into reconciler scheduling. Implementations guarantee
// connection affinity, transaction boundaries, scratch lifetime, rollback on
// close, and typed error mapping.
type ReconciliationExecutor interface {
	ExecuteReconciliation(ctx context.Context, targetRef TargetRef, desiredSchemaRef DesiredSchemaRef, options ReconcileOptions) (*ReconcileReport, error)
}

type DrainReason string

type DrainToken struct {
	DatabaseId    DatabaseId `json:"databaseId"`
	Generation    int64      `json:"generation"`
	Deadline      time.Time  `json:"deadline"`
	Reason        string     `json:"reason"`
	InitialLeases JSONObject `json:"initialLeases,omitempty"`
}

type DrainReport struct {
	DatabaseId          DatabaseId    `json:"databaseId"`
	InitialLeaseCount   int           `json:"initialLeaseCount"`
	RemainingLeaseCount int           `json:"remainingLeaseCount"`
	CancelledLeaseCount int           `json:"cancelledLeaseCount"`
	LeakedWorkRefs      []string      `json:"leakedWorkRefs,omitempty"`
	Duration            time.Duration `json:"duration"`
	CancellationOutcome string        `json:"cancellationOutcome,omitempty"`
	ZeroLeasesReached   bool          `json:"zeroLeasesReached"`
}

type CloseReport struct {
	DatabaseId              DatabaseId `json:"databaseId"`
	FinalizedObjectCount    int        `json:"finalizedObjectCount"`
	ClosedObjectCount       int        `json:"closedObjectCount"`
	CloseOutcome            string     `json:"closeOutcome"`
	DriverErrorClass        string     `json:"driverErrorClass,omitempty"`
	SidecarState            string     `json:"sidecarState,omitempty"`
	VerificationStatus      string     `json:"verificationStatus"`
	ResourceReleaseVerified bool       `json:"resourceReleaseVerified"`
}

// DatabaseLifecyclePort is implemented by engine packages and injected into
// ownership/controlplane composition; ownership never imports sqlite.
// OnlineBackupRequest is the portable owner-scoped SQLite backup request.
// Paths are operation-controlled staging/serving locations supplied by the
// composition root; portable callers never import a database driver.
type OnlineBackupRequest struct {
	DatabaseId       DatabaseId  `json:"databaseId"`
	ShardId          uint32      `json:"shardId"`
	SourcePath       string      `json:"sourcePath"`
	StagingPath      string      `json:"stagingPath"`
	MovementId       *MovementId `json:"movementId,omitempty"`
	WriteFenceId     *FenceId    `json:"writeFenceId,omitempty"`
	PostFreeze       bool        `json:"postFreeze"`
	IntegrityLevel   string      `json:"integrityLevel,omitempty"`
	ExpectedIdentity JSONObject  `json:"expectedIdentity,omitempty"`
}

// OnlineBackupReport is privacy-minimized backup/schema evidence for artifact
// production. Method identifies the consistency mechanism but never makes the
// artifact authoritative by itself.
type OnlineBackupReport struct {
	OutputPath              string             `json:"outputPath"`
	Method                  string             `json:"method"`
	ByteLength              int64              `json:"byteLength"`
	Sha256                  string             `json:"sha256"`
	SchemaUnitId            SchemaUnitId       `json:"schemaUnitId,omitempty"`
	TargetSchemaVersion     *int64             `json:"targetSchemaVersion,omitempty"`
	AppliedSchemaVersion    *int64             `json:"appliedSchemaVersion,omitempty"`
	SchemaFingerprint       *SchemaFingerprint `json:"schemaFingerprint,omitempty"`
	SQLiteApplicationId     *int32             `json:"sqliteApplicationId,omitempty"`
	TenantDbMetadataVersion *int64             `json:"tenantDbMetadataVersion,omitempty"`
	Validation              JSONObject         `json:"validation,omitempty"`
}

// OnlineBackupPort is the driver-backed SQLite consistency boundary. Engine
// packages implement it; controlplane/transfer depend only on this port.
type OnlineBackupPort interface {
	BackupToStaging(ctx context.Context, request OnlineBackupRequest) (*OnlineBackupReport, error)
}

type DatabaseLifecyclePort interface {
	BeginDrain(ctx context.Context, databaseId DatabaseId, reason string, deadline time.Time) (*DrainToken, error)
	FreezeWrites(ctx context.Context, databaseId DatabaseId, movementId *MovementId) (*WriteFence, error)
	ReleaseWriteFence(ctx context.Context, writeFenceId FenceId, reason string) (*WriteFence, error)
	AwaitDrain(ctx context.Context, drainToken DrainToken) (*DrainReport, error)
	CancelExpiredLeases(ctx context.Context, drainToken DrainToken) (*DrainReport, error)
	CheckpointAfterDrain(ctx context.Context, databaseId DatabaseId, mode CheckpointMode) (*CheckpointReport, error)
	CloseAndVerify(ctx context.Context, databaseId DatabaseId) (*CloseReport, error)
}
