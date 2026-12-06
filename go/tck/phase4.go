package tck

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/controlplane"
	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/ownership"
	"github.com/EpicQuest-Studios/tenant-db/go/placement"
	"github.com/EpicQuest-Studios/tenant-db/go/routing"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
	"github.com/EpicQuest-Studios/tenant-db/go/transfer"
)

const (
	phase4Namespace      = "default"
	phase4ShardID        = uint32(0)
	phase4SourceInstance = core.InstanceId("instance-a")
	phase4TargetInstance = core.InstanceId("instance-b")
	phase4TenantID       = core.TenantId("tenant-phase4")
	phase4DirectTenantID = core.TenantId("tenant-phase4-new")
	phase4BatchID        = core.BatchId("018cc251-f400-7000-8000-000000000101")
	phase4PlanID         = core.PlanId("018cc251-f400-7000-8000-000000000102")
)

var phase4Now = time.UnixMilli(1_700_000_000_000).UTC()

type trackingLifecycle struct {
	inner         *sqlite.ManagerLifecyclePort
	fenceReleased bool
	closeVerified bool
}

func (l *trackingLifecycle) BeginDrain(ctx context.Context, id core.DatabaseId, reason string, deadline time.Time) (*core.DrainToken, error) {
	return l.inner.BeginDrain(ctx, id, reason, deadline)
}
func (l *trackingLifecycle) FreezeWrites(ctx context.Context, id core.DatabaseId, movementID *core.MovementId) (*core.WriteFence, error) {
	return l.inner.FreezeWrites(ctx, id, movementID)
}
func (l *trackingLifecycle) ReleaseWriteFence(ctx context.Context, id core.FenceId, reason string) (*core.WriteFence, error) {
	fence, err := l.inner.ReleaseWriteFence(ctx, id, reason)
	if err == nil {
		l.fenceReleased = true
	}
	return fence, err
}
func (l *trackingLifecycle) AwaitDrain(ctx context.Context, token core.DrainToken) (*core.DrainReport, error) {
	return l.inner.AwaitDrain(ctx, token)
}
func (l *trackingLifecycle) CancelExpiredLeases(ctx context.Context, token core.DrainToken) (*core.DrainReport, error) {
	return l.inner.CancelExpiredLeases(ctx, token)
}
func (l *trackingLifecycle) CheckpointAfterDrain(ctx context.Context, id core.DatabaseId, mode core.CheckpointMode) (*core.CheckpointReport, error) {
	return l.inner.CheckpointAfterDrain(ctx, id, mode)
}
func (l *trackingLifecycle) CloseAndVerify(ctx context.Context, id core.DatabaseId) (*core.CloseReport, error) {
	report, err := l.inner.CloseAndVerify(ctx, id)
	if report != nil && report.ResourceReleaseVerified && report.CloseOutcome == "verified-closed" {
		l.closeVerified = true
	}
	return report, err
}
func (l *trackingLifecycle) UnmarkFenced(id core.DatabaseId) {
	l.fenceReleased = true
	l.inner.UnmarkFenced(id)
}

type phase4Context struct {
	sourceRoot       string
	targetRoot       string
	store            *sqlite.EmbeddedStore
	manager          *sqlite.Manager
	lifecycle        *trackingLifecycle
	sourceRouter     *routing.Router
	targetRouter     *routing.Router
	databaseID       core.DatabaseId
	directDatabaseID core.DatabaseId
	tenantKey        core.TenantKey
	directTenantKey  core.TenantKey
	identity         sqlite.IdentityMetadata
}

func newPhase4Context(ctx context.Context, root string) (c *phase4Context, err error) {
	c = &phase4Context{
		sourceRoot:      filepath.Join(root, "source"),
		targetRoot:      filepath.Join(root, "target"),
		tenantKey:       core.TenantKey("018cc251-f400-7000-8000-000000000001"),
		directTenantKey: core.TenantKey("018cc251-f400-7000-8000-000000000002"),
	}
	defer func() {
		if err != nil {
			_ = c.close(context.Background())
		}
	}()
	for _, dir := range []string{c.sourceRoot, c.targetRoot} {
		if err = os.MkdirAll(dir, 0o700); err != nil {
			return nil, err
		}
	}
	c.store, err = sqlite.OpenLocalRegistry(ctx, sqlite.LocalRegistryConfig{Path: filepath.Join(root, "registry.sqlite"), SelfInstanceID: phase4SourceInstance, SelfIncarnation: "inc-a"})
	if err != nil {
		return nil, err
	}
	for _, instanceID := range []core.InstanceId{phase4SourceInstance, phase4TargetInstance} {
		if _, err = c.store.RegisterInstance(ctx, core.InstanceRecord{InstanceId: instanceID, IncarnationId: "inc-1", State: core.InstanceActive, StorageAffinity: "file:///same", StartedAt: phase4Now, RecordVersion: 1}); err != nil {
			return nil, err
		}
	}
	if _, err = c.store.CreatePlacementNamespace(ctx, core.PlacementNamespace{NamespaceId: phase4Namespace, VirtualShardCount: 256, QueryPhysicalShardGroupSize: 4, HashAlgorithm: core.PlacementHashSHA256First8BEModV, HashVersion: 1, State: core.PlacementNamespaceActive, CreatedAt: phase4Now, RecordVersion: 1}, "ns"); err != nil {
		return nil, err
	}
	if c.databaseID, err = core.NewSQLiteDatabaseId(); err != nil {
		return nil, err
	}
	if c.directDatabaseID, err = core.NewSQLiteDatabaseId(); err != nil {
		return nil, err
	}
	if err = c.createTenant(ctx, phase4TenantID, c.tenantKey, c.databaseID); err != nil {
		return nil, err
	}
	if err = c.createTenant(ctx, phase4DirectTenantID, c.directTenantKey, c.directDatabaseID); err != nil {
		return nil, err
	}
	operationID, err := core.NewOperationId()
	if err != nil {
		return nil, err
	}
	c.identity = sqlite.IdentityMetadata{NamespaceID: phase4Namespace, ShardID: phase4ShardID, DatabaseID: c.databaseID, TenantKey: &c.tenantKey, Isolation: core.IsolationSQLiteDatabase, LifecycleGeneration: 1, MetadataVersion: sqlite.TenantDBMetadataVersion, CreatedAtUnixMillis: phase4Now.UnixMilli()}
	schema := sqlite.SchemaStateMetadata{SchemaUnitID: core.SchemaUnitId("sqlite-db/" + string(c.databaseID)), TargetSchemaVersion: 1, MinimumToleratedSchemaVersion: 0, State: "pending", UpdatedAtUnixMillis: phase4Now.UnixMilli()}
	if _, err = sqlite.StageInitializePublishDatabase(ctx, sqlite.DefaultConfig(c.sourceRoot), phase4ShardID, c.identity, schema, sqlite.StagingPurposeProvision, operationID); err != nil {
		return nil, err
	}
	sourceDatabasePath, err := sqlite.CanonicalDatabasePath(c.sourceRoot, phase4ShardID, c.databaseID)
	if err != nil {
		return nil, err
	}
	if _, err = c.store.CreatePlacement(ctx, core.PlacementRecord{DatabaseId: c.databaseID, TenantKey: &c.tenantKey, ShardId: int(phase4ShardID), OwnerInstanceId: phase4SourceInstance, OwnerEpoch: 1, State: core.PlacementActive, DataReadiness: core.DataReadinessLocalReady, StorageUri: (&url.URL{Scheme: "file", Path: sourceDatabasePath}).String(), RecordVersion: 1, UpdatedAt: phase4Now}, "placement"); err != nil {
		return nil, err
	}
	accessValidator := ownership.StaticAccessValidator{Directory: c.store, Ownership: c.store, InstanceID: phase4SourceInstance}
	c.manager = sqlite.NewManager(sqlite.DefaultConfig(c.sourceRoot))
	lease, acquireErr := c.manager.Acquire(ctx, sqlite.AcquireRequest{DatabaseID: c.databaseID, ShardID: phase4ShardID, Type: sqlite.LeaseOperation, ExpectedIdentity: &c.identity, OwnerEpoch: 1, Validator: sqlite.AccessValidatorFunc(func(ctx context.Context, databaseID core.DatabaseId, ownerEpoch int64) error {
		return accessValidator.ValidateDatabaseAccess(ctx, c.tenantKey, databaseID, ownerEpoch)
	})})
	if acquireErr != nil {
		return nil, acquireErr
	}
	if err = lease.Release(); err != nil {
		return nil, err
	}
	c.lifecycle = &trackingLifecycle{inner: sqlite.NewManagerLifecyclePort(c.manager)}
	if c.sourceRouter, err = newPhase4Router(c.store, phase4SourceInstance); err != nil {
		return nil, err
	}
	if c.targetRouter, err = newPhase4Router(c.store, phase4TargetInstance); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *phase4Context) createTenant(ctx context.Context, tenantID core.TenantId, tenantKey core.TenantKey, databaseID core.DatabaseId) error {
	shardID := phase4ShardID
	_, err := c.store.CreateTenant(ctx, core.TenantRecord{TenantId: &tenantID, TenantKey: tenantKey, Isolation: core.IsolationSQLiteDatabase, State: core.TenantActive, DatabaseId: &databaseID, ShardId: &shardID, LifecycleGeneration: 1, CreatedAt: phase4Now, UpdatedAt: phase4Now, RecordVersion: 1}, "tenant:"+string(tenantID))
	return err
}

func newPhase4Router(store *sqlite.EmbeddedStore, local core.InstanceId) (*routing.Router, error) {
	resolver, err := placement.NewResolver(placement.ResolverConfig{Ownership: store, Tenants: store, Instances: store, LocalInstance: local, NamespaceID: phase4Namespace, CacheTTL: time.Minute})
	if err != nil {
		return nil, err
	}
	return routing.NewRouter(routing.RouterConfig{Resolver: resolver, LocalInstance: local, ForwardingSecret: []byte("phase4-tck-forwarding-secret-32")})
}

func (c *phase4Context) close(ctx context.Context) error {
	var result error
	if c.manager != nil {
		result = errors.Join(result, c.manager.Close(ctx))
	}
	if c.store != nil {
		result = errors.Join(result, c.store.Close(ctx))
	}
	return result
}

func (c *phase4Context) coordinator(targetRoot string) (*controlplane.MovementCoordinator, error) {
	return controlplane.NewMovementCoordinator(controlplane.MovementCoordinatorConfig{Registry: c.store, Lifecycle: c.lifecycle, SourceStorageRoot: c.sourceRoot, TargetStorageRoot: targetRoot, SourceInstance: phase4SourceInstance, TargetInstance: phase4TargetInstance, NamespaceID: phase4Namespace})
}

func seedPhase4Batch(ctx context.Context, c *phase4Context, state core.ShardMovementBatchState) error {
	target := phase4TargetInstance
	batchID := phase4BatchID
	if _, err := c.store.InitializeShardAssignment(ctx, core.ShardAssignment{NamespaceId: phase4Namespace, ShardId: int(phase4ShardID), OwnerInstanceId: phase4SourceInstance, State: core.ShardAssignmentRedistributing, Generation: 1, TargetInstanceId: &target, ActiveBatchId: &batchID, UpdatedAt: phase4Now, RecordVersion: 1}, "assign"); err != nil {
		return err
	}
	if _, err := c.store.CreateRedistributionPlan(ctx, core.RedistributionPlan{PlanId: phase4PlanID, NamespaceId: phase4Namespace, State: core.RedistributionPlanExecuting, MembershipSnapshot: core.JSONObject{"source": phase4SourceInstance, "target": phase4TargetInstance}, BatchIds: []core.BatchId{phase4BatchID}, Reason: "phase4-tck", CreatedAt: phase4Now, UpdatedAt: phase4Now, RecordVersion: 1}, "plan"); err != nil {
		return err
	}
	createState := state
	if createState == core.ShardMovementBatchCompleting {
		// Direct provisioning is atomic with appending its batch item and is only
		// valid while the batch is planned/executing. Tests that need a completing
		// batch therefore provision first and then advance the batch state.
		createState = core.ShardMovementBatchExecuting
	}
	if _, err := c.store.CreateShardMovementBatch(ctx, core.ShardMovementBatch{BatchId: phase4BatchID, PlanId: phase4PlanID, FirstShardId: int(phase4ShardID), ShardCount: 1, SourceInstanceId: phase4SourceInstance, TargetInstanceId: phase4TargetInstance, AssignmentGeneration: 1, State: createState, Items: []core.ShardMovementBatchItem{}, CreatedAt: phase4Now, UpdatedAt: phase4Now, RecordVersion: 1}, "batch"); err != nil {
		return err
	}
	targetDatabasePath, err := sqlite.CanonicalDatabasePath(c.targetRoot, phase4ShardID, c.directDatabaseID)
	if err != nil {
		return err
	}
	_, err = controlplane.PrepareDirectProvisionPlacement(ctx, c.store, core.PlacementRecord{DatabaseId: c.directDatabaseID, TenantKey: &c.directTenantKey, ShardId: int(phase4ShardID), OwnerInstanceId: phase4TargetInstance, OwnerEpoch: 1, State: core.PlacementInactive, DataReadiness: core.DataReadinessLocalReady, StorageUri: (&url.URL{Scheme: "file", Path: targetDatabasePath}).String(), RecordVersion: 1, UpdatedAt: phase4Now}, phase4BatchID)
	if err != nil {
		return err
	}
	if state == core.ShardMovementBatchCompleting {
		batch, err := c.store.GetShardMovementBatch(ctx, phase4BatchID)
		if err != nil {
			return err
		}
		_, err = c.store.CompareAndSwapShardMovementBatch(ctx, phase4BatchID, batch.RecordVersion, core.Transition{TargetState: string(core.ShardMovementBatchCompleting), ActorRef: "phase4-tck", Reason: "direct provisioning complete"})
		return err
	}
	return nil
}

func executePhase4Operation(ctx context.Context, operation map[string]any, c *phase4Context) (any, error) {
	op, err := requiredOperationString(operation, "op")
	if err != nil {
		return nil, err
	}
	switch op {
	case "ready":
		path, err := sqlite.CanonicalDatabasePath(c.sourceRoot, phase4ShardID, c.databaseID)
		if err != nil {
			return nil, err
		}
		if _, err := sqlite.ValidateSQLiteImageIntegrity(ctx, path, sqlite.DefaultConfig(c.sourceRoot), &c.identity, sqlite.IntegrityOpen); err != nil {
			return nil, err
		}
		return map[string]any{"durable": true}, nil
	case "validate-owner":
		if err := c.sourceRouter.ValidateOwner(ctx, core.TenantContext{TenantId: phase4TenantID, TenantKey: c.tenantKey}, 1); err != nil {
			return nil, err
		}
		return map[string]any{"owner": true, "epoch": 1}, nil
	case "validate-stale-owner":
		if err := c.sourceRouter.ValidateOwner(ctx, core.TenantContext{TenantId: phase4TenantID, TenantKey: c.tenantKey}, 0); err != nil {
			return nil, err
		}
		return map[string]any{"unexpected": true}, nil
	case "source-death-requires-attestation":
		if err := controlplane.ValidateRestoreFailoverAttestation(core.AttestationEvidence{Kind: core.AttestationHeartbeatTimeoutSuspect, AuthorityRef: "phase4-tck", CreatedAt: phase4Now, Reversible: false}); err != nil {
			return nil, err
		}
		return map[string]any{"unexpected": true}, nil
	case "copy-movement":
		coordinator, err := c.coordinator(c.targetRoot)
		if err != nil {
			return nil, err
		}
		result, err := coordinator.MoveDatabase(ctx, c.databaseID, phase4ShardID, core.MovementKindOperatorMove, nil)
		if err != nil {
			return nil, err
		}
		return map[string]any{"state": string(result.Movement.State), "readiness": string(result.Placement.DataReadiness), "epoch": int(result.Placement.OwnerEpoch)}, nil
	case "same-storage-handoff":
		coordinator, err := c.coordinator(c.sourceRoot)
		if err != nil {
			return nil, err
		}
		result, err := coordinator.MoveDatabase(ctx, c.databaseID, phase4ShardID, core.MovementKindSameStorageHandoff, nil)
		if err != nil {
			return nil, err
		}
		return map[string]any{"state": string(result.Movement.State), "closeVerified": c.lifecycle.closeVerified, "readiness": string(result.Placement.DataReadiness)}, nil
	case "abort-after-no-commit-proof":
		return executePhase4Abort(ctx, c)
	case "prefetch-cannot-activate":
		return executePhase4PrefetchCannotActivate(ctx, c)
	case "activation-barrier-race":
		if err := seedPhase4Batch(ctx, c, core.ShardMovementBatchExecuting); err != nil {
			return nil, err
		}
		if err := c.targetRouter.ValidateOwner(ctx, core.TenantContext{TenantId: phase4DirectTenantID, TenantKey: c.directTenantKey}, 1); err != nil {
			return nil, err
		}
		return map[string]any{"unexpected": true}, nil
	case "redistribution-batch-commit":
		if err := seedPhase4Batch(ctx, c, core.ShardMovementBatchCompleting); err != nil {
			return nil, err
		}
		batch, err := c.store.GetShardMovementBatch(ctx, phase4BatchID)
		if err != nil {
			return nil, err
		}
		result, err := c.store.CommitShardBatch(ctx, core.ShardBatchCommitRequest{BatchId: batch.BatchId, ExpectedBatchRecordVersion: batch.RecordVersion, ExpectedAssignmentGeneration: batch.AssignmentGeneration})
		if err != nil {
			return nil, err
		}
		placementRecord, err := c.store.ResolvePlacement(ctx, c.directDatabaseID)
		if err != nil {
			return nil, err
		}
		return map[string]any{"state": string(result.Batch.State), "owner": string(result.Assignment.OwnerInstanceId), "barrierCleared": placementRecord.ActivationBarrierBatchId == nil}, nil
	case "redistribution-batch-abort":
		if err := seedPhase4Batch(ctx, c, core.ShardMovementBatchExecuting); err != nil {
			return nil, err
		}
		result, err := controlplane.AbortShardBatch(ctx, c.store, phase4BatchID, "phase4-tck")
		if err != nil {
			return nil, err
		}
		placementRecord, err := c.store.ResolvePlacement(ctx, c.directDatabaseID)
		if err != nil {
			return nil, err
		}
		return map[string]any{"state": string(result.Batch.State), "placementState": string(placementRecord.State), "assignmentState": string(result.Assignment.State), "owner": string(result.Assignment.OwnerInstanceId)}, nil
	default:
		return nil, fmt.Errorf("unknown phase4 operation %q", op)
	}
}

func executePhase4Abort(ctx context.Context, c *phase4Context) (any, error) {
	coordinator, err := c.coordinator(c.targetRoot)
	if err != nil {
		return nil, err
	}
	uuid, err := core.NewUUIDv7()
	if err != nil {
		return nil, err
	}
	movement, err := c.store.StartMovement(ctx, core.MovementRecord{MovementId: core.MovementId(uuid), IdempotencyKey: "m-abort", DatabaseId: c.databaseID, ShardId: int(phase4ShardID), Kind: core.MovementKindOperatorMove, SourceInstanceId: phase4SourceInstance, TargetInstanceId: phase4TargetInstance, SourceOwnerEpoch: 1, SourceParticipation: core.SourceParticipationParticipatingSource, State: core.MovementInitiated})
	if err != nil {
		return nil, err
	}
	writeFence, err := core.NewFenceId()
	if err != nil {
		return nil, err
	}
	schemaFreeze, err := core.NewFenceId()
	if err != nil {
		return nil, err
	}
	movement, _, err = c.store.FenceMovement(ctx, movement.MovementId, movement.RecordVersion, writeFence, schemaFreeze)
	if err != nil {
		return nil, err
	}
	if _, err := c.lifecycle.FreezeWrites(ctx, c.databaseID, &movement.MovementId); err != nil {
		return nil, err
	}
	if err := transfer.ValidateForwardTransition(movement.Kind, core.MovementQuiescing, core.MovementFinalCopying); err != nil {
		return nil, err
	}
	movement, err = c.store.TransitionMovement(ctx, movement.MovementId, movement.RecordVersion, core.MovementQuiescing, core.MovementFinalCopying, nil)
	if err != nil {
		return nil, err
	}
	result, err := coordinator.AbortMovement(ctx, movement.MovementId, "test")
	if err != nil {
		return nil, err
	}
	return map[string]any{"state": string(result.Movement.State), "placementState": string(result.Placement.State), "fenceReleased": c.lifecycle.fenceReleased, "epoch": int(result.Placement.OwnerEpoch)}, nil
}

func executePhase4PrefetchCannotActivate(ctx context.Context, c *phase4Context) (any, error) {
	uuid, err := core.NewUUIDv7()
	if err != nil {
		return nil, err
	}
	movement, err := c.store.StartMovement(ctx, core.MovementRecord{MovementId: core.MovementId(uuid), IdempotencyKey: "m-pre", DatabaseId: c.databaseID, ShardId: int(phase4ShardID), Kind: core.MovementKindOperatorMove, SourceInstanceId: phase4SourceInstance, TargetInstanceId: phase4TargetInstance, SourceOwnerEpoch: 1, SourceParticipation: core.SourceParticipationParticipatingSource, State: core.MovementInitiated})
	if err != nil {
		return nil, err
	}
	uuid, err = core.NewUUIDv7()
	if err != nil {
		return nil, err
	}
	artifactID := core.ArtifactId(uuid)
	if _, err := c.store.PutArtifactRecord(ctx, core.ArtifactRecord{ArtifactId: artifactID, DatabaseId: &c.databaseID, Purpose: core.ArtifactPurposeMovementPrefetch, State: core.ArtifactStateAvailable, Locator: core.ArtifactLocator{}, ManifestSha256: "0000000000000000000000000000000000000000000000000000000000000000", RetentionClass: "movement", CreatedAt: phase4Now, RecordVersion: 1}); err != nil {
		return nil, err
	}
	writeFence, err := core.NewFenceId()
	if err != nil {
		return nil, err
	}
	schemaFreeze, err := core.NewFenceId()
	if err != nil {
		return nil, err
	}
	movement, err = c.store.CompareAndSwapMovement(ctx, movement.MovementId, movement.RecordVersion, core.Transition{TargetState: string(core.MovementSwitching), Evidence: core.JSONObject{"prefetchArtifactId": string(artifactID), "finalArtifactId": string(artifactID), "schemaFreezeId": string(schemaFreeze), "writeFenceId": string(writeFence)}, ActorRef: "phase4-tck", Reason: "arrange invalid prefetch activation"})
	if err != nil {
		return nil, err
	}
	placementRecord, err := c.store.ResolvePlacement(ctx, c.databaseID)
	if err != nil {
		return nil, err
	}
	placementRecord, err = c.store.CompareAndSwapPlacement(ctx, c.databaseID, placementRecord.RecordVersion, core.Transition{TargetState: string(core.PlacementQuiesced), Evidence: core.JSONObject{"activeMovementId": string(movement.MovementId), "targetInstanceId": string(phase4TargetInstance), "schemaFreezeId": string(schemaFreeze), "writeFenceId": string(writeFence), "writeFenceSequence": 1}, ActorRef: "phase4-tck", Reason: "arrange invalid prefetch activation"})
	if err != nil {
		return nil, err
	}
	seq := int64(1)
	_, err = c.store.CommitMovement(ctx, core.MovementCommitRequest{MovementId: movement.MovementId, ExpectedMovementRecordVersion: movement.RecordVersion, ExpectedPlacementRecordVersion: placementRecord.RecordVersion, TargetState: core.PlacementActive, TargetDataReadiness: core.DataReadinessCopyVerified, FinalArtifactId: &artifactID, WriteFenceId: &writeFence, WriteFenceSequence: &seq, SchemaFreezeId: &schemaFreeze})
	if err != nil {
		return nil, err
	}
	return map[string]any{"unexpected": true}, nil
}

func RunPhase4Vector(ctx context.Context, vector Vector) VectorResult {
	result := VectorResult{VectorID: vector.ID, Operations: make([]OperationResult, 0)}
	root, err := os.MkdirTemp("", "tenant-db-phase4-go-tck-")
	if err != nil {
		result.Status = OutcomeFail
		result.Error = err.Error()
		return result
	}
	defer func() { _ = os.RemoveAll(root) }()
	c, contextErr := newPhase4Context(ctx, root)
	defer func() {
		if c != nil {
			_ = c.close(context.Background())
		}
	}()
	expectedResults, _ := vector.Expect["results"].([]any)
	count := len(vector.Operations)
	if len(expectedResults) > count {
		count = len(expectedResults)
	}
	pass := contextErr == nil
	for index := 0; index < count; index++ {
		var expected any
		if index < len(expectedResults) {
			expected = expectedResults[index]
		}
		operationName := "<missing>"
		var actual any
		if contextErr != nil {
			actual = resultEnvelope(nil, contextErr)
		} else if index >= len(vector.Operations) {
			actual = errorEnvelope(map[string]any{"kind": "missing-operation"})
		} else {
			operation := vector.Operations[index]
			operationName = stringValue(operation["op"])
			if operationName == "" {
				operationName = "<invalid>"
			}
			value, err := executePhase4Operation(ctx, operation, c)
			actual = resultEnvelope(value, err)
		}
		status := OutcomeFail
		if expected != nil && canonicalDeepEqual(actual, expected) {
			status = OutcomePass
		} else {
			pass = false
		}
		result.Operations = append(result.Operations, OperationResult{Index: index, Operation: operationName, Status: status, Actual: actual, Expected: expected})
	}
	if pass {
		result.Status = OutcomePass
	} else {
		result.Status = OutcomeFail
		result.Error = "actual operation outcome does not match expectation"
	}
	return result
}

func RunPhase4Vectors(ctx context.Context, dir string) (*Report, error) {
	vectors, err := LoadVectors(dir)
	if err != nil {
		return nil, err
	}
	report := &Report{ReportVersion: 1, Phase: "phase4", Status: OutcomePass, Outcomes: make([]VectorResult, 0, len(vectors))}
	for _, item := range vectors {
		applies := len(item.Vector.Languages) == 0
		for _, language := range item.Vector.Languages {
			if language == "go" || language == "all" || language == "*" {
				applies = true
				break
			}
		}
		if !applies {
			report.Skipped++
			continue
		}
		report.add(RunPhase4Vector(ctx, item.Vector))
	}
	report.finish()
	return report, nil
}
