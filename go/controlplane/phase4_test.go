package controlplane

import (
	"context"
	"fmt"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/placement"
	"github.com/EpicQuest-Studios/tenant-db/go/routing"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
)

func newUUID(t *testing.T) string {
	t.Helper()
	id, err := core.NewUUIDv7()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func testStore(t *testing.T) *sqlite.EmbeddedStore {
	t.Helper()
	store, err := sqlite.OpenLocalRegistry(context.Background(), sqlite.LocalRegistryConfig{Path: t.TempDir() + "/registry.db", SelfInstanceID: "i-local", SelfIncarnation: "inc-local"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close(context.Background()) })
	return store
}

func createPlacement(t *testing.T, store *sqlite.EmbeddedStore, databaseID core.DatabaseId, owner core.InstanceId, storageRoots ...string) core.PlacementRecord {
	t.Helper()
	storageURI := "file:///test"
	if len(storageRoots) != 0 {
		path, err := sqlite.CanonicalDatabasePath(storageRoots[0], 7, databaseID)
		if err != nil {
			t.Fatal(err)
		}
		storageURI = (&url.URL{Scheme: "file", Path: path}).String()
	}
	record := core.PlacementRecord{DatabaseId: databaseID, ShardId: 7, OwnerInstanceId: owner, OwnerEpoch: 1, State: core.PlacementActive, DataReadiness: core.DataReadinessLocalReady, StorageUri: storageURI, RecordVersion: 1, UpdatedAt: time.Now().UTC().Truncate(time.Millisecond)}
	put, err := store.CreatePlacement(context.Background(), record, "placement:"+string(databaseID))
	if err != nil {
		t.Fatal(err)
	}
	return *put
}

func registerSameStorageInstances(t *testing.T, store *sqlite.EmbeddedStore) {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Millisecond)
	for _, id := range []core.InstanceId{"i-source", "i-target"} {
		if _, err := store.RegisterInstance(context.Background(), core.InstanceRecord{InstanceId: id, IncarnationId: core.IncarnationId("inc-" + string(id)), State: core.InstanceActive, StorageAffinity: "file:///same", StartedAt: now, RecordVersion: 1}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestMovementCommitRejectsPrefetchArtifact(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	dbid, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	placementRecord := createPlacement(t, store, dbid, "i-source")
	fence, _ := core.NewFenceId()
	freeze, _ := core.NewFenceId()
	artifactID := core.ArtifactId(newUUID(t))
	zeroSHA := fmt.Sprintf("%064x", 1)
	if _, err := store.PutArtifactRecord(ctx, core.ArtifactRecord{ArtifactId: artifactID, DatabaseId: &dbid, Purpose: core.ArtifactPurposeMovementPrefetch, State: core.ArtifactStateAvailable, Locator: core.ArtifactLocator{}, ManifestSha256: zeroSHA, RetentionClass: "movement", CreatedAt: time.Now().UTC().Truncate(time.Millisecond), RecordVersion: 1}); err != nil {
		t.Fatal(err)
	}
	seq := int64(1)
	movement := core.MovementRecord{MovementId: core.MovementId(newUUID(t)), IdempotencyKey: "m-1", DatabaseId: dbid, ShardId: 7, Kind: core.MovementKindRebalance, SourceInstanceId: "i-source", TargetInstanceId: "i-target", SourceOwnerEpoch: 1, SourceParticipation: core.SourceParticipationParticipatingSource, State: core.MovementSwitching, SchemaFreezeId: &freeze, WriteFenceId: &fence, FinalArtifactId: &artifactID, CreatedAt: time.Now().UTC().Truncate(time.Millisecond), UpdatedAt: time.Now().UTC().Truncate(time.Millisecond), RecordVersion: 1}
	if _, err := store.CreateMovement(ctx, movement, "m-1"); err != nil {
		t.Fatal(err)
	}
	placementRecord.State = core.PlacementQuiesced
	placementRecord.WriteFenceId = &fence
	placementRecord.WriteFenceSequence = &seq
	placementRecord.SchemaFreezeId = &freeze
	placementRecord.TargetInstanceId = &movement.TargetInstanceId
	placementRecord.ActiveMovementId = &movement.MovementId
	placementRecord.RecordVersion++
	if _, err := store.CompareAndSwapPlacement(ctx, dbid, 1, core.Transition{Evidence: core.JSONObject{"state": string(core.PlacementQuiesced), "writeFenceId": string(fence), "writeFenceSequence": seq, "schemaFreezeId": string(freeze), "targetInstanceId": string(movement.TargetInstanceId), "activeMovementId": string(movement.MovementId)}}); err != nil {
		t.Fatal(err)
	}
	_, err = store.CommitMovement(ctx, core.MovementCommitRequest{MovementId: movement.MovementId, ExpectedMovementRecordVersion: 1, ExpectedPlacementRecordVersion: 2, TargetDataReadiness: core.DataReadinessCopyVerified, FinalArtifactId: &artifactID, WriteFenceId: &fence, WriteFenceSequence: &seq, SchemaFreezeId: &freeze, TargetState: core.PlacementActive})
	if !core.IsCode(err, core.ErrorCodeTransferFailed) {
		t.Fatalf("prefetch commit error=%v", err)
	}
}

func TestAbortMovementRequiresNoCommitProofAndUnfreezesSameEpoch(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	dbid, _ := core.NewSQLiteDatabaseId()
	createPlacement(t, store, dbid, "i-source")
	movement, err := store.StartMovement(ctx, core.MovementRecord{MovementId: core.MovementId(newUUID(t)), IdempotencyKey: "m-abort", DatabaseId: dbid, ShardId: 7, Kind: core.MovementKindRebalance, SourceInstanceId: "i-source", TargetInstanceId: "i-target", SourceOwnerEpoch: 1, SourceParticipation: core.SourceParticipationParticipatingSource, State: core.MovementInitiated})
	if err != nil {
		t.Fatal(err)
	}
	fence, _ := core.NewFenceId()
	freeze, _ := core.NewFenceId()
	movement, placementRecord, err := store.FenceMovement(ctx, movement.MovementId, movement.RecordVersion, fence, freeze)
	if err != nil {
		t.Fatal(err)
	}
	result, err := store.AbortMovement(ctx, core.MovementAbortRequest{MovementId: movement.MovementId, ExpectedMovementRecordVersion: movement.RecordVersion, ExpectedPlacementRecordVersion: placementRecord.RecordVersion, WriteFenceId: &fence, SchemaFreezeId: &freeze, Reason: "test abort"})
	if err != nil {
		t.Fatal(err)
	}
	if result.Placement.OwnerEpoch != 1 || result.Placement.WriteFenceId != nil || result.Placement.State != core.PlacementActive {
		t.Fatalf("unsafe abort result: %+v", result.Placement)
	}
	again, err := store.AbortMovement(ctx, core.MovementAbortRequest{MovementId: movement.MovementId, ExpectedMovementRecordVersion: movement.RecordVersion, ExpectedPlacementRecordVersion: placementRecord.RecordVersion, Reason: "idempotent"})
	if err != nil || !again.AlreadyAborted {
		t.Fatalf("idempotent abort=%+v err=%v", again, err)
	}
}

func TestConcurrentMovementCommitHasSingleWinner(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	dbid, _ := core.NewSQLiteDatabaseId()
	createPlacement(t, store, dbid, "i-source")
	movement, err := store.StartMovement(ctx, core.MovementRecord{MovementId: core.MovementId(newUUID(t)), IdempotencyKey: "m-race", DatabaseId: dbid, ShardId: 7, Kind: core.MovementKindRebalance, SourceInstanceId: "i-source", TargetInstanceId: "i-target", SourceOwnerEpoch: 1, SourceParticipation: core.SourceParticipationParticipatingSource, State: core.MovementInitiated})
	if err != nil {
		t.Fatal(err)
	}
	fence, _ := core.NewFenceId()
	freeze, _ := core.NewFenceId()
	movement, placementRecord, err := store.FenceMovement(ctx, movement.MovementId, movement.RecordVersion, fence, freeze)
	if err != nil {
		t.Fatal(err)
	}
	finalID := core.ArtifactId(newUUID(t))
	sha := fmt.Sprintf("%064x", 2)
	if _, err := store.PutArtifactRecord(ctx, core.ArtifactRecord{ArtifactId: finalID, DatabaseId: &dbid, Purpose: core.ArtifactPurposeMovementFinal, Coverage: core.ArtifactCoverageCompletePostFreeze, State: core.ArtifactStateAvailable, Locator: core.ArtifactLocator{}, ManifestSha256: sha, RetentionClass: "movement", CreatedAt: time.Now().UTC().Truncate(time.Millisecond), RecordVersion: 1}); err != nil {
		t.Fatal(err)
	}
	if movement, err = store.TransitionMovement(ctx, movement.MovementId, movement.RecordVersion, core.MovementQuiescing, core.MovementFinalCopying, nil); err != nil {
		t.Fatal(err)
	}
	if movement, err = store.TransitionMovement(ctx, movement.MovementId, movement.RecordVersion, core.MovementFinalCopying, core.MovementVerifying, func(m *core.MovementRecord) error { m.FinalArtifactId = &finalID; return nil }); err != nil {
		t.Fatal(err)
	}
	if movement, err = store.TransitionMovement(ctx, movement.MovementId, movement.RecordVersion, core.MovementVerifying, core.MovementSwitching, nil); err != nil {
		t.Fatal(err)
	}
	request := core.MovementCommitRequest{MovementId: movement.MovementId, ExpectedMovementRecordVersion: movement.RecordVersion, ExpectedPlacementRecordVersion: placementRecord.RecordVersion, TargetDataReadiness: core.DataReadinessCopyVerified, FinalArtifactId: &finalID, FinalManifestSha256: &sha, WriteFenceId: &fence, WriteFenceSequence: placementRecord.WriteFenceSequence, SchemaFreezeId: &freeze, TargetState: core.PlacementActive}
	var wg sync.WaitGroup
	successes := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); _, err := store.CommitMovement(ctx, request); successes <- err }()
	}
	wg.Wait()
	close(successes)
	okCount := 0
	for err := range successes {
		if err == nil {
			okCount++
		}
	}
	if okCount < 1 {
		t.Fatalf("expected at least one successful/terminal commit result, got %d", okCount)
	}
	committed, err := store.CommitMovement(ctx, request)
	if err != nil || !committed.AlreadyCommitted {
		t.Fatalf("terminal idempotent lookup=%+v err=%v", committed, err)
	}
	placementAfter, _ := store.ResolvePlacement(ctx, dbid)
	if placementAfter.OwnerInstanceId != "i-target" || placementAfter.OwnerEpoch != 2 {
		t.Fatalf("placement after commit=%+v", placementAfter)
	}
}

func provisionSQLiteFileAtShard(t *testing.T, root string, shard uint32) (core.DatabaseId, uint32) {
	t.Helper()
	dbid, _ := core.NewSQLiteDatabaseId()
	tenantKey, _ := core.NewTenantKey()
	op, _ := core.NewOperationId()
	identity := sqlite.IdentityMetadata{NamespaceID: "default", ShardID: shard, DatabaseID: dbid, TenantKey: &tenantKey, Isolation: core.IsolationSQLiteDatabase, LifecycleGeneration: 1, MetadataVersion: sqlite.TenantDBMetadataVersion, CreatedAtUnixMillis: time.Now().UnixMilli()}
	schema := sqlite.SchemaStateMetadata{SchemaUnitID: core.SchemaUnitId("sqlite-db/" + string(dbid)), TargetSchemaVersion: 1, MinimumToleratedSchemaVersion: 0, State: "pending", UpdatedAtUnixMillis: time.Now().UnixMilli()}
	if _, err := sqlite.StageInitializePublishDatabase(context.Background(), sqlite.DefaultConfig(root), shard, identity, schema, sqlite.StagingPurposeProvision, op); err != nil {
		t.Fatal(err)
	}
	return dbid, shard
}

func provisionSQLiteFile(t *testing.T, root string) (core.DatabaseId, uint32) {
	t.Helper()
	return provisionSQLiteFileAtShard(t, root, 7)
}

func placementFileURI(t *testing.T, root string, shard uint32, databaseID core.DatabaseId) string {
	t.Helper()
	path, err := sqlite.CanonicalDatabasePath(root, shard, databaseID)
	if err != nil {
		t.Fatal(err)
	}
	return (&url.URL{Scheme: "file", Path: path}).String()
}

func TestMovementCoordinatorCopyEndToEnd(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	sourceRoot, targetRoot := t.TempDir(), t.TempDir()
	dbid, shard := provisionSQLiteFile(t, sourceRoot)
	createPlacement(t, store, dbid, "i-source", sourceRoot)
	coordinator, err := NewMovementCoordinator(MovementCoordinatorConfig{Registry: store, Lifecycle: fakeLifecycle{closeVerified: true}, SourceStorageRoot: sourceRoot, TargetStorageRoot: targetRoot, SourceInstance: "i-source", TargetInstance: "i-target"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := coordinator.MoveDatabase(ctx, dbid, shard, core.MovementKindRebalance, nil)
	if err != nil {
		t.Fatal(err)
	}
	if result.Movement.State != core.MovementCompleted || result.Placement.OwnerInstanceId != "i-target" || result.Placement.OwnerEpoch != 2 {
		t.Fatalf("result=%+v", result)
	}
	if result.Movement.PrefetchArtifactId == nil || result.Movement.FinalArtifactId == nil || *result.Movement.PrefetchArtifactId == *result.Movement.FinalArtifactId {
		t.Fatalf("artifact lineage=%+v", result.Movement)
	}
	if _, err := sqlite.ValidateSQLiteImageIntegrity(ctx, targetRoot+"/sqlite/shards/7/"+string(dbid)+".db", sqlite.DefaultConfig(targetRoot), nil, sqlite.IntegrityOpen); err != nil {
		t.Fatalf("target image: %v", err)
	}
}

func TestPlacementRoutingFencingAndInvalidation(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	dbid, _ := core.NewSQLiteDatabaseId()
	createPlacement(t, store, dbid, "i-local")
	tenantKey, _ := core.NewTenantKey()
	tenantID := core.TenantId("tenant-a")
	shard := uint32(7)
	if _, err := store.CreateTenant(ctx, core.TenantRecord{TenantId: &tenantID, TenantKey: tenantKey, Isolation: core.IsolationSQLiteDatabase, State: core.TenantActive, DatabaseId: &dbid, ShardId: &shard, LifecycleGeneration: 1, CreatedAt: time.Now().UTC().Truncate(time.Millisecond), UpdatedAt: time.Now().UTC().Truncate(time.Millisecond), RecordVersion: 1}, "tenant:tenant-a"); err != nil {
		t.Fatal(err)
	}
	resolver, err := placement.NewResolver(placement.ResolverConfig{Ownership: store, Tenants: store, Instances: store, LocalInstance: "i-local", CacheTTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	router, err := routing.NewRouter(routing.RouterConfig{Resolver: resolver, LocalInstance: "i-local", ForwardingSecret: []byte("test-forwarding-secret")})
	if err != nil {
		t.Fatal(err)
	}
	tenantCtx := core.TenantContext{TenantId: tenantID, TenantKey: tenantKey}
	route, err := router.Route(ctx, tenantCtx, core.RequestMeta{})
	if err != nil || route.Decision != routing.DecisionLocal {
		t.Fatalf("route=%+v err=%v", route, err)
	}
	placementRecord, _ := store.ResolvePlacement(ctx, dbid)
	fence, _ := core.NewFenceId()
	if _, err := store.CompareAndSwapPlacement(ctx, dbid, placementRecord.RecordVersion, core.Transition{Evidence: core.JSONObject{"writeFenceId": string(fence)}}); err != nil {
		t.Fatal(err)
	}
	resolver.Forget()
	route, err = router.Route(ctx, tenantCtx, core.RequestMeta{})
	if err != nil || route.Decision != routing.DecisionUnavailable || !core.IsCode(route.Err, core.ErrorCodeOwnerFenced) {
		t.Fatalf("fenced route=%+v err=%v", route, err)
	}
	if err := router.ValidateOwner(ctx, tenantCtx, 0); !core.IsCode(err, core.ErrorCodeStaleEpoch) {
		t.Fatalf("stale epoch err=%v", err)
	}
	meta := router.MarkForwarded(core.RequestMeta{RequestId: "r1", Method: "query", Channel: "test"})
	if !meta.Forwarded || meta.ForwardingProof == "" {
		t.Fatalf("unmarked forward meta=%+v", meta)
	}
}

type fakeLifecycle struct{ closeVerified bool }

func (f fakeLifecycle) BeginDrain(ctx context.Context, id core.DatabaseId, reason string, deadline time.Time) (*core.DrainToken, error) {
	return &core.DrainToken{DatabaseId: id, Generation: 1, Deadline: deadline, Reason: reason}, nil
}
func (f fakeLifecycle) FreezeWrites(ctx context.Context, id core.DatabaseId, movement *core.MovementId) (*core.WriteFence, error) {
	return &core.WriteFence{DatabaseId: id, MovementId: movement, Scope: core.WriteFenceScopeApplicationWritesAndTenantDBContent, State: core.WriteFenceActive, CreatedAt: time.Now().UTC().Truncate(time.Millisecond)}, nil
}
func (f fakeLifecycle) ReleaseWriteFence(ctx context.Context, id core.FenceId, reason string) (*core.WriteFence, error) {
	return &core.WriteFence{FenceId: id, State: core.WriteFenceReleased}, nil
}
func (f fakeLifecycle) AwaitDrain(ctx context.Context, token core.DrainToken) (*core.DrainReport, error) {
	return &core.DrainReport{DatabaseId: token.DatabaseId, ZeroLeasesReached: true}, nil
}
func (f fakeLifecycle) CancelExpiredLeases(ctx context.Context, token core.DrainToken) (*core.DrainReport, error) {
	return &core.DrainReport{DatabaseId: token.DatabaseId, ZeroLeasesReached: true}, nil
}
func (f fakeLifecycle) CheckpointAfterDrain(ctx context.Context, id core.DatabaseId, mode core.CheckpointMode) (*core.CheckpointReport, error) {
	return &core.CheckpointReport{DatabaseId: id, Mode: mode, Success: true}, nil
}
func (f fakeLifecycle) CloseAndVerify(ctx context.Context, id core.DatabaseId) (*core.CloseReport, error) {
	return &core.CloseReport{DatabaseId: id, CloseOutcome: "verified-closed", VerificationStatus: "verified-closed", ResourceReleaseVerified: f.closeVerified}, nil
}

func TestSameStorageHandoffRequiresVerifiedClose(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	root := t.TempDir()
	dbid, shard := provisionSQLiteFile(t, root)
	createPlacement(t, store, dbid, "i-source", root)
	registerSameStorageInstances(t, store)
	coordinator, err := NewMovementCoordinator(MovementCoordinatorConfig{Registry: store, Lifecycle: fakeLifecycle{closeVerified: false}, SourceStorageRoot: root, TargetStorageRoot: root, SourceInstance: "i-source", TargetInstance: "i-target"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coordinator.MoveDatabase(ctx, dbid, shard, core.MovementKindSameStorageHandoff, nil); !core.IsCode(err, core.ErrorCodeDatabaseClosed) {
		t.Fatalf("unverified handoff err=%v", err)
	}
	// Recovery fails closed: the movement remains quiescing/fenced rather than
	// silently unfreezing or activating the target without verified close.
	movements, err := RecoverIncompleteMovements(ctx, store)
	if err != nil || len(movements) != 1 {
		t.Fatalf("recovery movements=%+v err=%v", movements, err)
	}

	// A fresh movement with exact verified-close evidence may commit.
	store2 := testStore(t)
	dbid2, shard2 := provisionSQLiteFile(t, root)
	createPlacement(t, store2, dbid2, "i-source", root)
	registerSameStorageInstances(t, store2)
	coordinator2, _ := NewMovementCoordinator(MovementCoordinatorConfig{Registry: store2, Lifecycle: fakeLifecycle{closeVerified: true}, SourceStorageRoot: root, TargetStorageRoot: root, SourceInstance: "i-source", TargetInstance: "i-target"})
	result, err := coordinator2.MoveDatabase(ctx, dbid2, shard2, core.MovementKindSameStorageHandoff, nil)
	if err != nil {
		t.Fatal(err)
	}
	if result.Placement.DataReadiness != core.DataReadinessHandoffClosed || result.Placement.OwnerEpoch != 2 {
		t.Fatalf("handoff result=%+v", result.Placement)
	}
}

func TestShardBatchCommitClearsBarriersAtomicallyAndAbortQuarantines(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	ns := core.PlacementNamespace{NamespaceId: "default", VirtualShardCount: 1024, QueryPhysicalShardGroupSize: 8, HashAlgorithm: core.PlacementHashSHA256First8BEModV, HashVersion: 1, State: core.PlacementNamespaceActive, CreatedAt: now, RecordVersion: 1}
	if _, err := store.CreatePlacementNamespace(ctx, ns, "ns"); err != nil {
		t.Fatal(err)
	}
	planID := core.PlanId(newUUID(t))
	plan := core.RedistributionPlan{PlanId: planID, NamespaceId: "default", State: core.RedistributionPlanExecuting, MembershipSnapshot: core.JSONObject{}, BatchIds: []core.BatchId{}, Reason: "test", CreatedAt: now, UpdatedAt: now, RecordVersion: 1}
	if _, err := store.CreateRedistributionPlan(ctx, plan, string(planID)); err != nil {
		t.Fatal(err)
	}
	batchID := core.BatchId(newUUID(t))
	target := core.InstanceId("i-target")
	for shard := 0; shard < 8; shard++ {
		assignment := core.ShardAssignment{NamespaceId: "default", ShardId: shard, OwnerInstanceId: "i-source", Generation: 1, State: core.ShardAssignmentRedistributing, TargetInstanceId: &target, ActiveBatchId: &batchID, UpdatedAt: now, RecordVersion: 1}
		if _, err := store.InitializeShardAssignment(ctx, assignment, string(batchID)+":"+string(rune(shard))); err != nil {
			t.Fatal(err)
		}
	}
	batch := core.ShardMovementBatch{BatchId: batchID, PlanId: planID, FirstShardId: 0, ShardCount: 8, SourceInstanceId: "i-source", TargetInstanceId: target, AssignmentGeneration: 1, State: core.ShardMovementBatchExecuting, Items: []core.ShardMovementBatchItem{}, CreatedAt: now, UpdatedAt: now, RecordVersion: 1}
	if _, err := store.CreateShardMovementBatch(ctx, batch, string(batchID)); err != nil {
		t.Fatal(err)
	}
	dbid, _ := core.NewSQLiteDatabaseId()
	direct := core.PlacementRecord{DatabaseId: dbid, ShardId: 0, OwnerInstanceId: target, OwnerEpoch: 1, State: core.PlacementProvisioning, DataReadiness: core.DataReadinessCopyVerified, StorageUri: "file:///target", ActivationBarrierBatchId: &batchID, RecordVersion: 1, UpdatedAt: now}
	provisioned, err := store.CreateDirectProvisionedPlacement(ctx, direct, string(dbid))
	if err != nil {
		t.Fatal(err)
	}
	completing, err := store.CompareAndSwapShardMovementBatch(ctx, batchID, provisioned.Batch.RecordVersion, core.Transition{TargetState: string(core.ShardMovementBatchCompleting)})
	if err != nil {
		t.Fatal(err)
	}
	result, err := store.CommitShardBatch(ctx, core.ShardBatchCommitRequest{BatchId: batchID, ExpectedBatchRecordVersion: completing.RecordVersion, ExpectedAssignmentGeneration: 1})
	if err != nil {
		t.Fatal(err)
	}
	if result.Assignment.OwnerInstanceId != target || result.Assignment.Generation != 2 {
		t.Fatalf("assignment result=%+v", result.Assignment)
	}
	cleared, err := store.GetPlacement(ctx, dbid)
	if err != nil || cleared.ActivationBarrierBatchId != nil {
		t.Fatalf("barrier placement=%+v err=%v", cleared, err)
	}
	for shard := 0; shard < 8; shard++ {
		assignment, err := store.GetShardAssignment(ctx, "default", uint32(shard))
		if err != nil || assignment.OwnerInstanceId != target || assignment.Generation != 2 || assignment.ActiveBatchId != nil {
			t.Fatalf("shard %d assignment=%+v err=%v", shard, assignment, err)
		}
	}

	// Aborting an uncommitted batch restores the full group and quarantines all
	// barrier-carrying direct provisions in the same control-plane transaction.
	abortBatchID := core.BatchId(newUUID(t))
	for shard := 8; shard < 16; shard++ {
		assignment := core.ShardAssignment{NamespaceId: "default", ShardId: shard, OwnerInstanceId: "i-source", Generation: 1, State: core.ShardAssignmentRedistributing, TargetInstanceId: &target, ActiveBatchId: &abortBatchID, UpdatedAt: now, RecordVersion: 1}
		if _, err := store.InitializeShardAssignment(ctx, assignment, string(abortBatchID)+":"+string(rune(shard))); err != nil {
			t.Fatal(err)
		}
	}
	abortBatch := batch
	abortBatch.BatchId = abortBatchID
	abortBatch.FirstShardId = 8
	abortBatch.State = core.ShardMovementBatchExecuting
	if _, err := store.CreateShardMovementBatch(ctx, abortBatch, string(abortBatchID)); err != nil {
		t.Fatal(err)
	}
	dbid2, _ := core.NewSQLiteDatabaseId()
	direct.DatabaseId = dbid2
	direct.ShardId = 8
	direct.ActivationBarrierBatchId = &abortBatchID
	abortProvisioned, err := store.CreateDirectProvisionedPlacement(ctx, direct, string(dbid2))
	if err != nil {
		t.Fatal(err)
	}
	abortResult, err := store.AbortShardBatch(ctx, core.ShardBatchAbortRequest{BatchId: abortBatchID, ExpectedBatchRecordVersion: abortProvisioned.Batch.RecordVersion, ExpectedAssignmentGeneration: 1, Reason: "test abort"})
	if err != nil {
		t.Fatal(err)
	}
	if abortResult.Assignment.OwnerInstanceId != "i-source" || abortResult.Assignment.Generation != 2 {
		t.Fatalf("abort assignment=%+v", abortResult.Assignment)
	}
	quarantined, _ := store.GetPlacement(ctx, dbid2)
	if quarantined.State != core.PlacementQuarantined || quarantined.DataReadiness != core.DataReadinessUnknown {
		t.Fatalf("abort placement=%+v", quarantined)
	}
}

func TestRestoreFailoverAttestationGate(t *testing.T) {
	suspect := core.AttestationEvidence{Kind: core.AttestationHeartbeatTimeoutSuspect, AuthorityRef: "operator", CreatedAt: time.Now().UTC().Truncate(time.Millisecond), Reversible: false}
	if err := ValidateRestoreFailoverAttestation(suspect); !core.IsCode(err, core.ErrorCodeMovementBlocked) {
		t.Fatalf("suspect attestation err=%v", err)
	}
	proof := suspect
	proof.Kind = core.AttestationOperatorApproved
	if err := ValidateRestoreFailoverAttestation(proof); err != nil {
		t.Fatalf("valid attestation: %v", err)
	}
	proof.Reversible = true
	if err := ValidateRestoreFailoverAttestation(proof); !core.IsCode(err, core.ErrorCodeMovementBlocked) {
		t.Fatalf("reversible attestation err=%v", err)
	}
}

func TestCreateDirectProvisionedPlacementAtomicIdempotentAndValidated(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	ns := core.PlacementNamespace{NamespaceId: "default", VirtualShardCount: 1024, QueryPhysicalShardGroupSize: 8, HashAlgorithm: core.PlacementHashSHA256First8BEModV, HashVersion: 1, State: core.PlacementNamespaceActive, CreatedAt: now, RecordVersion: 1}
	if _, err := store.CreatePlacementNamespace(ctx, ns, "ns-direct-atomic"); err != nil {
		t.Fatal(err)
	}
	planID := core.PlanId(newUUID(t))
	if _, err := store.CreateRedistributionPlan(ctx, core.RedistributionPlan{PlanId: planID, NamespaceId: "default", State: core.RedistributionPlanExecuting, MembershipSnapshot: core.JSONObject{}, BatchIds: []core.BatchId{}, Reason: "direct-atomic", CreatedAt: now, UpdatedAt: now, RecordVersion: 1}, string(planID)); err != nil {
		t.Fatal(err)
	}
	batchID := core.BatchId(newUUID(t))
	target := core.InstanceId("i-target")
	for shard := 0; shard < 8; shard++ {
		if _, err := store.InitializeShardAssignment(ctx, core.ShardAssignment{NamespaceId: "default", ShardId: shard, OwnerInstanceId: "i-source", Generation: 1, State: core.ShardAssignmentRedistributing, TargetInstanceId: &target, ActiveBatchId: &batchID, UpdatedAt: now, RecordVersion: 1}, "direct-a:"+string(rune(shard))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.CreateShardMovementBatch(ctx, core.ShardMovementBatch{BatchId: batchID, PlanId: planID, FirstShardId: 0, ShardCount: 8, SourceInstanceId: "i-source", TargetInstanceId: target, AssignmentGeneration: 1, State: core.ShardMovementBatchExecuting, Items: []core.ShardMovementBatchItem{}, CreatedAt: now, UpdatedAt: now, RecordVersion: 1}, string(batchID)); err != nil {
		t.Fatal(err)
	}
	dbid, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	record := core.PlacementRecord{DatabaseId: dbid, ShardId: 0, OwnerInstanceId: target, OwnerEpoch: 1, State: core.PlacementInactive, DataReadiness: core.DataReadinessCopyVerified, StorageUri: "file:///target/direct.db", ActivationBarrierBatchId: &batchID, RecordVersion: 1, UpdatedAt: now}
	first, err := store.CreateDirectProvisionedPlacement(ctx, record, "direct-atomic")
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Batch.Items) != 1 || !first.Batch.Items[0].DirectProvisioned || first.Batch.Items[0].DatabaseId != dbid || first.Batch.Items[0].State != "completed" {
		t.Fatalf("atomic direct batch item=%+v", first.Batch.Items)
	}
	second, err := store.CreateDirectProvisionedPlacement(ctx, record, "direct-atomic")
	if err != nil {
		t.Fatal(err)
	}
	if len(second.Batch.Items) != 1 || second.Placement.DatabaseId != dbid {
		t.Fatalf("idempotent direct provision duplicated or changed records: %+v", second.Batch.Items)
	}

	preparedID, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	preparedInput := record
	preparedInput.DatabaseId = preparedID
	preparedInput.ShardId = 1
	preparedInput.OwnerInstanceId = "i-caller-supplied-wrong-owner"
	preparedInput.State = core.PlacementActive
	prepared, err := PrepareDirectProvisionPlacement(ctx, store, preparedInput, batchID)
	if err != nil {
		t.Fatal(err)
	}
	if prepared.OwnerInstanceId != target || prepared.State != core.PlacementInactive || prepared.ActivationBarrierBatchId == nil || *prepared.ActivationBarrierBatchId != batchID {
		t.Fatalf("direct provision was not forced to batch target/barrier: %+v", prepared)
	}

	wrongID, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	wrong := record
	wrong.DatabaseId = wrongID
	wrong.OwnerInstanceId = "i-wrong-target"
	if _, err := store.CreateDirectProvisionedPlacement(ctx, wrong, "direct-wrong-target"); !core.IsCode(err, core.ErrorCodeRegistryConflict) {
		t.Fatalf("wrong-target direct provision err=%v", err)
	}
	if _, err := store.GetPlacement(ctx, wrongID); err == nil {
		t.Fatal("wrong-target placement was created despite validation failure")
	}
	batch, err := store.GetShardMovementBatch(ctx, batchID)
	if err != nil {
		t.Fatal(err)
	}
	if len(batch.Items) != 2 {
		t.Fatalf("failed direct provision mutated batch items: %+v", batch.Items)
	}
	for _, item := range batch.Items {
		if item.DatabaseId == wrongID {
			t.Fatalf("wrong-target placement was appended to batch: %+v", batch.Items)
		}
	}
}

func TestCommitShardBatchRejectsMovementForWrongTarget(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	ns := core.PlacementNamespace{NamespaceId: "default", VirtualShardCount: 1024, QueryPhysicalShardGroupSize: 8, HashAlgorithm: core.PlacementHashSHA256First8BEModV, HashVersion: 1, State: core.PlacementNamespaceActive, CreatedAt: now, RecordVersion: 1}
	if _, err := store.CreatePlacementNamespace(ctx, ns, "ns-wrong-target"); err != nil {
		t.Fatal(err)
	}
	planID := core.PlanId(newUUID(t))
	if _, err := store.CreateRedistributionPlan(ctx, core.RedistributionPlan{PlanId: planID, NamespaceId: "default", State: core.RedistributionPlanExecuting, MembershipSnapshot: core.JSONObject{}, BatchIds: []core.BatchId{}, Reason: "wrong-target", CreatedAt: now, UpdatedAt: now, RecordVersion: 1}, string(planID)); err != nil {
		t.Fatal(err)
	}
	batchID := core.BatchId(newUUID(t))
	target := core.InstanceId("i-target")
	for shard := 0; shard < 8; shard++ {
		if _, err := store.InitializeShardAssignment(ctx, core.ShardAssignment{NamespaceId: "default", ShardId: shard, OwnerInstanceId: "i-source", Generation: 1, State: core.ShardAssignmentRedistributing, TargetInstanceId: &target, ActiveBatchId: &batchID, UpdatedAt: now, RecordVersion: 1}, "wrong-a:"+string(rune(shard))); err != nil {
			t.Fatal(err)
		}
	}
	dbid, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	movementID := core.MovementId(newUUID(t))
	movement := core.MovementRecord{MovementId: movementID, IdempotencyKey: "wrong-target-movement", DatabaseId: dbid, ShardId: 0, BatchId: &batchID, Kind: core.MovementKindRebalance, SourceInstanceId: "i-source", TargetInstanceId: "i-other-target", SourceOwnerEpoch: 1, SourceParticipation: core.SourceParticipationParticipatingSource, State: core.MovementCompleted, CreatedAt: now, UpdatedAt: now, RecordVersion: 1}
	if _, err := store.CreateMovement(ctx, movement, "wrong-target-movement"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateShardMovementBatch(ctx, core.ShardMovementBatch{BatchId: batchID, PlanId: planID, FirstShardId: 0, ShardCount: 8, SourceInstanceId: "i-source", TargetInstanceId: target, AssignmentGeneration: 1, State: core.ShardMovementBatchCompleting, Items: []core.ShardMovementBatchItem{{DatabaseId: dbid, State: "completed", MovementId: &movementID}}, CreatedAt: now, UpdatedAt: now, RecordVersion: 1}, string(batchID)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CommitShardBatch(ctx, core.ShardBatchCommitRequest{BatchId: batchID, ExpectedBatchRecordVersion: 1, ExpectedAssignmentGeneration: 1}); !core.IsCode(err, core.ErrorCodeMovementBlocked) {
		t.Fatalf("wrong-target batch commit err=%v", err)
	}
	assignment, err := store.GetShardAssignment(ctx, "default", 0)
	if err != nil {
		t.Fatal(err)
	}
	if assignment.OwnerInstanceId != "i-source" || assignment.Generation != 1 {
		t.Fatalf("wrong-target commit mutated assignment: %+v", assignment)
	}
}

func TestExecuteShardBatchInstallsBarrierForLegacyUnbarrieredPlan(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	if _, err := ProvisionSQLiteQueryPhysicalShard(ctx, store, "default", 0, "i-source", 8); err != nil {
		t.Fatal(err)
	}
	_, batches, err := PlanRedistribution(ctx, store, "default", "i-source", "i-target", "legacy-start")
	if err != nil {
		t.Fatal(err)
	}
	if len(batches) != 1 || len(batches[0].Items) != 0 {
		t.Fatalf("legacy empty-group batches=%+v", batches)
	}
	coordinator, err := NewMovementCoordinator(MovementCoordinatorConfig{Registry: store, Lifecycle: fakeLifecycle{closeVerified: true}, SourceStorageRoot: t.TempDir(), TargetStorageRoot: t.TempDir(), SourceInstance: "i-source", TargetInstance: "i-target"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := ExecuteShardBatch(ctx, store, coordinator, batches[0].BatchId)
	if err != nil {
		t.Fatal(err)
	}
	if result.Batch.State != core.ShardMovementBatchCommitted || result.Assignment.OwnerInstanceId != "i-target" || result.Assignment.Generation != 2 {
		t.Fatalf("legacy batch result=%+v assignment=%+v", result.Batch, result.Assignment)
	}
}
