package controlplane

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
)

func openRealLifecycle(t testing.TB, root string, dbid core.DatabaseId, shard uint32) (*sqlite.Manager, core.DatabaseLifecyclePort) {
	t.Helper()
	manager := sqlite.NewManager(sqlite.DefaultConfig(root))
	lease, err := manager.Acquire(context.Background(), sqlite.AcquireRequest{DatabaseID: dbid, ShardID: shard, Type: sqlite.LeaseOperation, OwnerEpoch: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lease.Database().Exec(context.Background(), "CREATE TABLE IF NOT EXISTS movement_real(value TEXT NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	if _, err := lease.Database().Exec(context.Background(), "INSERT INTO movement_real(value) VALUES (?)", "post-freeze-online-backup"); err != nil {
		t.Fatal(err)
	}
	if err := lease.Release(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = manager.Close(context.Background()) })
	return manager, sqlite.NewManagerLifecyclePort(manager)
}

func TestRealMovementOnlineBackupArtifactsStagedPublishAndQuarantine(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	sourceRoot, targetRoot := t.TempDir(), t.TempDir()
	dbid, shard := provisionSQLiteFile(t, sourceRoot)
	placement := createPlacement(t, store, dbid, "i-source", sourceRoot)
	_, lifecycle := openRealLifecycle(t, sourceRoot, dbid, shard)
	coordinator, err := NewMovementCoordinator(MovementCoordinatorConfig{Registry: store, Lifecycle: lifecycle, SourceStorageRoot: sourceRoot, TargetStorageRoot: targetRoot, SourceInstance: "i-source", TargetInstance: "i-target"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := coordinator.MoveDatabase(ctx, dbid, shard, core.MovementKindRebalance, nil)
	if err != nil {
		t.Fatal(err)
	}
	if result.Movement.SchemaFreezeId == nil || result.Movement.WriteFenceId == nil || result.Movement.PrefetchArtifactId == nil || result.Movement.FinalArtifactId == nil {
		t.Fatalf("missing durable movement evidence: %+v", result.Movement)
	}
	prefetch, err := store.GetArtifactRecord(ctx, *result.Movement.PrefetchArtifactId)
	if err != nil {
		t.Fatal(err)
	}
	final, err := store.GetArtifactRecord(ctx, *result.Movement.FinalArtifactId)
	if err != nil {
		t.Fatal(err)
	}
	if prefetch.Purpose != core.ArtifactPurposeMovementPrefetch || prefetch.Coverage != core.ArtifactCoveragePrefetchNonauthoritative || prefetch.State != core.ArtifactStateAvailable {
		t.Fatalf("prefetch artifact=%+v", prefetch)
	}
	if final.Purpose != core.ArtifactPurposeMovementFinal || final.Coverage != core.ArtifactCoverageCompletePostFreeze || final.State != core.ArtifactStateAvailable || final.ManifestSha256 == "" {
		t.Fatalf("final artifact=%+v", final)
	}
	transport := coordinator.cfg.Artifacts
	header, stream, err := transport.GetArtifact(ctx, final.Locator)
	if err != nil {
		t.Fatal(err)
	}
	_ = stream.Close()
	if header.Envelope != core.ArtifactEnvelopeTDBA1 || header.FormatVersion != core.TDBA1Version || header.Coverage != core.ArtifactCoverageCompletePostFreeze {
		t.Fatalf("tdba1 header=%+v", header)
	}
	targetPath, err := sqlite.CanonicalDatabasePath(targetRoot, shard, dbid)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(targetPath); err != nil {
		t.Fatalf("target canonical database missing: %v", err)
	}
	targetManager := sqlite.NewManager(sqlite.DefaultConfig(targetRoot))
	defer targetManager.Close(context.Background())
	lease, err := targetManager.Acquire(ctx, sqlite.AcquireRequest{DatabaseID: dbid, ShardID: shard, Type: sqlite.LeaseOperation, OwnerEpoch: result.Placement.OwnerEpoch})
	if err != nil {
		t.Fatal(err)
	}
	var value string
	if err := lease.Database().Query(ctx, "SELECT value FROM movement_real", nil, func(rows *sqlite.Rows) error {
		if !rows.Next() {
			return errors.New("movement_real row missing")
		}
		return rows.Scan(&value)
	}); err != nil {
		t.Fatal(err)
	}
	if value != "post-freeze-online-backup" {
		t.Fatalf("target content=%q", value)
	}
	_ = lease.Release()
	sourcePath, err := sqlite.CanonicalDatabasePath(sourceRoot, shard, dbid)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(sourcePath); !os.IsNotExist(err) {
		t.Fatalf("source canonical path still exists or stat failed: %v", err)
	}
	quarantineGlob := filepath.Join(sourceRoot, "sqlite", "quarantine", string(dbid), "*", string(dbid)+".db")
	matches, _ := filepath.Glob(quarantineGlob)
	if len(matches) == 0 {
		t.Fatalf("source quarantine fileset missing at %s", quarantineGlob)
	}
	if staging, ok := result.Movement.Evidence["targetStagingPath"].(string); ok {
		if _, err := os.Lstat(staging); !os.IsNotExist(err) {
			t.Fatalf("target staging remained after publish: %v", err)
		}
	} else {
		t.Fatalf("movement lacks target staging evidence: %+v", result.Movement.Evidence)
	}
	if placement.OwnerEpoch != 1 || result.Placement.OwnerEpoch != 2 {
		t.Fatalf("epoch before/after=%d/%d", placement.OwnerEpoch, result.Placement.OwnerEpoch)
	}
}

type commitFailRegistry struct{ *sqlite.EmbeddedStore }

func (r commitFailRegistry) CommitMovement(context.Context, core.MovementCommitRequest) (*core.MovementCommitResult, error) {
	return nil, errors.New("injected commit failure")
}

func TestRealMovementCommitFailureQuarantinesTargetStaging(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	sourceRoot, targetRoot := t.TempDir(), t.TempDir()
	dbid, shard := provisionSQLiteFile(t, sourceRoot)
	createPlacement(t, store, dbid, "i-source", sourceRoot)
	_, lifecycle := openRealLifecycle(t, sourceRoot, dbid, shard)
	coordinator, err := NewMovementCoordinator(MovementCoordinatorConfig{Registry: commitFailRegistry{store}, Lifecycle: lifecycle, SourceStorageRoot: sourceRoot, TargetStorageRoot: targetRoot, SourceInstance: "i-source", TargetInstance: "i-target"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coordinator.MoveDatabase(ctx, dbid, shard, core.MovementKindRebalance, nil); err == nil {
		t.Fatal("expected injected commit failure")
	} else if !strings.Contains(err.Error(), "injected commit failure") {
		t.Fatalf("movement failed before commit: %v", err)
	}
	targetPath, err := sqlite.CanonicalDatabasePath(targetRoot, shard, dbid)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(targetPath); !os.IsNotExist(err) {
		t.Fatalf("uncommitted target was published or stat failed: %v", err)
	}
	matches, _ := filepath.Glob(filepath.Join(targetRoot, "sqlite", "quarantine", "movement-staging", "failed-*", "*.db"))
	if len(matches) == 0 {
		t.Fatalf("staged target was not quarantined after commit failure")
	}
	sourcePath, _ := sqlite.CanonicalDatabasePath(sourceRoot, shard, dbid)
	if _, err := os.Stat(sourcePath); err != nil {
		t.Fatalf("authoritative source missing after pre-commit failure: %v", err)
	}
}

func TestRecoveryScannerPaginatesAllObligations(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	owner := core.InstanceId("i-scan")
	for i := 0; i < core.MaxPageLimit+7; i++ {
		dbid, err := core.NewSQLiteDatabaseId()
		if err != nil {
			t.Fatal(err)
		}
		now := time.Now().UTC().Truncate(time.Millisecond)
		_, err = store.CreatePlacement(ctx, core.PlacementRecord{DatabaseId: dbid, ShardId: i % 1024, OwnerInstanceId: owner, OwnerEpoch: 1, State: core.PlacementActive, DataReadiness: core.DataReadinessLocalReady, StorageUri: "file:///scan", UpdatedAt: now, RecordVersion: 1}, "scan:"+string(dbid))
		if err != nil {
			t.Fatal(err)
		}
	}
	report, err := ScanInstanceRecovery(ctx, store, owner)
	if err != nil {
		t.Fatal(err)
	}
	if len(report.OwnedPlacements) != core.MaxPageLimit+7 {
		t.Fatalf("paginated placements=%d want %d", len(report.OwnedPlacements), core.MaxPageLimit+7)
	}
}

func TestRedistributionPlannerScaleOutSkewAndDrain(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	ns := core.PlacementNamespace{NamespaceId: "default", VirtualShardCount: 1024, QueryPhysicalShardGroupSize: 8, HashAlgorithm: core.PlacementHashSHA256First8BEModV, HashVersion: 1, State: core.PlacementNamespaceActive, CreatedAt: time.Now().UTC().Truncate(time.Millisecond), RecordVersion: 1}
	if _, err := store.CreatePlacementNamespace(ctx, ns, "ns"); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	for _, id := range []core.InstanceId{"i-one", "i-two", "i-three"} {
		if _, err := store.RegisterInstance(ctx, core.InstanceRecord{InstanceId: id, IncarnationId: core.IncarnationId("inc-" + string(id)), State: core.InstanceActive, StorageAffinity: "file:///same", StartedAt: now, RecordVersion: 1}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 3; i++ {
		dbid, _ := core.NewSQLiteDatabaseId()
		if _, err := store.CreatePlacement(ctx, core.PlacementRecord{DatabaseId: dbid, ShardId: i, OwnerInstanceId: "i-one", OwnerEpoch: 1, State: core.PlacementActive, DataReadiness: core.DataReadinessLocalReady, StorageUri: "file:///x", UpdatedAt: now, RecordVersion: 1}, "p:"+string(dbid)); err != nil {
			t.Fatal(err)
		}
		if _, err := store.InitializeShardAssignment(ctx, core.ShardAssignment{NamespaceId: "default", ShardId: i, OwnerInstanceId: "i-one", Generation: 1, State: core.ShardAssignmentActive, UpdatedAt: now, RecordVersion: 1}, "a:"+string(rune(i))); err != nil {
			t.Fatal(err)
		}
	}
	controller, err := NewRedistributionController(RedistributionControllerConfig{Ownership: store, Instances: store})
	if err != nil {
		t.Fatal(err)
	}
	_, batches, err := controller.CreatePlan(ctx, RedistributionPlanInput{NamespaceID: "default", Reason: "scale-out"}, "plan-scale-out")
	if err != nil {
		t.Fatal(err)
	}
	if len(batches) != 2 {
		t.Fatalf("minimal scale-out batches=%+v", batches)
	}
	targets := map[core.InstanceId]int{}
	for _, batch := range batches {
		targets[batch.TargetInstanceId]++
	}
	if targets["i-two"] != 1 || targets["i-three"] != 1 || targets["i-one"] != 0 {
		t.Fatalf("scale-out targets=%v batches=%+v", targets, batches)
	}
	assignment, err := store.GetShardAssignment(ctx, "default", uint32(batches[0].FirstShardId))
	if err != nil {
		t.Fatal(err)
	}
	if assignment.State != core.ShardAssignmentRedistributing || assignment.TargetInstanceId == nil || *assignment.TargetInstanceId != batches[0].TargetInstanceId {
		t.Fatalf("assignment redistributing evidence=%+v", assignment)
	}

	store2 := testStore(t)
	if _, err := store2.CreatePlacementNamespace(ctx, ns, "ns"); err != nil {
		t.Fatal(err)
	}
	for _, id := range []core.InstanceId{"i-one", "i-two"} {
		if _, err := store2.RegisterInstance(ctx, core.InstanceRecord{InstanceId: id, IncarnationId: core.IncarnationId("inc-" + string(id)), State: core.InstanceActive, StorageAffinity: "file:///same", StartedAt: now, RecordVersion: 1}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2; i++ {
		dbid, _ := core.NewSQLiteDatabaseId()
		if _, err := store2.CreatePlacement(ctx, core.PlacementRecord{DatabaseId: dbid, ShardId: i, OwnerInstanceId: "i-one", OwnerEpoch: 1, State: core.PlacementActive, DataReadiness: core.DataReadinessLocalReady, StorageUri: "file:///x", UpdatedAt: now, RecordVersion: 1}, "p:"+string(dbid)); err != nil {
			t.Fatal(err)
		}
		if _, err := store2.InitializeShardAssignment(ctx, core.ShardAssignment{NamespaceId: "default", ShardId: i, OwnerInstanceId: "i-one", Generation: 1, State: core.ShardAssignmentActive, UpdatedAt: now, RecordVersion: 1}, "a:"+string(rune(i))); err != nil {
			t.Fatal(err)
		}
	}
	controller2, _ := NewRedistributionController(RedistributionControllerConfig{Ownership: store2, Instances: store2})
	_, drainBatches, err := controller2.CreatePlan(ctx, RedistributionPlanInput{NamespaceID: "default", Reason: "scale-in", DrainInstanceIds: []core.InstanceId{"i-one"}}, "plan-drain")
	if err != nil {
		t.Fatal(err)
	}
	if len(drainBatches) != 2 {
		t.Fatalf("drain must evacuate every unit, batches=%+v", drainBatches)
	}
	for _, batch := range drainBatches {
		if batch.TargetInstanceId != "i-two" || batch.SourceInstanceId != "i-one" {
			t.Fatalf("drain batch=%+v", batch)
		}
	}
}

func TestAbortMovementQuarantinesTargetStagingAfterNoCommitProof(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	targetRoot := t.TempDir()
	dbid, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	placement := createPlacement(t, store, dbid, "i-source")
	writeFence, _ := core.NewFenceId()
	schemaFreeze, _ := core.NewFenceId()
	mid, _ := core.NewUUIDv7()
	movementID := core.MovementId(mid)
	operationID, _ := core.NewOperationId()
	staging, err := sqlite.CanonicalStagingDatabasePath(targetRoot, "movement", operationID, dbid)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(staging), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(staging, []byte("uncommitted-staging"), 0o600); err != nil {
		t.Fatal(err)
	}
	movement := core.MovementRecord{MovementId: movementID, IdempotencyKey: "abort-real", DatabaseId: dbid, ShardId: 7, Kind: core.MovementKindRebalance, SourceInstanceId: "i-source", TargetInstanceId: "i-target", SourceOwnerEpoch: 1, SourceParticipation: core.SourceParticipationParticipatingSource, State: core.MovementQuiescing, WriteFenceId: &writeFence, SchemaFreezeId: &schemaFreeze, Evidence: core.JSONObject{"targetStagingPath": staging}, CreatedAt: time.Now().UTC().Truncate(time.Millisecond), UpdatedAt: time.Now().UTC().Truncate(time.Millisecond), RecordVersion: 1}
	if _, err := store.CreateMovement(ctx, movement, "abort-real"); err != nil {
		t.Fatal(err)
	}
	seq := int64(1)
	if _, err := store.CompareAndSwapPlacement(ctx, dbid, placement.RecordVersion, core.Transition{Evidence: core.JSONObject{"state": string(core.PlacementQuiesced), "targetInstanceId": "i-target", "activeMovementId": string(movementID), "writeFenceId": string(writeFence), "writeFenceSequence": seq, "schemaFreezeId": string(schemaFreeze)}}); err != nil {
		t.Fatal(err)
	}
	coordinator, err := NewMovementCoordinator(MovementCoordinatorConfig{Registry: store, Lifecycle: fakeLifecycle{closeVerified: true}, SourceStorageRoot: t.TempDir(), TargetStorageRoot: targetRoot, SourceInstance: "i-source", TargetInstance: "i-target"})
	if err != nil {
		t.Fatal(err)
	}
	aborted, err := coordinator.AbortMovement(ctx, movementID, "test abort")
	if err != nil {
		t.Fatal(err)
	}
	if aborted.Movement.State != core.MovementAborted {
		t.Fatalf("abort=%+v", aborted)
	}
	if _, err := os.Lstat(staging); !os.IsNotExist(err) {
		t.Fatalf("abort staging still exists or stat failed: %v", err)
	}
	matches, _ := filepath.Glob(filepath.Join(targetRoot, "sqlite", "quarantine", "movement-staging", "abort-"+string(movementID), "*.db"))
	if len(matches) != 1 {
		t.Fatalf("abort staging quarantine matches=%v", matches)
	}
	after, err := store.ResolvePlacement(ctx, dbid)
	if err != nil {
		t.Fatal(err)
	}
	if after.WriteFenceId != nil || after.SchemaFreezeId != nil || after.OwnerInstanceId != "i-source" {
		t.Fatalf("placement after abort=%+v", after)
	}
}

func TestRealMovementMissingOwnerHandleBlocksQuiescence(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	sourceRoot, targetRoot := t.TempDir(), t.TempDir()
	dbid, shard := provisionSQLiteFile(t, sourceRoot)
	createPlacement(t, store, dbid, "i-source", sourceRoot)
	manager := sqlite.NewManager(sqlite.DefaultConfig(sourceRoot))
	defer manager.Close(context.Background())
	coordinator, err := NewMovementCoordinator(MovementCoordinatorConfig{Registry: store, Lifecycle: sqlite.NewManagerLifecyclePort(manager), SourceStorageRoot: sourceRoot, TargetStorageRoot: targetRoot, SourceInstance: "i-source", TargetInstance: "i-target"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = coordinator.MoveDatabase(ctx, dbid, shard, core.MovementKindRebalance, nil)
	if !core.IsCode(err, core.ErrorCodeMovementBlocked) {
		t.Fatalf("missing owner err=%v", err)
	}
	movements, recoverErr := RecoverIncompleteMovements(ctx, store)
	if recoverErr != nil || len(movements) != 1 || movements[0].State != core.MovementQuiescing {
		t.Fatalf("recovery=%+v err=%v", movements, recoverErr)
	}
	after, err := store.ResolvePlacement(ctx, dbid)
	if err != nil {
		t.Fatal(err)
	}
	if after.WriteFenceId == nil || after.OwnerInstanceId != "i-source" {
		t.Fatalf("missing-owner source was not left fenced/authoritative: %+v", after)
	}
}

func warmMovementDatabase(t *testing.T, manager *sqlite.Manager, dbid core.DatabaseId, shard uint32, value string) {
	t.Helper()
	lease, err := manager.Acquire(context.Background(), sqlite.AcquireRequest{DatabaseID: dbid, ShardID: shard, Type: sqlite.LeaseOperation, OwnerEpoch: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lease.Database().Exec(context.Background(), "CREATE TABLE IF NOT EXISTS movement_real(value TEXT NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	if _, err := lease.Database().Exec(context.Background(), "INSERT INTO movement_real(value) VALUES (?)", value); err != nil {
		t.Fatal(err)
	}
	if err := lease.Release(); err != nil {
		t.Fatal(err)
	}
}

func readMovementDatabaseValue(t *testing.T, root string, dbid core.DatabaseId, shard uint32, ownerEpoch int64) string {
	t.Helper()
	manager := sqlite.NewManager(sqlite.DefaultConfig(root))
	defer manager.Close(context.Background())
	lease, err := manager.Acquire(context.Background(), sqlite.AcquireRequest{DatabaseID: dbid, ShardID: shard, Type: sqlite.LeaseOperation, OwnerEpoch: ownerEpoch})
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()
	var value string
	if err := lease.Database().Query(context.Background(), "SELECT value FROM movement_real", nil, func(rows *sqlite.Rows) error {
		if !rows.Next() {
			return errors.New("movement_real row missing")
		}
		return rows.Scan(&value)
	}); err != nil {
		t.Fatal(err)
	}
	return value
}

func TestRedistributionExecutePlanMultiTargetMovesBytesToCorrectInstances(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	ns := core.PlacementNamespace{NamespaceId: "default", VirtualShardCount: 1024, QueryPhysicalShardGroupSize: 8, HashAlgorithm: core.PlacementHashSHA256First8BEModV, HashVersion: 1, State: core.PlacementNamespaceActive, CreatedAt: now, RecordVersion: 1}
	if _, err := store.CreatePlacementNamespace(ctx, ns, "ns-multi-target-exec"); err != nil {
		t.Fatal(err)
	}
	sourceRoot := t.TempDir()
	targetRoots := map[core.InstanceId]string{"i-two": t.TempDir(), "i-three": t.TempDir()}
	for _, id := range []core.InstanceId{"i-one", "i-two", "i-three"} {
		root := sourceRoot
		if targetRoot, ok := targetRoots[id]; ok {
			root = targetRoot
		}
		if _, err := store.RegisterInstance(ctx, core.InstanceRecord{InstanceId: id, IncarnationId: core.IncarnationId("inc-" + string(id)), State: core.InstanceActive, StorageAffinity: "file://" + root, StartedAt: now, RecordVersion: 1}); err != nil {
			t.Fatal(err)
		}
	}
	manager := sqlite.NewManager(sqlite.DefaultConfig(sourceRoot))
	defer manager.Close(context.Background())
	databases := make([]core.DatabaseId, 0, 3)
	values := make(map[core.DatabaseId]string)
	for i := 0; i < 3; i++ {
		shard := uint32(i)
		dbid, _ := provisionSQLiteFileAtShard(t, sourceRoot, shard)
		value := "multi-target-" + string(dbid)
		warmMovementDatabase(t, manager, dbid, shard, value)
		databases = append(databases, dbid)
		values[dbid] = value
		if _, err := store.CreatePlacement(ctx, core.PlacementRecord{DatabaseId: dbid, ShardId: i, OwnerInstanceId: "i-one", OwnerEpoch: 1, State: core.PlacementActive, DataReadiness: core.DataReadinessLocalReady, StorageUri: placementFileURI(t, sourceRoot, shard, dbid), UpdatedAt: now, RecordVersion: 1}, "multi-p:"+string(dbid)); err != nil {
			t.Fatal(err)
		}
		if _, err := store.InitializeShardAssignment(ctx, core.ShardAssignment{NamespaceId: "default", ShardId: i, OwnerInstanceId: "i-one", Generation: 1, State: core.ShardAssignmentActive, UpdatedAt: now, RecordVersion: 1}, "multi-a:"+string(rune(i))); err != nil {
			t.Fatal(err)
		}
	}
	baseCoordinator, err := NewMovementCoordinator(MovementCoordinatorConfig{Registry: store, Lifecycle: sqlite.NewManagerLifecyclePort(manager), SourceStorageRoot: sourceRoot, TargetStorageRoot: targetRoots["i-two"], SourceInstance: "i-one", TargetInstance: "i-two"})
	if err != nil {
		t.Fatal(err)
	}
	factory := func(target core.InstanceId) (*MovementCoordinator, error) {
		root, ok := targetRoots[target]
		if !ok {
			return nil, core.NewError(core.ErrorCodeMovementBlocked, "test.factory", "unknown target", false)
		}
		return NewMovementCoordinator(MovementCoordinatorConfig{Registry: store, Lifecycle: sqlite.NewManagerLifecyclePort(manager), SourceStorageRoot: sourceRoot, TargetStorageRoot: root, SourceInstance: "i-one", TargetInstance: target, TargetStorageRoots: targetRoots})
	}
	controller, err := NewRedistributionController(RedistributionControllerConfig{Ownership: store, Instances: store, Coordinator: baseCoordinator, CoordinatorForTarget: factory})
	if err != nil {
		t.Fatal(err)
	}
	plan, batches, err := controller.CreatePlan(ctx, RedistributionPlanInput{NamespaceID: "default", Reason: "multi-target-scale-out"}, "plan-multi-target-exec")
	if err != nil {
		t.Fatal(err)
	}
	if len(batches) != 2 {
		t.Fatalf("scale-out execution batches=%+v", batches)
	}
	if _, err := controller.ExecutePlan(ctx, plan.PlanId); err != nil {
		t.Fatal(err)
	}
	moved := make(map[core.DatabaseId]core.InstanceId)
	targetsUsed := make(map[core.InstanceId]bool)
	for _, created := range batches {
		batch, err := store.GetShardMovementBatch(ctx, created.BatchId)
		if err != nil {
			t.Fatal(err)
		}
		if batch.State != core.ShardMovementBatchCommitted {
			t.Fatalf("batch state=%+v", batch)
		}
		if len(batch.Items) != 1 || batch.Items[0].MovementId == nil {
			t.Fatalf("batch items=%+v", batch.Items)
		}
		item := batch.Items[0]
		moved[item.DatabaseId] = batch.TargetInstanceId
		targetsUsed[batch.TargetInstanceId] = true
		movement, err := store.GetMovement(ctx, *item.MovementId)
		if err != nil {
			t.Fatal(err)
		}
		if movement.TargetInstanceId != batch.TargetInstanceId || movement.BatchId == nil || *movement.BatchId != batch.BatchId || movement.State != core.MovementCompleted {
			t.Fatalf("movement target/batch lineage=%+v", movement)
		}
		shard := uint32(batch.FirstShardId)
		targetPath, err := sqlite.CanonicalDatabasePath(targetRoots[batch.TargetInstanceId], shard, item.DatabaseId)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(targetPath); err != nil {
			t.Fatalf("target bytes missing on %s at %s: %v", batch.TargetInstanceId, targetPath, err)
		}
		if got := readMovementDatabaseValue(t, targetRoots[batch.TargetInstanceId], item.DatabaseId, shard, 2); got != values[item.DatabaseId] {
			t.Fatalf("target value on %s=%q want %q", batch.TargetInstanceId, got, values[item.DatabaseId])
		}
		sourcePath, err := sqlite.CanonicalDatabasePath(sourceRoot, shard, item.DatabaseId)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := os.Lstat(sourcePath); !os.IsNotExist(err) {
			t.Fatalf("moved source still exists at %s: %v", sourcePath, err)
		}
		assignment, err := store.GetShardAssignment(ctx, "default", shard)
		if err != nil {
			t.Fatal(err)
		}
		if assignment.OwnerInstanceId != batch.TargetInstanceId || assignment.Generation != 2 {
			t.Fatalf("assignment after multi-target commit=%+v", assignment)
		}
	}
	if !targetsUsed["i-two"] || !targetsUsed["i-three"] || len(targetsUsed) != 2 {
		t.Fatalf("movements did not land on both scale-out targets: %v", targetsUsed)
	}
	for _, dbid := range databases {
		if _, ok := moved[dbid]; !ok {
			if _, err := os.Stat(filepath.Join(sourceRoot, "sqlite", "shards")); err != nil {
				t.Fatalf("source root missing: %v", err)
			}
		}
	}
}

type crashAfterCommitRegistry struct{ *sqlite.EmbeddedStore }

func (r crashAfterCommitRegistry) CommitMovement(ctx context.Context, req core.MovementCommitRequest) (*core.MovementCommitResult, error) {
	result, err := r.EmbeddedStore.CommitMovement(ctx, req)
	if err != nil {
		return nil, err
	}
	_ = result
	return nil, errors.New("simulated process crash after durable movement commit")
}

func TestRealMovementCrashAfterCommitRecoversPublicationAndQuarantine(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	sourceRoot, targetRoot := t.TempDir(), t.TempDir()
	dbid, shard := provisionSQLiteFile(t, sourceRoot)
	createPlacement(t, store, dbid, "i-source", sourceRoot)
	_, lifecycle := openRealLifecycle(t, sourceRoot, dbid, shard)
	crashing, err := NewMovementCoordinator(MovementCoordinatorConfig{Registry: crashAfterCommitRegistry{store}, Lifecycle: lifecycle, SourceStorageRoot: sourceRoot, TargetStorageRoot: targetRoot, SourceInstance: "i-source", TargetInstance: "i-target"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := crashing.MoveDatabase(ctx, dbid, shard, core.MovementKindRebalance, nil); err == nil || !strings.Contains(err.Error(), "simulated process crash") {
		t.Fatalf("crash injection err=%v", err)
	}
	page, err := store.ListMovements(ctx, core.MovementFilter{DatabaseId: &dbid}, core.PageRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 {
		t.Fatalf("movements=%+v", page.Items)
	}
	movement := page.Items[0]
	if movement.State != core.MovementCompleted {
		t.Fatalf("movement after simulated crash=%+v", movement)
	}
	if done, _ := movement.Evidence["targetActivationComplete"].(bool); done {
		t.Fatalf("post-commit activation unexpectedly complete: %+v", movement.Evidence)
	}
	targetPath, err := sqlite.CanonicalDatabasePath(targetRoot, shard, dbid)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(targetPath); !os.IsNotExist(err) {
		t.Fatalf("target published despite simulated crash before post-commit activation: %v", err)
	}
	sourcePath, err := sqlite.CanonicalDatabasePath(sourceRoot, shard, dbid)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(sourcePath); err != nil {
		t.Fatalf("source missing before post-commit recovery: %v", err)
	}
	staging := movement.Evidence["targetStagingPath"].(string)
	if _, err := os.Stat(staging); err != nil {
		t.Fatalf("verified target staging missing before recovery: %v", err)
	}

	recovery, err := NewMovementCoordinator(MovementCoordinatorConfig{Registry: store, Lifecycle: lifecycle, SourceStorageRoot: sourceRoot, TargetStorageRoot: targetRoot, SourceInstance: "i-source", TargetInstance: "i-target"})
	if err != nil {
		t.Fatal(err)
	}
	recovered, err := RecoverIncompleteMovements(ctx, store, recovery)
	if err != nil {
		t.Fatal(err)
	}
	if len(recovered) != 1 || recovered[0].MovementId != movement.MovementId {
		t.Fatalf("recovered movements=%+v", recovered)
	}
	if done, _ := recovered[0].Evidence["targetActivationComplete"].(bool); !done {
		t.Fatalf("recovery did not durably mark target activation complete: %+v", recovered[0].Evidence)
	}
	if published, _ := recovered[0].Evidence["targetPublicationComplete"].(bool); !published {
		t.Fatalf("recovery lacks publication evidence: %+v", recovered[0].Evidence)
	}
	if quarantined, _ := recovered[0].Evidence["sourceQuarantineComplete"].(bool); !quarantined {
		t.Fatalf("recovery lacks source quarantine evidence: %+v", recovered[0].Evidence)
	}
	if _, err := os.Stat(targetPath); err != nil {
		t.Fatalf("target missing after recovery: %v", err)
	}
	if got := readMovementDatabaseValue(t, targetRoot, dbid, shard, 2); got != "post-freeze-online-backup" {
		t.Fatalf("recovered target value=%q", got)
	}
	if _, err := os.Lstat(sourcePath); !os.IsNotExist(err) {
		t.Fatalf("source still exists after recovery quarantine: %v", err)
	}
	if _, err := os.Lstat(staging); !os.IsNotExist(err) {
		t.Fatalf("staging still exists after recovery publication: %v", err)
	}
	// Re-running both the narrow recovery entry point and the scanner is a no-op
	// once durable cleanup evidence exists.
	if _, err := recovery.RecoverPostCommit(ctx, movement.MovementId); err != nil {
		t.Fatal(err)
	}
	again, err := RecoverIncompleteMovements(ctx, store, recovery)
	if err != nil {
		t.Fatal(err)
	}
	if len(again) != 0 {
		t.Fatalf("post-commit recovery was not idempotent: %+v", again)
	}
}

func TestSchemaReconciliationBarrierBlocksPrefetchAndResumePreservesSchemaFreeze(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	sourceRoot, targetRoot := t.TempDir(), t.TempDir()
	dbid, shard := provisionSQLiteFile(t, sourceRoot)
	createPlacement(t, store, dbid, "i-source", sourceRoot)
	_, lifecycle := openRealLifecycle(t, sourceRoot, dbid, shard)
	coordinator, err := NewMovementCoordinator(MovementCoordinatorConfig{Registry: store, Lifecycle: lifecycle, SourceStorageRoot: sourceRoot, TargetStorageRoot: targetRoot, SourceInstance: "i-source", TargetInstance: "i-target"})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	unitID := core.SchemaUnitId("sqlite-db/" + string(dbid))
	unit := core.SchemaUnitRecord{SchemaUnitId: unitID, Engine: core.EngineSQLite, Scope: core.SchemaUnitScopeSQLiteDatabase, DatabaseId: &dbid, TargetSchemaVersion: 1, MinimumToleratedSchemaVersion: 0, State: core.SchemaUnitReconciling, UpdatedAt: now, RecordVersion: 1}
	if _, err := store.PutSchemaUnit(ctx, unit); err != nil {
		t.Fatal(err)
	}
	if _, err := coordinator.MoveDatabase(ctx, dbid, shard, core.MovementKindRebalance, nil); !core.IsCode(err, core.ErrorCodeMovementBlocked) {
		t.Fatalf("active reconciliation err=%v", err)
	}
	page, err := store.ListMovements(ctx, core.MovementFilter{DatabaseId: &dbid}, core.PageRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 {
		t.Fatalf("movements after barrier=%+v", page.Items)
	}
	blockedMovement := page.Items[0]
	if blockedMovement.SchemaFreezeId != nil || blockedMovement.PrefetchArtifactId != nil || blockedMovement.State != core.MovementInitiated {
		t.Fatalf("barrier did not block before durable freeze/prefetch: %+v", blockedMovement)
	}

	// Once reconciliation is current the same movement can resume; no new movement
	// identity or ownership lineage is created.
	unit.State = core.SchemaUnitCurrent
	unit.RecordVersion++
	unit.UpdatedAt = time.Now().UTC().Truncate(time.Millisecond)
	if _, err := store.PutSchemaUnit(ctx, unit); err != nil {
		t.Fatal(err)
	}
	resumed, err := coordinator.ResumeMovement(ctx, blockedMovement.MovementId)
	if err != nil {
		t.Fatal(err)
	}
	if resumed.Movement.MovementId != blockedMovement.MovementId || resumed.Movement.State != core.MovementCompleted || resumed.Movement.SchemaFreezeId == nil {
		t.Fatalf("resume after reconciliation=%+v", resumed.Movement)
	}

	// A retry/resume of an in-flight movement must preserve the freeze identity
	// already durably installed, rather than minting a replacement lineage.
	store2 := testStore(t)
	sourceRoot2, targetRoot2 := t.TempDir(), t.TempDir()
	dbid2, shard2 := provisionSQLiteFile(t, sourceRoot2)
	createPlacement(t, store2, dbid2, "i-source", sourceRoot2)
	_, lifecycle2 := openRealLifecycle(t, sourceRoot2, dbid2, shard2)
	coordinator2, err := NewMovementCoordinator(MovementCoordinatorConfig{Registry: store2, Lifecycle: lifecycle2, SourceStorageRoot: sourceRoot2, TargetStorageRoot: targetRoot2, SourceInstance: "i-source", TargetInstance: "i-target"})
	if err != nil {
		t.Fatal(err)
	}
	movementID := core.MovementId(newUUID(t))
	started, err := store2.StartMovement(ctx, core.MovementRecord{MovementId: movementID, IdempotencyKey: "schema-freeze-resume", DatabaseId: dbid2, ShardId: int(shard2), Kind: core.MovementKindRebalance, SourceInstanceId: "i-source", TargetInstanceId: "i-target", SourceOwnerEpoch: 1, SourceParticipation: core.SourceParticipationParticipatingSource, State: core.MovementInitiated})
	if err != nil {
		t.Fatal(err)
	}
	freezeID, err := core.NewFenceId()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store2.FreezeMovementSchema(ctx, movementID, started.RecordVersion, freezeID); err != nil {
		t.Fatal(err)
	}
	retried, err := coordinator2.RetryMovement(ctx, movementID)
	if err != nil {
		t.Fatal(err)
	}
	if retried.Movement.SchemaFreezeId == nil || *retried.Movement.SchemaFreezeId != freezeID {
		t.Fatalf("retry replaced durable schema freeze: got=%v want=%s movement=%+v", retried.Movement.SchemaFreezeId, freezeID, retried.Movement)
	}
}

func TestSchemaReconciliationBarrierFailsClosedOnRegistryError(t *testing.T) {
	ctx := context.Background()
	registryPath := filepath.Join(t.TempDir(), "registry.db")
	store, err := sqlite.OpenLocalRegistry(ctx, sqlite.LocalRegistryConfig{Path: registryPath, SelfInstanceID: "i-local", SelfIncarnation: "inc-local"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close(context.Background()) })
	barrier, err := NewDirectorySchemaReconciliationBarrier(store)
	if err != nil {
		t.Fatal(err)
	}
	databaseID, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	if err := barrier.AssertNoActiveReconciliation(ctx, databaseID); err != nil {
		t.Fatalf("genuine schema-unit absence must remain quiescent: %v", err)
	}
	raw, err := sql.Open(sqlite.DriverName, registryPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.ExecContext(ctx, "DROP TABLE schema_units"); err != nil {
		_ = raw.Close()
		t.Fatal(err)
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}
	err = barrier.AssertNoActiveReconciliation(ctx, databaseID)
	if err == nil {
		t.Fatal("missing schema_units table failed open and reported no active reconciliation")
	}
	if core.IsRecordNotFound(err) {
		t.Fatalf("registry schema/driver error was conflated with genuine not-found: %v", err)
	}
	if !core.IsCode(err, core.ErrorCodeMigrationFailed) {
		t.Fatalf("expected the sqlite driver/schema error that previously failed open, got: %v", err)
	}
}

func TestMovementUsesPlacementStorageURIAndPreservesRelativeDatabasePath(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	sourceRoot, targetRoot := t.TempDir(), t.TempDir()
	if resolved, err := filepath.EvalSymlinks(sourceRoot); err == nil {
		sourceRoot = resolved
	}
	if resolved, err := filepath.EvalSymlinks(targetRoot); err == nil {
		targetRoot = resolved
	}
	dbid, shard := provisionSQLiteFile(t, sourceRoot)
	canonicalSource, err := sqlite.CanonicalDatabasePath(sourceRoot, shard, dbid)
	if err != nil {
		t.Fatal(err)
	}
	customRelative := filepath.Join("tenant-data", "nested", string(dbid)+".db")
	customSource := filepath.Join(sourceRoot, customRelative)
	if err := os.MkdirAll(filepath.Dir(customSource), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(canonicalSource, customSource); err != nil {
		t.Fatal(err)
	}
	createPlacement(t, store, dbid, "i-source", sourceRoot)
	placementRecord, err := store.ResolvePlacement(ctx, dbid)
	if err != nil {
		t.Fatal(err)
	}
	customURI := "file://" + customSource
	if _, err := store.CompareAndSwapPlacement(ctx, dbid, placementRecord.RecordVersion, core.Transition{Evidence: core.JSONObject{"storageUri": customURI}}); err != nil {
		t.Fatal(err)
	}
	coordinator, err := NewMovementCoordinator(MovementCoordinatorConfig{Registry: store, Lifecycle: fakeLifecycle{closeVerified: true}, SourceStorageRoot: sourceRoot, TargetStorageRoot: targetRoot, SourceInstance: "i-source", TargetInstance: "i-target"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := coordinator.MoveDatabase(ctx, dbid, shard, core.MovementKindRebalance, nil)
	if err != nil {
		t.Fatal(err)
	}
	customTarget := filepath.Join(targetRoot, customRelative)
	if _, err := os.Stat(customTarget); err != nil {
		t.Fatalf("target did not preserve storageUri-relative path %s: %v", customTarget, err)
	}
	canonicalTarget, err := sqlite.CanonicalDatabasePath(targetRoot, shard, dbid)
	if err != nil {
		t.Fatal(err)
	}
	if filepath.Clean(canonicalTarget) != filepath.Clean(customTarget) {
		if _, err := os.Lstat(canonicalTarget); !os.IsNotExist(err) {
			t.Fatalf("movement ignored storageUri and used canonical target %s: %v", canonicalTarget, err)
		}
	}
	if got := evidenceString(result.Movement.Evidence, "targetDatabasePath"); got != filepath.Clean(customTarget) {
		t.Fatalf("target path evidence=%q want %q", got, customTarget)
	}
	if got := evidenceString(result.Movement.Evidence, "sourceDatabasePath"); got != filepath.Clean(customSource) {
		t.Fatalf("source path evidence=%q want %q", got, customSource)
	}
	if _, err := os.Lstat(customSource); !os.IsNotExist(err) {
		t.Fatalf("custom source remains after post-commit quarantine: %v", err)
	}
}
