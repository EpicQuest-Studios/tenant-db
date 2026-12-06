package controlplane

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
)

func openRealLifecycle(t *testing.T, root string, dbid core.DatabaseId, shard uint32) (*sqlite.Manager, core.DatabaseLifecyclePort) {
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
	placement := createPlacement(t, store, dbid, "i-source")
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
	createPlacement(t, store, dbid, "i-source")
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
	createPlacement(t, store, dbid, "i-source")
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
