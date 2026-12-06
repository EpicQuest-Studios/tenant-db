package controlplane

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/ownership"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
)

func phase6RunLifecycleCrashProbe(t *testing.T, point string, operation func() error) error {
	t.Helper()
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	restore := core.SetCrashFaultHook(func(candidate string) error {
		if candidate != point {
			return nil
		}
		once.Do(func() { close(entered) })
		<-release
		return &core.CrashFault{Point: candidate}
	})
	done := make(chan error, 1)
	go func() { done <- operation() }()
	<-entered
	close(release)
	err := <-done
	restore()
	if !core.IsCrashFault(err) {
		t.Fatalf("operation at %s did not surface controlled crash fault: %v", point, err)
	}
	return err
}

func TestPhase6LifecycleCrashFaultRecoveryDrills(t *testing.T) {
	ctx := context.Background()

	t.Run("archive checkpoint crash replays without duplicate artifact", func(t *testing.T) {
		standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		defer standalone.Close(context.Background())
		provisioned := provisionPhase2Tenant(t, standalone, "tenant-p6-archive-crash")
		var firstErr error
		phase6RunLifecycleCrashProbe(t, "controlplane.lifecycle.checkpoint.after.artifactCataloged", func() error {
			_, firstErr = standalone.ArchiveTenant(ctx, provisioned.Tenant.TenantKey, ArchiveOptions{Compression: core.ArtifactCompressionNone}, "p6-archive-crash")
			return firstErr
		})
		operation, err := standalone.findLifecycleOperationByIdempotency(ctx, provisioned.Tenant.TenantKey, core.LifecycleOperationArchive, "p6-archive-crash")
		if err != nil {
			t.Fatal(err)
		}
		if operation.State == core.LifecycleOperationFailed || operation.State == core.LifecycleOperationCompleted {
			t.Fatalf("crash fault was incorrectly persisted as terminal lifecycle evidence: %+v", operation)
		}
		recovered, err := standalone.ArchiveTenant(ctx, provisioned.Tenant.TenantKey, ArchiveOptions{Compression: core.ArtifactCompressionNone}, "p6-archive-crash")
		if err != nil {
			t.Fatalf("archive recovery retry: %v", err)
		}
		if recovered.Tenant.State != core.TenantArchived || recovered.Operation.State != core.LifecycleOperationCompleted {
			t.Fatalf("archive recovery incomplete: %+v %+v", recovered.Tenant, recovered.Operation)
		}
		again, err := standalone.ArchiveTenant(ctx, provisioned.Tenant.TenantKey, ArchiveOptions{Compression: core.ArtifactCompressionNone}, "p6-archive-crash")
		if err != nil {
			t.Fatal(err)
		}
		if again.Artifact.ArtifactId != recovered.Artifact.ArtifactId {
			t.Fatalf("recovery duplicated artifact: first=%s replay=%s", recovered.Artifact.ArtifactId, again.Artifact.ArtifactId)
		}
	})

	t.Run("delete pre-quarantine crash resumes from durable operation", func(t *testing.T) {
		standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		defer standalone.Close(context.Background())
		provisioned := provisionPhase2Tenant(t, standalone, "tenant-p6-delete-crash")
		var firstErr error
		phase6RunLifecycleCrashProbe(t, "controlplane.delete.preQuarantine", func() error {
			_, firstErr = standalone.DeleteTenantWithOptions(ctx, provisioned.Tenant.TenantKey, DeleteOptions{Reason: "p6-delete-crash"}, "p6-delete-crash")
			return firstErr
		})
		recovered, err := standalone.DeleteTenantWithOptions(ctx, provisioned.Tenant.TenantKey, DeleteOptions{Reason: "p6-delete-crash"}, "p6-delete-crash")
		if err != nil {
			t.Fatalf("delete recovery retry: %v", err)
		}
		if recovered.Tenant.State != core.TenantDeleted || recovered.Operation.State != core.LifecycleOperationCompleted {
			t.Fatalf("delete recovery incomplete: %+v %+v", recovered.Tenant, recovered.Operation)
		}
	})
}

type phase6CommitBarrierRegistry struct {
	*sqlite.EmbeddedStore
	afterCommit bool
	entered     chan struct{}
	release     chan struct{}
	once        sync.Once
}

func (r *phase6CommitBarrierRegistry) CommitMovement(ctx context.Context, req core.MovementCommitRequest) (*core.MovementCommitResult, error) {
	if !r.afterCommit {
		r.once.Do(func() { close(r.entered) })
		<-r.release
		return r.EmbeddedStore.CommitMovement(ctx, req)
	}
	result, err := r.EmbeddedStore.CommitMovement(ctx, req)
	if err == nil {
		r.once.Do(func() { close(r.entered) })
		<-r.release
		return result, &core.CrashFault{Point: "phase6.movement.afterCommit"}
	}
	return result, err
}

func phase6MovementDrillFixture(t *testing.T) (*sqlite.EmbeddedStore, string, string, core.DatabaseId, uint32, *sqlite.Manager, core.DatabaseLifecyclePort) {
	t.Helper()
	store := testStore(t)
	sourceRoot, targetRoot := t.TempDir(), t.TempDir()
	dbid, shard := provisionSQLiteFile(t, sourceRoot)
	createPlacement(t, store, dbid, "i-source", sourceRoot)
	manager, lifecycle := openRealLifecycle(t, sourceRoot, dbid, shard)
	return store, sourceRoot, targetRoot, dbid, shard, manager, lifecycle
}

func TestPhase6MovementPostCommitCrashRecoveryDrill(t *testing.T) {
	ctx := context.Background()
	base, sourceRoot, targetRoot, dbid, shard, manager, lifecycle := phase6MovementDrillFixture(t)
	registry := &phase6CommitBarrierRegistry{EmbeddedStore: base, afterCommit: true, entered: make(chan struct{}), release: make(chan struct{})}
	coordinator, err := NewMovementCoordinator(MovementCoordinatorConfig{Registry: registry, Lifecycle: lifecycle, SourceStorageRoot: sourceRoot, TargetStorageRoot: targetRoot, SourceInstance: "i-source", TargetInstance: "i-target"})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := coordinator.MoveDatabase(ctx, dbid, shard, core.MovementKindRebalance, nil)
		done <- err
	}()
	<-registry.entered
	placement, err := base.GetPlacement(ctx, dbid)
	if err != nil {
		t.Fatal(err)
	}
	if placement.OwnerInstanceId != "i-target" || placement.OwnerEpoch != 2 {
		t.Fatalf("commit barrier did not prove durable target ownership before activation: %+v", placement)
	}
	close(registry.release)
	if err := <-done; !core.IsCrashFault(err) {
		t.Fatalf("post-commit crash probe error=%v", err)
	}
	recoveryCoordinator, err := NewMovementCoordinator(MovementCoordinatorConfig{Registry: base, Lifecycle: lifecycle, SourceStorageRoot: sourceRoot, TargetStorageRoot: targetRoot, SourceInstance: "i-source", TargetInstance: "i-target"})
	if err != nil {
		t.Fatal(err)
	}
	movements, err := RecoverIncompleteMovements(ctx, base, recoveryCoordinator)
	if err != nil {
		t.Fatal(err)
	}
	if len(movements) != 1 || movements[0].Evidence["targetActivationComplete"] != true || movements[0].Evidence["sourceQuarantineComplete"] != true {
		t.Fatalf("post-commit recovery evidence=%+v", movements)
	}
	targetPath, err := sqlite.CanonicalDatabasePath(targetRoot, shard, dbid)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(targetPath); err != nil {
		t.Fatalf("target canonical database missing after recovery: %v", err)
	}
	sourcePath, err := sqlite.CanonicalDatabasePath(sourceRoot, shard, dbid)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(sourcePath); !os.IsNotExist(err) {
		t.Fatalf("source canonical database remains after post-commit recovery: %v", err)
	}
	_ = manager.Close(ctx)
}

func TestPhase6MovementAbortCommitRaceDrill(t *testing.T) {
	ctx := context.Background()
	base, sourceRoot, targetRoot, dbid, shard, manager, lifecycle := phase6MovementDrillFixture(t)
	registry := &phase6CommitBarrierRegistry{EmbeddedStore: base, entered: make(chan struct{}), release: make(chan struct{})}
	coordinator, err := NewMovementCoordinator(MovementCoordinatorConfig{Registry: registry, Lifecycle: lifecycle, SourceStorageRoot: sourceRoot, TargetStorageRoot: targetRoot, SourceInstance: "i-source", TargetInstance: "i-target"})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := coordinator.MoveDatabase(ctx, dbid, shard, core.MovementKindRebalance, nil)
		done <- err
	}()
	<-registry.entered
	movementPage, err := base.ListMovements(ctx, core.MovementFilter{}, core.PageRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(movementPage.Items) != 1 {
		t.Fatalf("movement rows=%d", len(movementPage.Items))
	}
	movementID := movementPage.Items[0].MovementId
	abortCoordinator, err := NewMovementCoordinator(MovementCoordinatorConfig{Registry: base, Lifecycle: lifecycle, SourceStorageRoot: sourceRoot, TargetStorageRoot: targetRoot, SourceInstance: "i-source", TargetInstance: "i-target"})
	if err != nil {
		t.Fatal(err)
	}
	aborted, err := abortCoordinator.AbortMovement(ctx, movementID, "p6-abort-before-commit")
	if err != nil {
		t.Fatalf("abort while commit was deterministically blocked: %v", err)
	}
	close(registry.release)
	if err := <-done; err == nil {
		t.Fatal("commit unexpectedly succeeded after no-commit-proof abort")
	}
	movement, err := base.GetMovement(ctx, movementID)
	if err != nil {
		t.Fatal(err)
	}
	placement, err := base.GetPlacement(ctx, dbid)
	if err != nil {
		t.Fatal(err)
	}
	if !aborted.AlreadyAborted && movement.State != core.MovementAborted {
		t.Fatalf("movement did not abort atomically: %+v %+v", aborted, movement)
	}
	if movement.State != core.MovementAborted || placement.OwnerInstanceId != "i-source" || placement.OwnerEpoch != 1 || placement.WriteFenceId != nil {
		t.Fatalf("abort no-commit proof/fence release incorrect: movement=%+v placement=%+v", movement, placement)
	}
	targetPath, err := sqlite.CanonicalDatabasePath(targetRoot, shard, dbid)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(targetPath); !os.IsNotExist(err) {
		t.Fatalf("aborted movement published target: %v", err)
	}
	sourcePath, err := sqlite.CanonicalDatabasePath(sourceRoot, shard, dbid)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(sourcePath); err != nil {
		t.Fatalf("authoritative source missing after abort: %v", err)
	}
	_ = manager.Close(ctx)
}

func TestPhase6FailoverPostCommitActivationCrashAndPartitionDrill(t *testing.T) {
	ctx := context.Background()

	t.Run("post-commit activation crash recovers idempotently", func(t *testing.T) {
		base := testStore(t)
		registerSameStorageInstances(t, base)
		databaseID, err := core.NewSQLiteDatabaseId()
		if err != nil {
			t.Fatal(err)
		}
		createPlacement(t, base, databaseID, "i-source")
		artifact := distributedArtifact(t, ctx, base, databaseID)
		activationEntered := make(chan struct{})
		activationRelease := make(chan struct{})
		var activationCalls atomic.Int32
		controller := &DistributedMovementController{Store: base, Instances: base, Policy: ownership.FailoverPolicy{Mode: ownership.FailoverModeAutomaticWithRPOAck, MaxRPO: 5 * time.Minute}, Hooks: DistributedMovementHooks{
			PrepareTarget:  func(context.Context, core.MovementRecord, core.ArtifactRecord) error { return nil },
			ValidateTarget: func(context.Context, core.MovementRecord, core.ArtifactRecord) error { return nil },
			ActivateTarget: func(context.Context, core.MovementRecord) error {
				if activationCalls.Add(1) == 1 {
					close(activationEntered)
					<-activationRelease
					return &core.CrashFault{Point: "phase6.failover.postCommitActivation"}
				}
				return nil
			},
			QuarantineStaleSource: func(context.Context, core.MovementRecord) error { return nil },
		}}
		proof := "delete-proof"
		future := time.Now().Add(time.Hour).UTC().Truncate(time.Millisecond)
		attestation := core.AttestationEvidence{Kind: core.AttestationOrchestratorDeleted, AuthorityRef: "test-orchestrator", ProofRef: &proof, CreatedAt: time.Now().UTC().Truncate(time.Millisecond), ExpiresAt: &future}
		done := make(chan error, 1)
		go func() {
			_, err := controller.Execute(ctx, DistributedMovementRequest{DatabaseId: databaseID, SourceInstanceId: "i-source", TargetInstanceId: "i-target", Kind: core.MovementKindRestoreFailover, FinalArtifactId: artifact.ArtifactId, Attestation: &attestation, RPO: time.Minute, ActorRef: "operator-test"})
			done <- err
		}()
		<-activationEntered
		placement, err := base.GetPlacement(ctx, databaseID)
		if err != nil {
			t.Fatal(err)
		}
		if placement.OwnerInstanceId != "i-target" || placement.OwnerEpoch != 2 {
			t.Fatalf("activation barrier did not prove durable post-commit ownership: %+v", placement)
		}
		close(activationRelease)
		if err := <-done; !core.IsCrashFault(err) {
			t.Fatalf("post-commit activation crash error=%v", err)
		}
		movementPage, err := base.ListMovements(ctx, core.MovementFilter{}, core.PageRequest{})
		if err != nil {
			t.Fatal(err)
		}
		if len(movementPage.Items) != 1 {
			t.Fatalf("failover movements=%d", len(movementPage.Items))
		}
		recovered, err := controller.RecoverPostCommitActivation(ctx, movementPage.Items[0].MovementId)
		if err != nil {
			t.Fatalf("post-commit activation recovery: %v", err)
		}
		if recovered.Evidence["targetActivationComplete"] != true || activationCalls.Load() != 2 {
			t.Fatalf("activation recovery evidence=%+v calls=%d", recovered.Evidence, activationCalls.Load())
		}
	})

	t.Run("heartbeat partition never activates without death attestation", func(t *testing.T) {
		base := testStore(t)
		registerSameStorageInstances(t, base)
		databaseID, err := core.NewSQLiteDatabaseId()
		if err != nil {
			t.Fatal(err)
		}
		createPlacement(t, base, databaseID, "i-source")
		artifact := distributedArtifact(t, ctx, base, databaseID)
		var activated atomic.Bool
		controller := &DistributedMovementController{Store: base, Instances: base, Policy: ownership.FailoverPolicy{Mode: ownership.FailoverModeOperatorRequired}, Hooks: DistributedMovementHooks{
			PrepareTarget:  func(context.Context, core.MovementRecord, core.ArtifactRecord) error { return nil },
			ValidateTarget: func(context.Context, core.MovementRecord, core.ArtifactRecord) error { return nil },
			ActivateTarget: func(context.Context, core.MovementRecord) error { activated.Store(true); return nil },
		}}
		proof := "heartbeat-only"
		attestation := core.AttestationEvidence{Kind: core.AttestationHeartbeatTimeoutSuspect, AuthorityRef: "heartbeat", ProofRef: &proof, CreatedAt: time.Now().UTC().Truncate(time.Millisecond)}
		if _, err := controller.Execute(ctx, DistributedMovementRequest{DatabaseId: databaseID, SourceInstanceId: "i-source", TargetInstanceId: "i-target", Kind: core.MovementKindRestoreFailover, FinalArtifactId: artifact.ArtifactId, Attestation: &attestation, OperatorApproved: true}); !core.IsCode(err, core.ErrorCodeMovementBlocked) {
			t.Fatalf("heartbeat-only failover error=%v", err)
		}
		if activated.Load() {
			t.Fatal("heartbeat partition activated target")
		}
		placement, err := base.GetPlacement(ctx, databaseID)
		if err != nil {
			t.Fatal(err)
		}
		if placement.OwnerInstanceId != "i-source" || placement.OwnerEpoch != 1 {
			t.Fatalf("partition altered ownership authority: %+v", placement)
		}
	})
}
