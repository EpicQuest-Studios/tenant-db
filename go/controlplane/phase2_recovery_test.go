package controlplane

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func TestPhase2ArchiveIdempotentReplayAndCrashRecovery(t *testing.T) {
	ctx := context.Background()
	standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer standalone.Close(context.Background())
	provisioned := provisionPhase2Tenant(t, standalone, "tenant-archive-recovery")
	first, err := standalone.ArchiveTenant(ctx, provisioned.Tenant.TenantKey, ArchiveOptions{Compression: core.ArtifactCompressionNone}, "archive-recovery")
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := standalone.ArchiveTenant(ctx, provisioned.Tenant.TenantKey, ArchiveOptions{Compression: core.ArtifactCompressionNone}, "archive-recovery")
	if err != nil {
		t.Fatalf("idempotent archive replay: %v", err)
	}
	if replayed.Artifact.ArtifactId != first.Artifact.ArtifactId || replayed.Operation.OperationId != first.Operation.OperationId {
		t.Fatalf("replay did not reuse operation/artifact: %+v %+v", first, replayed)
	}

	// Simulate the important ambiguous crash window: the operation is durable as
	// running and the immutable artifact already exists/catalogue evidence may be
	// partially present, while tenant activation has not committed. Recovery must
	// use checkpoint/registry/object evidence rather than creating a new artifact.
	tenant, err := standalone.Store.GetTenantByKey(ctx, provisioned.Tenant.TenantKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := standalone.Store.CompareAndSwapTenant(ctx, tenant.TenantKey, tenant.RecordVersion, core.Transition{TargetState: string(core.TenantActive)}); err != nil {
		t.Fatal(err)
	}
	operation, err := standalone.Store.GetLifecycleOperation(ctx, first.Operation.OperationId)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := standalone.Store.CompareAndSwapLifecycleOperation(ctx, operation.OperationId, operation.RecordVersion, core.Transition{TargetState: string(core.LifecycleOperationRunning), Evidence: map[string]any{"completedAt": nil}}); err != nil {
		t.Fatal(err)
	}
	recovered, err := standalone.ArchiveTenant(ctx, provisioned.Tenant.TenantKey, ArchiveOptions{Compression: core.ArtifactCompressionNone}, "archive-recovery")
	if err != nil {
		t.Fatalf("archive crash recovery: %v", err)
	}
	if recovered.Artifact.ArtifactId != first.Artifact.ArtifactId || recovered.Tenant.State != core.TenantArchived {
		t.Fatalf("recovery diverged: %+v %+v", recovered.Artifact, recovered.Tenant)
	}
}

func TestPhase2LifecycleConflictAndCancellationEvidence(t *testing.T) {
	ctx := context.Background()
	standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer standalone.Close(context.Background())
	provisioned := provisionPhase2Tenant(t, standalone, "tenant-lifecycle-conflict")
	operation, err := standalone.beginLifecycleOperation(ctx, provisioned.Tenant.TenantKey, core.LifecycleOperationExport, "conflict-a", "test", "test", core.TenantActive, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := standalone.beginLifecycleOperation(ctx, provisioned.Tenant.TenantKey, core.LifecycleOperationArchive, "conflict-b", "test", "test", core.TenantArchived, nil); !core.IsCode(err, core.ErrorCodeLifecycleOperationConflict) {
		t.Fatalf("conflicting operation error=%v", err)
	}
	cancelled, err := standalone.CancelLifecycleOperation(ctx, operation.OperationId)
	if err != nil {
		t.Fatal(err)
	}
	if cancelled.State != core.LifecycleOperationCancelled || cancelled.CompletedAt == nil {
		t.Fatalf("cancellation not durable/terminal: %+v", cancelled)
	}
	again, err := standalone.CancelLifecycleOperation(ctx, operation.OperationId)
	if err != nil || again.State != core.LifecycleOperationCancelled {
		t.Fatalf("idempotent cancellation: %v %+v", err, again)
	}
}

func TestPhase2DeleteRetentionPurgeEvidence(t *testing.T) {
	ctx := context.Background()
	standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer standalone.Close(context.Background())
	provisioned := provisionPhase2Tenant(t, standalone, "tenant-purge")
	exported, err := standalone.ExportTenant(ctx, provisioned.Tenant.TenantKey, ExportOptions{Compression: core.ArtifactCompressionNone}, "export-before-delete")
	if err != nil {
		t.Fatal(err)
	}
	deleted, err := standalone.DeleteTenantWithOptions(ctx, provisioned.Tenant.TenantKey, DeleteOptions{RetentionFor: -time.Second, Reason: "purge-test"}, "delete-purge")
	if err != nil {
		t.Fatalf("delete with expired test retention: %v", err)
	}
	if deleted.Operation.State != core.LifecycleOperationCompleted || deleted.Tenant.State != core.TenantDeleted {
		t.Fatalf("delete operation incomplete: %+v %+v", deleted.Operation, deleted.Tenant)
	}
	purged, err := standalone.PurgeTenant(ctx, provisioned.Tenant.TenantKey, string(provisioned.Tenant.TenantKey), "purge-1", "tester")
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	if purged.State != core.TenantPurged {
		t.Fatalf("tenant not purged/minimized: %+v", purged)
	}
	artifact, err := standalone.Store.GetArtifactRecord(ctx, exported.Artifact.ArtifactId)
	if err != nil {
		t.Fatal(err)
	}
	if artifact.State != core.ArtifactStatePurged {
		t.Fatalf("artifact not purged: %+v", artifact)
	}
	if _, err := standalone.OpenTenantDatabase(ctx, provisioned.Tenant.TenantKey); !core.IsCode(err, core.ErrorCodeTenantDeleted) {
		t.Fatalf("purged open error=%v", err)
	}
}

func TestPhase2RestoreKindMatrix(t *testing.T) {
	ctx := context.Background()
	standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer standalone.Close(context.Background())
	provisioned := provisionPhase2Tenant(t, standalone, "tenant-restore-matrix")
	backup, err := standalone.BackupTenant(ctx, provisioned.Tenant.TenantKey, BackupTenantOptions{Compression: core.ArtifactCompressionNone})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := standalone.RestoreArtifact(ctx, RestoreOptions{ArtifactID: backup.Artifact.ArtifactId, Kind: core.RestoreKindRestoreTest, TenantID: "restore-test-copy"}, "restore-test"); err != nil {
		t.Fatalf("restore-test: %v", err)
	}
	failover, err := standalone.RestoreArtifact(ctx, RestoreOptions{ArtifactID: backup.Artifact.ArtifactId, Kind: core.RestoreKindRestoreFailover, TargetTenantKey: &provisioned.Tenant.TenantKey}, "restore-failover")
	if err != nil {
		t.Fatalf("failover restore: %v", err)
	}
	if failover.Tenant == nil || failover.Tenant.State != core.TenantActive || failover.Database != *provisioned.Tenant.DatabaseId {
		t.Fatalf("failover restore did not reactivate same database incarnation: %+v", failover)
	}
	failoverPlacement, err := standalone.Store.GetPlacement(ctx, *provisioned.Tenant.DatabaseId)
	if err != nil {
		t.Fatal(err)
	}
	if failoverPlacement.OwnerEpoch != 2 || failoverPlacement.State != core.PlacementActive {
		t.Fatalf("failover did not commit incremented ownership before activation: %+v", failoverPlacement)
	}
	archived, err := standalone.ArchiveTenant(ctx, provisioned.Tenant.TenantKey, ArchiveOptions{Compression: core.ArtifactCompressionNone}, "archive-matrix")
	if err != nil {
		t.Fatal(err)
	}
	unarchived, err := standalone.UnarchiveTenant(ctx, provisioned.Tenant.TenantKey, archived.Artifact.ArtifactId, "unarchive-matrix")
	if err != nil {
		t.Fatalf("archive restore/unarchive: %v", err)
	}
	if unarchived.Tenant == nil || unarchived.Tenant.State != core.TenantActive {
		t.Fatalf("unarchive did not reactivate tenant: %+v", unarchived)
	}
}

func TestRestoreOwnershipCASFailureLeavesProductionIntact(t *testing.T) {
	ctx := context.Background()
	standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer standalone.Close(context.Background())
	provisioned := provisionPhase2Tenant(t, standalone, "tenant-restore-cas-fault")
	backup, err := standalone.BackupTenant(ctx, provisioned.Tenant.TenantKey, BackupTenantOptions{Compression: core.ArtifactCompressionNone})
	if err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(provisioned.Path)
	if err != nil {
		t.Fatal(err)
	}
	placement, err := standalone.Store.GetPlacement(ctx, *provisioned.Tenant.DatabaseId)
	if err != nil {
		t.Fatal(err)
	}
	standalone.restorePlacementCASHook = func(ctx context.Context, databaseID core.DatabaseId) error {
		if databaseID != *provisioned.Tenant.DatabaseId {
			return nil
		}
		current, err := standalone.Store.GetPlacement(ctx, databaseID)
		if err != nil {
			return err
		}
		_, err = standalone.Store.CompareAndSwapPlacement(ctx, databaseID, current.RecordVersion, core.Transition{Evidence: map[string]any{"dataReadiness": string(core.DataReadinessUnknown)}})
		return err
	}
	_, err = standalone.RestoreArtifact(ctx, RestoreOptions{ArtifactID: backup.Artifact.ArtifactId, Kind: core.RestoreKindRestoreFailover, TargetTenantKey: &provisioned.Tenant.TenantKey}, "restore-cas-fault")
	if err == nil {
		t.Fatal("fault-injected placement CAS unexpectedly succeeded")
	}
	after, readErr := os.ReadFile(provisioned.Path)
	if readErr != nil {
		t.Fatalf("production database missing after ownership CAS failure: %v", readErr)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("production database bytes changed after ownership CAS failure")
	}
	quarantineRoot := filepath.Join(standalone.cfg.StorageRoot, "sqlite", "quarantine", string(*provisioned.Tenant.DatabaseId))
	if entries, readErr := os.ReadDir(quarantineRoot); readErr == nil && len(entries) != 0 {
		t.Fatalf("production file set was quarantined despite ownership CAS failure: %v", entries)
	}
	current, err := standalone.Store.GetPlacement(ctx, *provisioned.Tenant.DatabaseId)
	if err != nil {
		t.Fatal(err)
	}
	if current.State != core.PlacementActive || current.OwnerEpoch != placement.OwnerEpoch {
		t.Fatalf("placement ownership advanced despite CAS failure: before=%+v after=%+v", placement, current)
	}
}

type fakeWorkflowScanner []RegistryScanObservation

func (s fakeWorkflowScanner) Scan(context.Context) ([]RegistryScanObservation, error) {
	return append([]RegistryScanObservation(nil), s...), nil
}

func TestRegistryRecoveryWorkflowCreatesDurableQuarantineOnRegistryLoss(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	databaseID, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	tenantKey := core.TenantKey(core.MustNewUUIDv7())
	scannedAt := time.Now().UTC().Truncate(time.Millisecond)
	scanner := fakeWorkflowScanner{
		{DatabaseId: databaseID, TenantKey: &tenantKey, InstanceId: "loss-a", StorageUri: "file:///loss/a.db", OwnerEpoch: 5, PlacementGeneration: 4, ShardId: 7, EvidenceRef: "evidence-a", ScannedAt: scannedAt},
		{DatabaseId: databaseID, TenantKey: &tenantKey, InstanceId: "loss-b", StorageUri: "file:///loss/b.db", OwnerEpoch: 5, PlacementGeneration: 4, ShardId: 7, EvidenceRef: "evidence-b", ScannedAt: scannedAt},
	}
	workflow := &RegistryRecoveryWorkflow{OwnershipStore: store, Scanner: scanner}
	report, err := workflow.RebuildRegistry(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if report.QuarantinedCount != 1 {
		t.Fatalf("ambiguous scan was not quarantined: %+v", report)
	}
	placement, err := store.GetPlacement(ctx, databaseID)
	if err != nil {
		t.Fatalf("registry-loss ambiguity did not persist a placement row: %v", err)
	}
	if placement.State != core.PlacementQuarantined || placement.DataReadiness != core.DataReadinessUnknown || placement.OwnerEpoch != 6 || placement.PlacementGeneration == nil || *placement.PlacementGeneration != 5 {
		t.Fatalf("durable quarantine is incorrect: %+v", placement)
	}
	resolved, err := workflow.ResolveAmbiguity(ctx, databaseID, "evidence-a", "operator-test")
	if err != nil {
		t.Fatalf("operator resolution could not load durable quarantine: %v", err)
	}
	if resolved.OwnerInstanceId != "loss-a" || resolved.State != core.PlacementQuarantined || resolved.OwnerEpoch != 7 {
		t.Fatalf("operator resolution did not advance quarantined lineage: %+v", resolved)
	}
}
