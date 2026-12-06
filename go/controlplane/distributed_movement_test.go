package controlplane

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/ownership"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
)

func distributedArtifact(t *testing.T, ctx context.Context, store *sqlite.EmbeddedStore, databaseID core.DatabaseId) core.ArtifactRecord {
	t.Helper()
	id := core.ArtifactId(newUUID(t))
	record := core.ArtifactRecord{ArtifactId: id, DatabaseId: &databaseID, Purpose: core.ArtifactPurposeBackup, Coverage: core.ArtifactCoverageConsistentSnapshot, State: core.ArtifactStateAvailable, Locator: core.ArtifactLocator{"transport": "test"}, ManifestSha256: strings.Repeat("a", 64), StoredByteLength: 100, StoredSha256: strings.Repeat("b", 64), RetentionClass: "test", CreatedAt: time.Now().UTC().Truncate(time.Millisecond), RecordVersion: 1}
	out, err := store.PutArtifactRecord(ctx, record)
	if err != nil {
		t.Fatal(err)
	}
	return *out
}

type ambiguousCommitStore struct {
	*sqlite.EmbeddedStore
	fail atomic.Bool
}

func (s *ambiguousCommitStore) CommitMovement(ctx context.Context, req core.MovementCommitRequest) (*core.MovementCommitResult, error) {
	result, err := s.EmbeddedStore.CommitMovement(ctx, req)
	if err == nil && s.fail.CompareAndSwap(true, false) {
		return nil, errors.New("simulated ambiguous client outcome after durable commit")
	}
	return result, err
}

func TestDistributedRestoreFailoverPolicyReadinessRPOAndAmbiguousRetry(t *testing.T) {
	ctx := context.Background()
	base := testStore(t)
	registerSameStorageInstances(t, base)
	databaseID, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	createPlacement(t, base, databaseID, "i-source")
	artifact := distributedArtifact(t, ctx, base, databaseID)
	store := &ambiguousCommitStore{EmbeddedStore: base}
	store.fail.Store(true)
	activated := false
	quarantined := false
	controller := &DistributedMovementController{Store: store, Instances: base, Policy: ownership.FailoverPolicy{Mode: ownership.FailoverModeAutomaticWithRPOAck, MaxRPO: 5 * time.Minute}, Hooks: DistributedMovementHooks{
		PrepareTarget:         func(context.Context, core.MovementRecord, core.ArtifactRecord) error { return nil },
		ValidateTarget:        func(context.Context, core.MovementRecord, core.ArtifactRecord) error { return nil },
		ActivateTarget:        func(context.Context, core.MovementRecord) error { activated = true; return nil },
		QuarantineStaleSource: func(context.Context, core.MovementRecord) error { quarantined = true; return nil },
	}}
	proof := "delete-proof"
	future := time.Now().Add(time.Hour).UTC().Truncate(time.Millisecond)
	attestation := core.AttestationEvidence{Kind: core.AttestationOrchestratorDeleted, AuthorityRef: "test-orchestrator", ProofRef: &proof, CreatedAt: time.Now().UTC().Truncate(time.Millisecond), ExpiresAt: &future}
	result, err := controller.Execute(ctx, DistributedMovementRequest{DatabaseId: databaseID, SourceInstanceId: "i-source", TargetInstanceId: "i-target", Kind: core.MovementKindRestoreFailover, FinalArtifactId: artifact.ArtifactId, Attestation: &attestation, RPO: 2 * time.Minute, ActorRef: "operator-test"})
	if err != nil {
		t.Fatalf("distributed restore failover: %v", err)
	}
	if !result.AlreadyCommitted {
		t.Fatal("ambiguous post-commit retry did not surface AlreadyCommitted")
	}
	if result.Placement.OwnerInstanceId != "i-target" || result.Placement.OwnerEpoch != 2 || result.Placement.DataReadiness != core.DataReadinessRestoreVerified {
		t.Fatalf("unexpected failover authority: %+v", result.Placement)
	}
	if !activated || !result.ActivationFinished {
		t.Fatal("target was not activated after committed ownership")
	}
	if !quarantined {
		t.Fatal("stale source was not quarantined")
	}
	movement, err := base.GetMovement(ctx, result.Movement.MovementId)
	if err != nil {
		t.Fatal(err)
	}
	if movement.Evidence["targetActivationComplete"] != true || movement.Evidence["rpoMilliseconds"] == nil {
		t.Fatalf("target activation/RPO evidence missing: %v", movement.Evidence)
	}
	if recovered, err := controller.RecoverPostCommitActivation(ctx, result.Movement.MovementId); err != nil || recovered.Evidence["targetActivationComplete"] != true {
		t.Fatalf("post-commit activation recovery was not idempotent: %+v %v", recovered, err)
	}
}

func TestDistributedRestoreFailoverRejectsUnreachableUnattestedSourceWithoutActivation(t *testing.T) {
	ctx := context.Background()
	base := testStore(t)
	registerSameStorageInstances(t, base)
	databaseID, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	createPlacement(t, base, databaseID, "i-source")
	artifact := distributedArtifact(t, ctx, base, databaseID)
	activated := false
	controller := &DistributedMovementController{Store: base, Instances: base, Policy: ownership.FailoverPolicy{Mode: ownership.FailoverModeOperatorRequired}, Hooks: DistributedMovementHooks{PrepareTarget: func(context.Context, core.MovementRecord, core.ArtifactRecord) error { return nil }, ValidateTarget: func(context.Context, core.MovementRecord, core.ArtifactRecord) error { return nil }, ActivateTarget: func(context.Context, core.MovementRecord) error { activated = true; return nil }}}
	proof := "heartbeat-only"
	attestation := core.AttestationEvidence{Kind: core.AttestationHeartbeatTimeoutSuspect, AuthorityRef: "heartbeat", ProofRef: &proof, CreatedAt: time.Now().UTC().Truncate(time.Millisecond)}
	if _, err := controller.Execute(ctx, DistributedMovementRequest{DatabaseId: databaseID, SourceInstanceId: "i-source", TargetInstanceId: "i-target", Kind: core.MovementKindRestoreFailover, FinalArtifactId: artifact.ArtifactId, Attestation: &attestation, OperatorApproved: true}); !core.IsCode(err, core.ErrorCodeMovementBlocked) {
		t.Fatalf("heartbeat partition error=%v", err)
	}
	if activated {
		t.Fatal("unattested partition activated target")
	}
	placement, err := base.GetPlacement(ctx, databaseID)
	if err != nil {
		t.Fatal(err)
	}
	if placement.OwnerInstanceId != "i-source" || placement.OwnerEpoch != 1 {
		t.Fatalf("partition changed source authority: %+v", placement)
	}
}

func TestDistributedCopyMovementUsesFencesAndPostCommitActivation(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	registerSameStorageInstances(t, store)
	databaseID, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	createPlacement(t, store, databaseID, "i-source")
	artifact := distributedArtifact(t, ctx, store, databaseID)
	fenceOrder := []string{}
	activated := false
	controller := &DistributedMovementController{Store: store, Instances: store, Hooks: DistributedMovementHooks{
		FenceSource: func(context.Context, core.MovementRecord) (core.FenceId, core.FenceId, error) {
			fenceOrder = append(fenceOrder, "fence")
			return core.FenceId(newUUID(t)), core.FenceId(newUUID(t)), nil
		},
		CreateArtifact: func(ctx context.Context, movement core.MovementRecord, placement core.PlacementRecord) (core.ArtifactRecord, error) {
			fenceOrder = append(fenceOrder, "artifact")
			artifact.Purpose = core.ArtifactPurposeMovementFinal
			artifact.Coverage = core.ArtifactCoverageCompletePostFreeze
			artifact.Locator["metadata"] = map[string]any{"purpose": string(artifact.Purpose), "coverage": string(artifact.Coverage), "movementId": string(movement.MovementId), "writeFenceId": string(*movement.WriteFenceId), "writeFenceSequence": placement.WriteFenceSequence}
			out, err := store.PutArtifactRecord(ctx, artifact)
			if err != nil {
				return core.ArtifactRecord{}, err
			}
			return *out, nil
		},
		PrepareTarget: func(context.Context, core.MovementRecord, core.ArtifactRecord) error {
			fenceOrder = append(fenceOrder, "prepare")
			return nil
		},
		ValidateTarget: func(context.Context, core.MovementRecord, core.ArtifactRecord) error {
			fenceOrder = append(fenceOrder, "validate")
			return nil
		},
		ActivateTarget: func(context.Context, core.MovementRecord) error {
			activated = true
			fenceOrder = append(fenceOrder, "activate")
			return nil
		},
		CleanupSource: func(context.Context, core.MovementRecord) error {
			fenceOrder = append(fenceOrder, "cleanup")
			return nil
		},
	}}
	result, err := controller.Execute(ctx, DistributedMovementRequest{DatabaseId: databaseID, SourceInstanceId: "i-source", TargetInstanceId: "i-target", Kind: core.MovementKindOperatorMove, ActorRef: "operator-test"})
	if err != nil {
		t.Fatalf("distributed copy movement: %v", err)
	}
	if result.Placement.OwnerInstanceId != "i-target" || result.Placement.OwnerEpoch != 2 || result.Placement.DataReadiness != core.DataReadinessCopyVerified {
		t.Fatalf("copy authority: %+v", result.Placement)
	}
	want := []string{"fence", "artifact", "prepare", "validate", "activate", "cleanup"}
	if len(fenceOrder) != len(want) {
		t.Fatalf("hook order %v", fenceOrder)
	}
	for i := range want {
		if fenceOrder[i] != want[i] {
			t.Fatalf("hook order %v", fenceOrder)
		}
	}
	if !activated || !result.ActivationFinished {
		t.Fatal("copy target not activated post-commit")
	}
}
