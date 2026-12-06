package sqlite

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

type directBarrierFixture struct {
	batchID core.BatchId
	target  core.InstanceId
	direct  core.PlacementRecord
	batch   core.ShardMovementBatch
}

func openRegistryOwnershipTestStore(t *testing.T) *EmbeddedStore {
	t.Helper()
	store, err := OpenEmbeddedStore(context.Background(), filepath.Join(t.TempDir(), "registry.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close(context.Background()) })
	return store
}

func registryTestUUID(t *testing.T) string {
	t.Helper()
	id, err := core.NewUUIDv7()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func seedDirectBarrierFixture(t *testing.T, store *EmbeddedStore) directBarrierFixture {
	t.Helper()
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)
	planID := core.PlanId(registryTestUUID(t))
	batchID := core.BatchId(registryTestUUID(t))
	target := core.InstanceId("i-target")
	if _, err := store.CreateRedistributionPlan(ctx, core.RedistributionPlan{PlanId: planID, NamespaceId: "default", State: core.RedistributionPlanExecuting, MembershipSnapshot: core.JSONObject{}, BatchIds: []core.BatchId{batchID}, Reason: "barrier-test", CreatedAt: now, UpdatedAt: now, RecordVersion: 1}, string(planID)); err != nil {
		t.Fatal(err)
	}
	for shard := 0; shard < 8; shard++ {
		assignment := core.ShardAssignment{NamespaceId: "default", ShardId: shard, OwnerInstanceId: "i-source", Generation: 1, State: core.ShardAssignmentRedistributing, TargetInstanceId: &target, ActiveBatchId: &batchID, UpdatedAt: now, RecordVersion: 1}
		if _, err := store.InitializeShardAssignment(ctx, assignment, fmt.Sprintf("barrier-assignment-%d", shard)); err != nil {
			t.Fatal(err)
		}
	}
	batch := core.ShardMovementBatch{BatchId: batchID, PlanId: planID, FirstShardId: 0, ShardCount: 8, SourceInstanceId: "i-source", TargetInstanceId: target, AssignmentGeneration: 1, State: core.ShardMovementBatchExecuting, Items: []core.ShardMovementBatchItem{}, CreatedAt: now, UpdatedAt: now, RecordVersion: 1}
	if _, err := store.CreateShardMovementBatch(ctx, batch, string(batchID)); err != nil {
		t.Fatal(err)
	}
	databaseID, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	direct := core.PlacementRecord{DatabaseId: databaseID, ShardId: 0, OwnerInstanceId: target, OwnerEpoch: 1, State: core.PlacementInactive, DataReadiness: core.DataReadinessCopyVerified, StorageUri: "file:///target/direct.db", ActivationBarrierBatchId: &batchID, RecordVersion: 1, UpdatedAt: now}
	provisioned, err := store.CreateDirectProvisionedPlacement(ctx, direct, "barrier-direct:"+string(databaseID))
	if err != nil {
		t.Fatal(err)
	}
	completing, err := store.CompareAndSwapShardMovementBatch(ctx, batchID, provisioned.Batch.RecordVersion, core.Transition{TargetState: string(core.ShardMovementBatchCompleting)})
	if err != nil {
		t.Fatal(err)
	}
	return directBarrierFixture{batchID: batchID, target: target, direct: provisioned.Placement, batch: *completing}
}

func putRawPlacementRecord(t *testing.T, store *EmbeddedStore, record core.PlacementRecord) {
	t.Helper()
	if _, err := putRecord(context.Background(), store, "placements", string(record.DatabaseId), &record); err != nil {
		t.Fatal(err)
	}
}

func TestPlacementActivationBarrierCannotBeCreatedOrMutatedOutsideDirectProvision(t *testing.T) {
	ctx := context.Background()
	store := openRegistryOwnershipTestStore(t)
	databaseID, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	batchID := core.BatchId(registryTestUUID(t))
	now := time.Now().UTC().Truncate(time.Millisecond)
	record := core.PlacementRecord{DatabaseId: databaseID, ShardId: 7, OwnerInstanceId: "i-owner", OwnerEpoch: 1, State: core.PlacementInactive, DataReadiness: core.DataReadinessLocalReady, StorageUri: "file:///owner.db", ActivationBarrierBatchId: &batchID, RecordVersion: 1, UpdatedAt: now}
	if _, err := store.CreatePlacement(ctx, record, "rogue-barrier-create"); !core.IsCode(err, core.ErrorCodeRegistryConflict) {
		t.Fatalf("barriered CreatePlacement err=%v", err)
	}
	if _, err := store.GetPlacement(ctx, databaseID); !core.IsRecordNotFound(err) {
		t.Fatalf("rejected barriered placement was persisted or wrong lookup error: %v", err)
	}

	record.ActivationBarrierBatchId = nil
	created, err := store.CreatePlacement(ctx, record, "unbarriered-create")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CompareAndSwapPlacement(ctx, databaseID, created.RecordVersion, core.Transition{Evidence: core.JSONObject{"activationBarrierBatchId": string(batchID)}}); !core.IsCode(err, core.ErrorCodeRegistryConflict) {
		t.Fatalf("barrier-installing CAS err=%v", err)
	}
	after, err := store.GetPlacement(ctx, databaseID)
	if err != nil {
		t.Fatal(err)
	}
	if after.ActivationBarrierBatchId != nil || after.RecordVersion != created.RecordVersion {
		t.Fatalf("barrier-installing CAS mutated placement: %+v", after)
	}
}

func TestPlacementActivationBarrierCannotBeClearedOrBypassedByGenericCAS(t *testing.T) {
	ctx := context.Background()
	store := openRegistryOwnershipTestStore(t)
	fixture := seedDirectBarrierFixture(t, store)
	for _, tc := range []struct {
		name     string
		evidence core.JSONObject
	}{
		{"clear barrier", core.JSONObject{"activationBarrierBatchId": nil}},
		{"unrelated mutation", core.JSONObject{"storageUri": "file:///bypassed.db"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := store.CompareAndSwapPlacement(ctx, fixture.direct.DatabaseId, fixture.direct.RecordVersion, core.Transition{Evidence: tc.evidence}); !core.IsCode(err, core.ErrorCodeRegistryConflict) {
				t.Fatalf("generic CAS err=%v", err)
			}
			after, err := store.GetPlacement(ctx, fixture.direct.DatabaseId)
			if err != nil {
				t.Fatal(err)
			}
			if after.ActivationBarrierBatchId == nil || *after.ActivationBarrierBatchId != fixture.batchID || after.StorageUri != fixture.direct.StorageUri {
				t.Fatalf("generic CAS bypassed activation barrier: %+v", after)
			}
		})
	}
}

func TestCommitShardBatchClearsValidatedDirectProvisionBarrier(t *testing.T) {
	ctx := context.Background()
	store := openRegistryOwnershipTestStore(t)
	fixture := seedDirectBarrierFixture(t, store)
	result, err := store.CommitShardBatch(ctx, core.ShardBatchCommitRequest{BatchId: fixture.batchID, ExpectedBatchRecordVersion: fixture.batch.RecordVersion, ExpectedAssignmentGeneration: fixture.batch.AssignmentGeneration})
	if err != nil {
		t.Fatal(err)
	}
	if result.Batch.State != core.ShardMovementBatchCommitted || result.Assignment.OwnerInstanceId != fixture.target {
		t.Fatalf("commit result=%+v", result)
	}
	cleared, err := store.GetPlacement(ctx, fixture.direct.DatabaseId)
	if err != nil {
		t.Fatal(err)
	}
	if cleared.ActivationBarrierBatchId != nil {
		t.Fatalf("validated direct-provision barrier was not cleared: %+v", cleared)
	}
}

func TestCommitShardBatchRejectsRogueActivationBarrierPlacements(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name       string
		mutate     func(*core.PlacementRecord)
		referenced bool
	}{
		{name: "outside batch items"},
		{name: "wrong owner", mutate: func(p *core.PlacementRecord) { p.OwnerInstanceId = "i-rogue" }, referenced: true},
		{name: "active state", mutate: func(p *core.PlacementRecord) { p.State = core.PlacementActive }, referenced: true},
		{name: "unverified readiness", mutate: func(p *core.PlacementRecord) { p.DataReadiness = core.DataReadinessUnknown }, referenced: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := openRegistryOwnershipTestStore(t)
			fixture := seedDirectBarrierFixture(t, store)
			rogueID, err := core.NewSQLiteDatabaseId()
			if err != nil {
				t.Fatal(err)
			}
			now := time.Now().UTC().Truncate(time.Millisecond)
			rogue := core.PlacementRecord{DatabaseId: rogueID, ShardId: 1, OwnerInstanceId: fixture.target, OwnerEpoch: 1, State: core.PlacementInactive, DataReadiness: core.DataReadinessCopyVerified, StorageUri: "file:///target/rogue.db", ActivationBarrierBatchId: &fixture.batchID, RecordVersion: 1, UpdatedAt: now}
			if tc.mutate != nil {
				tc.mutate(&rogue)
			}
			putRawPlacementRecord(t, store, rogue)
			commitVersion := fixture.batch.RecordVersion
			if tc.referenced {
				batchWithRogue := fixture.batch
				batchWithRogue.Items = append(append([]core.ShardMovementBatchItem(nil), fixture.batch.Items...), core.ShardMovementBatchItem{DatabaseId: rogueID, State: "completed", DirectProvisioned: true})
				batchWithRogue.RecordVersion++
				if _, err := putRecord(context.Background(), store, "shard_movement_batches", string(fixture.batchID), &batchWithRogue); err != nil {
					t.Fatal(err)
				}
				commitVersion = batchWithRogue.RecordVersion
			}

			_, err = store.CommitShardBatch(ctx, core.ShardBatchCommitRequest{BatchId: fixture.batchID, ExpectedBatchRecordVersion: commitVersion, ExpectedAssignmentGeneration: fixture.batch.AssignmentGeneration})
			if !core.IsCode(err, core.ErrorCodeMovementBlocked) {
				t.Fatalf("rogue barrier commit err=%v", err)
			}
			rogueAfter, err := store.GetPlacement(ctx, rogueID)
			if err != nil {
				t.Fatal(err)
			}
			if rogueAfter.ActivationBarrierBatchId == nil || *rogueAfter.ActivationBarrierBatchId != fixture.batchID {
				t.Fatalf("rogue activation barrier was cleared: %+v", rogueAfter)
			}
			directAfter, err := store.GetPlacement(ctx, fixture.direct.DatabaseId)
			if err != nil {
				t.Fatal(err)
			}
			if directAfter.ActivationBarrierBatchId == nil || *directAfter.ActivationBarrierBatchId != fixture.batchID {
				t.Fatalf("valid direct barrier was cleared by rejected commit: %+v", directAfter)
			}
			batchAfter, err := store.GetShardMovementBatch(ctx, fixture.batchID)
			if err != nil {
				t.Fatal(err)
			}
			if batchAfter.State != core.ShardMovementBatchCompleting || batchAfter.RecordVersion != commitVersion {
				t.Fatalf("rogue commit mutated batch: %+v", batchAfter)
			}
			assignment, err := store.GetShardAssignment(ctx, "default", 0)
			if err != nil {
				t.Fatal(err)
			}
			if assignment.OwnerInstanceId != "i-source" || assignment.ActiveBatchId == nil || *assignment.ActiveBatchId != fixture.batchID {
				t.Fatalf("rogue commit mutated assignment barrier: %+v", assignment)
			}
		})
	}
}
