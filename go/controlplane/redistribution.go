package controlplane

import (
	"context"
	"fmt"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/placement"
)

func uuid[T ~string](prefix string) (T, error) {
	id, err := core.NewUUIDv7()
	return T(id), err
}

func pageLimit() *int { v := core.MaxPageLimit; return &v }

// ProvisionSQLiteQueryPhysicalShard atomically seeds canonical namespace,
// physical shard, and all G virtual-shard assignment records. Tenant->shard is
// immutable; ownership of the whole G-sized group is what redistribution moves.
func ProvisionSQLiteQueryPhysicalShard(ctx context.Context, store core.OwnershipStore, namespaceID string, physicalIndex uint32, owner core.InstanceId, capacity int) (*core.PhysicalShardRecord, error) {
	ns, err := store.GetPlacementNamespace(ctx, namespaceID)
	if err != nil {
		if !core.IsCode(err, core.ErrorCodeRegistryConflict) && !core.IsCode(err, core.ErrorCodeOwnerNotFound) {
			// A fresh embedded registry legitimately has no namespace; inspect by
			// direct error only below because namespace misses use backend conflict.
		}
	}
	if ns == nil {
		if namespaceID == "" {
			namespaceID = placement.DefaultNamespaceID
		}
		newNS := core.PlacementNamespace{NamespaceId: namespaceID, VirtualShardCount: 1024, QueryPhysicalShardGroupSize: 8, HashAlgorithm: core.PlacementHashSHA256First8BEModV, HashVersion: 1, State: core.PlacementNamespaceActive, CreatedAt: time.Now().UTC().Truncate(time.Millisecond), RecordVersion: 1}
		if err := newNS.Validate(); err != nil {
			return nil, err
		}
		ns, err = store.CreatePlacementNamespace(ctx, newNS, "placement-namespace:"+namespaceID)
		if err != nil && !core.IsCode(err, core.ErrorCodeRegistryConflict) {
			return nil, err
		}
		if ns == nil {
			ns, err = store.GetPlacementNamespace(ctx, namespaceID)
		}
		if err != nil {
			return nil, err
		}
	}
	mapping, err := placement.PhysicalShardMapping(*ns, physicalIndex*uint32(ns.QueryPhysicalShardGroupSize))
	if err != nil {
		return nil, err
	}
	databaseID := mapping.DatabaseId
	now := time.Now().UTC().Truncate(time.Millisecond)
	physical := core.PhysicalShardRecord{NamespaceId: ns.NamespaceId, PhysicalShardIndex: int(mapping.PhysicalShardIndex), DatabaseId: databaseID, FirstShardId: int(mapping.FirstShardId), ShardCount: int(mapping.ShardCount), State: core.PhysicalShardActive, CreatedAt: now, UpdatedAt: now, RecordVersion: 1}
	if err := physical.Validate(); err != nil {
		return nil, err
	}
	put, err := store.CreatePhysicalShard(ctx, physical, fmt.Sprintf("physical-shard:%s:%d", ns.NamespaceId, mapping.PhysicalShardIndex))
	if err != nil && !core.IsCode(err, core.ErrorCodeRegistryConflict) {
		return nil, err
	}
	if put != nil {
		physical = *put
	}
	for i := 0; i < int(mapping.ShardCount); i++ {
		shardID := int(mapping.FirstShardId) + i
		assignment := core.ShardAssignment{NamespaceId: ns.NamespaceId, ShardId: shardID, OwnerInstanceId: owner, Generation: 1, State: core.ShardAssignmentActive, UpdatedAt: now, RecordVersion: 1}
		if _, err := store.InitializeShardAssignment(ctx, assignment, fmt.Sprintf("shard-assignment:%s:%d", ns.NamespaceId, shardID)); err != nil && !core.IsCode(err, core.ErrorCodeRegistryConflict) {
			return nil, err
		}
	}
	return &physical, nil
}

// PrepareDirectProvisionPlacement creates inactive placement evidence carrying
// the batch activation barrier. Routing/admission must fail until the batch is
// committed atomically; abort quarantines this evidence in the same registry tx.
func PrepareDirectProvisionPlacement(ctx context.Context, store core.OwnershipStore, record core.PlacementRecord, batchID core.BatchId) (*core.PlacementRecord, error) {
	if record.State != core.PlacementInactive && record.State != core.PlacementProvisioning {
		return nil, core.NewError(core.ErrorCodeProvisioningBlocked, "controlplane.redistribution.directProvision", "direct-provisioned placement must start inactive/provisioning", false)
	}
	record.ActivationBarrierBatchId = &batchID
	record.DataReadiness = core.DataReadinessCopyVerified
	now := time.Now().UTC().Truncate(time.Millisecond)
	record.UpdatedAt = now
	if record.RecordVersion == 0 {
		record.RecordVersion = 1
	}
	if err := record.Validate(); err != nil {
		return nil, err
	}
	return store.CreatePlacement(ctx, record, "direct-placement:"+string(record.DatabaseId))
}

// PlanRedistribution creates durable plan/batch records for canonical sqlite-
// query physical groups whose current assignment owner differs from target.
// Batches contain only complete groups and copy items for already-provisioned
// placements; empty groups still move atomically as assignments.
func PlanRedistribution(ctx context.Context, store core.OwnershipStore, namespaceID string, source, target core.InstanceId, reason string) (*core.RedistributionPlan, []core.ShardMovementBatch, error) {
	ns, err := store.GetPlacementNamespace(ctx, namespaceID)
	if err != nil {
		return nil, nil, err
	}
	assignmentsPage, err := store.ListShardAssignments(ctx, core.ShardAssignmentFilter{NamespaceId: &namespaceID, Owner: &source}, core.PageRequest{Limit: pageLimit()})
	if err != nil {
		return nil, nil, err
	}
	byGroup := make(map[uint32][]core.ShardAssignment)
	g := uint32(ns.QueryPhysicalShardGroupSize)
	for _, assignment := range assignmentsPage.Items {
		first := uint32(assignment.ShardId) / g * g
		byGroup[first] = append(byGroup[first], assignment)
	}
	planID, err := uuid[core.PlanId]("plan-")
	if err != nil {
		return nil, nil, err
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	plan := core.RedistributionPlan{PlanId: planID, NamespaceId: namespaceID, State: core.RedistributionPlanPlanned, MembershipSnapshot: core.JSONObject{"source": source, "target": target}, Reason: reason, CreatedAt: now, UpdatedAt: now, RecordVersion: 1}
	createdPlan, err := store.CreateRedistributionPlan(ctx, plan, "redistribution-plan:"+string(planID))
	if err != nil {
		return nil, nil, err
	}
	placementsPage, err := store.ListPlacements(ctx, core.PlacementFilter{OwnerInstanceId: &source}, core.PageRequest{Limit: pageLimit()})
	if err != nil {
		return nil, nil, err
	}
	batches := make([]core.ShardMovementBatch, 0)
	for first, group := range byGroup {
		if len(group) != int(g) {
			return nil, nil, core.NewError(core.ErrorCodeMovementBlocked, "controlplane.redistribution.plan", "sqlite-query physical group is incomplete and cannot be split", false)
		}
		batchID, err := uuid[core.BatchId]("batch-")
		if err != nil {
			return nil, nil, err
		}
		items := make([]core.ShardMovementBatchItem, 0)
		for _, p := range placementsPage.Items {
			if p.ShardId >= int(first) && p.ShardId < int(first+g) {
				items = append(items, core.ShardMovementBatchItem{DatabaseId: p.DatabaseId, State: "planned"})
			}
		}
		batch := core.ShardMovementBatch{BatchId: batchID, PlanId: planID, FirstShardId: int(first), ShardCount: int(g), SourceInstanceId: source, TargetInstanceId: target, AssignmentGeneration: group[0].Generation, State: core.ShardMovementBatchPlanned, Items: items, CreatedAt: now, UpdatedAt: now, RecordVersion: 1}
		if err := batch.Validate(); err != nil {
			return nil, nil, err
		}
		created, err := store.CreateShardMovementBatch(ctx, batch, "shard-batch:"+string(batchID))
		if err != nil {
			return nil, nil, err
		}
		batches = append(batches, *created)
		createdPlan.BatchIds = append(createdPlan.BatchIds, batchID)
	}
	updatedPlan, err := store.CompareAndSwapRedistributionPlan(ctx, planID, createdPlan.RecordVersion, core.Transition{TargetState: string(core.RedistributionPlanExecuting), Evidence: core.JSONObject{"batchIds": createdPlan.BatchIds}})
	if err != nil {
		return nil, nil, err
	}
	return updatedPlan, batches, nil
}

// ExecuteShardBatch executes copy movements, marks item completion, enters
// completing, then uses the registry's single atomic shard-batch commit. Any
// unreachable/unproven-dead source leaves the batch uncommitted and barriers in
// place; it never improvises target activation.
func ExecuteShardBatch(ctx context.Context, store core.OwnershipStore, coordinator *MovementCoordinator, batchID core.BatchId) (*core.ShardBatchCommitResult, error) {
	batch, err := store.GetShardMovementBatch(ctx, batchID)
	if err != nil {
		return nil, err
	}
	if starter, ok := store.(interface {
		StartShardBatch(context.Context, core.BatchId, int64) (*core.ShardMovementBatch, error)
	}); ok {
		batch, err = starter.StartShardBatch(ctx, batchID, batch.RecordVersion)
	} else {
		err = core.NewError(core.ErrorCodeMovementBlocked, "controlplane.redistribution.executeBatch", "ownership store does not support atomic shard-batch start", false)
	}
	if err != nil {
		return nil, err
	}
	failed := false
	for i := range batch.Items {
		item := &batch.Items[i]
		if item.DirectProvisioned {
			item.State = "direct-provisioned"
			continue
		}
		result, moveErr := coordinator.MoveDatabase(ctx, item.DatabaseId, uint32(batch.FirstShardId), core.MovementKindRebalance, &batchID)
		if moveErr != nil {
			item.State = "failed"
			failed = true
			continue
		}
		item.MovementId = &result.Movement.MovementId
		item.State = "completed"
	}
	state := core.ShardMovementBatchCompleting
	if failed {
		state = core.ShardMovementBatchFailed
	}
	items := append([]core.ShardMovementBatchItem(nil), batch.Items...)
	batch, err = store.CompareAndSwapShardMovementBatch(ctx, batchID, batch.RecordVersion, core.Transition{TargetState: string(state), Evidence: core.JSONObject{"items": items}})
	if err != nil {
		return nil, err
	}
	if failed {
		return nil, core.NewError(core.ErrorCodeMovementBlocked, "controlplane.redistribution.executeBatch", "one or more batch movements failed; batch remains uncommitted", true).WithRecordVersion(batch.RecordVersion)
	}
	return store.CommitShardBatch(ctx, core.ShardBatchCommitRequest{BatchId: batchID, ExpectedBatchRecordVersion: batch.RecordVersion, ExpectedAssignmentGeneration: batch.AssignmentGeneration})
}

// AbortShardBatch delegates to the registry transaction that closes the
// direct-provision race and restores all G assignments together.
func AbortShardBatch(ctx context.Context, store core.OwnershipStore, batchID core.BatchId, reason string) (*core.ShardBatchAbortResult, error) {
	batch, err := store.GetShardMovementBatch(ctx, batchID)
	if err != nil {
		return nil, err
	}
	return store.AbortShardBatch(ctx, core.ShardBatchAbortRequest{BatchId: batchID, ExpectedBatchRecordVersion: batch.RecordVersion, ExpectedAssignmentGeneration: batch.AssignmentGeneration, Reason: reason})
}
