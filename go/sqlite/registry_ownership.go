package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func assignmentKey(namespaceID string, shardID uint32) string {
	return namespaceID + "/" + strconv.FormatUint(uint64(shardID), 10)
}
func physicalShardKey(namespaceID string, index uint32) string {
	return namespaceID + "/" + strconv.FormatUint(uint64(index), 10)
}

func (s *EmbeddedStore) GetPlacementNamespace(ctx context.Context, id string) (*core.PlacementNamespace, error) {
	return loadRecord[core.PlacementNamespace](ctx, s.db, "placement_namespaces", id, core.ErrorCodeOwnerNotFound)
}
func (s *EmbeddedStore) CreatePlacementNamespace(ctx context.Context, record core.PlacementNamespace, idem string) (*core.PlacementNamespace, error) {
	return createRecord(ctx, s, "placement_namespaces", record.NamespaceId, "placement-namespace:"+record.NamespaceId, idem, &record, nil)
}
func (s *EmbeddedStore) GetShardAssignment(ctx context.Context, ns string, shard uint32) (*core.ShardAssignment, error) {
	return loadRecord[core.ShardAssignment](ctx, s.db, "shard_assignments", assignmentKey(ns, shard), core.ErrorCodeOwnerNotFound)
}
func (s *EmbeddedStore) InitializeShardAssignment(ctx context.Context, record core.ShardAssignment, idem string) (*core.ShardAssignment, error) {
	return createRecord(ctx, s, "shard_assignments", assignmentKey(record.NamespaceId, uint32(record.ShardId)), "shard-assignment:"+record.NamespaceId, idem, &record, nil)
}
func (s *EmbeddedStore) CompareAndSwapShardAssignment(ctx context.Context, ns string, shard uint32, expected int64, tr core.Transition) (*core.ShardAssignment, error) {
	return casRecord[core.ShardAssignment](ctx, s, "shard_assignments", assignmentKey(ns, shard), expected, tr, core.ErrorCodeOwnerNotFound)
}
func (s *EmbeddedStore) ListShardAssignments(ctx context.Context, filter core.ShardAssignmentFilter, page core.PageRequest) (*core.Page[core.ShardAssignment], error) {
	return listRecords(ctx, s.db, "shard_assignments", func(r *core.ShardAssignment) bool {
		if filter.NamespaceId != nil && r.NamespaceId != *filter.NamespaceId {
			return false
		}
		if filter.Owner != nil && r.OwnerInstanceId != *filter.Owner {
			return false
		}
		return matchStrings(r.State, filter.States)
	}, page)
}

func (s *EmbeddedStore) GetPhysicalShard(ctx context.Context, ns string, index uint32) (*core.PhysicalShardRecord, error) {
	return loadRecord[core.PhysicalShardRecord](ctx, s.db, "physical_shards", physicalShardKey(ns, index), core.ErrorCodeOwnerNotFound)
}
func (s *EmbeddedStore) CreatePhysicalShard(ctx context.Context, record core.PhysicalShardRecord, idem string) (*core.PhysicalShardRecord, error) {
	return createRecord(ctx, s, "physical_shards", physicalShardKey(record.NamespaceId, uint32(record.PhysicalShardIndex)), "physical-shard:"+record.NamespaceId, idem, &record, nil)
}
func (s *EmbeddedStore) CompareAndSwapPhysicalShard(ctx context.Context, ns string, index uint32, expected int64, tr core.Transition) (*core.PhysicalShardRecord, error) {
	return casRecord[core.PhysicalShardRecord](ctx, s, "physical_shards", physicalShardKey(ns, index), expected, tr, core.ErrorCodeOwnerNotFound)
}
func (s *EmbeddedStore) ListPhysicalShards(ctx context.Context, filter core.PhysicalShardFilter, page core.PageRequest) (*core.Page[core.PhysicalShardRecord], error) {
	return listRecords(ctx, s.db, "physical_shards", func(r *core.PhysicalShardRecord) bool {
		if filter.NamespaceId != nil && r.NamespaceId != *filter.NamespaceId {
			return false
		}
		return matchStrings(r.State, filter.States)
	}, page)
}

func (s *EmbeddedStore) GetPlacement(ctx context.Context, id core.DatabaseId) (*core.PlacementRecord, error) {
	return loadRecord[core.PlacementRecord](ctx, s.db, "placements", string(id), core.ErrorCodeOwnerNotFound)
}
func (s *EmbeddedStore) CreatePlacement(ctx context.Context, record core.PlacementRecord, idem string) (*core.PlacementRecord, error) {
	if err := record.Validate(); err != nil {
		return nil, err
	}
	if err := core.FireCrashFaultPoint("store.createPlacement.before"); err != nil {
		return nil, err
	}
	created, err := createRecord(ctx, s, "placements", string(record.DatabaseId), "placement:"+string(record.DatabaseId), idem, &record, nil)
	if err != nil {
		return nil, err
	}
	if err := core.FireCrashFaultPoint("store.createPlacement.after"); err != nil {
		return nil, err
	}
	return created, nil
}
func (s *EmbeddedStore) CompareAndSwapPlacement(ctx context.Context, id core.DatabaseId, expected int64, tr core.Transition) (*core.PlacementRecord, error) {
	pointState := ""
	if tr.TargetState == string(core.PlacementRestoring) {
		pointState = "restoring"
	} else if tr.TargetState == string(core.PlacementActive) {
		pointState = "active"
	}
	if pointState != "" {
		if err := core.FireCrashFaultPoint("store.compareAndSwapPlacement.before." + pointState); err != nil {
			return nil, err
		}
	}
	updated, err := casRecord[core.PlacementRecord](ctx, s, "placements", string(id), expected, tr, core.ErrorCodeOwnerNotFound)
	if err != nil {
		return nil, err
	}
	if pointState != "" {
		if err := core.FireCrashFaultPoint("store.compareAndSwapPlacement.after." + pointState); err != nil {
			return nil, err
		}
	}
	return updated, nil
}
func (s *EmbeddedStore) ResolvePlacement(ctx context.Context, id core.DatabaseId) (*core.PlacementRecord, error) {
	// The single-row read is inherently consistent for the one-authority record in
	// the embedded store; distributed stores must use their snapshot/CAS primitive.
	return s.GetPlacement(ctx, id)
}
func (s *EmbeddedStore) ListPlacements(ctx context.Context, filter core.PlacementFilter, page core.PageRequest) (*core.Page[core.PlacementRecord], error) {
	return listRecords(ctx, s.db, "placements", func(r *core.PlacementRecord) bool {
		if filter.OwnerInstanceId != nil && r.OwnerInstanceId != *filter.OwnerInstanceId {
			return false
		}
		if filter.TenantKey != nil && (r.TenantKey == nil || *r.TenantKey != *filter.TenantKey) {
			return false
		}
		return matchStrings(r.State, filter.States)
	}, page)
}

func (s *EmbeddedStore) CreateMovement(ctx context.Context, record core.MovementRecord, idem string) (*core.MovementRecord, error) {
	return createRecord(ctx, s, "movements", string(record.MovementId), "movement:"+string(record.DatabaseId), idem, &record, nil)
}
func (s *EmbeddedStore) GetMovement(ctx context.Context, id core.MovementId) (*core.MovementRecord, error) {
	return loadRecord[core.MovementRecord](ctx, s.db, "movements", string(id), core.ErrorCodeMovementBlocked)
}
func (s *EmbeddedStore) CompareAndSwapMovement(ctx context.Context, id core.MovementId, expected int64, tr core.Transition) (*core.MovementRecord, error) {
	return casRecord[core.MovementRecord](ctx, s, "movements", string(id), expected, tr, core.ErrorCodeMovementBlocked)
}
func (s *EmbeddedStore) ListMovements(ctx context.Context, filter core.MovementFilter, page core.PageRequest) (*core.Page[core.MovementRecord], error) {
	return listRecords(ctx, s.db, "movements", func(r *core.MovementRecord) bool {
		if filter.DatabaseId != nil && r.DatabaseId != *filter.DatabaseId {
			return false
		}
		if filter.BatchId != nil && (r.BatchId == nil || *r.BatchId != *filter.BatchId) {
			return false
		}
		return matchStrings(r.State, filter.States)
	}, page)
}

func (s *EmbeddedStore) CreateRedistributionPlan(ctx context.Context, record core.RedistributionPlan, idem string) (*core.RedistributionPlan, error) {
	return createRecord(ctx, s, "redistribution_plans", string(record.PlanId), "redistribution-plan:"+record.NamespaceId, idem, &record, nil)
}
func (s *EmbeddedStore) GetRedistributionPlan(ctx context.Context, id core.PlanId) (*core.RedistributionPlan, error) {
	return loadRecord[core.RedistributionPlan](ctx, s.db, "redistribution_plans", string(id), core.ErrorCodeRegistryConflict)
}
func (s *EmbeddedStore) ListRedistributionPlans(ctx context.Context, filter core.RedistributionPlanFilter, page core.PageRequest) (*core.Page[core.RedistributionPlan], error) {
	return listRecords(ctx, s.db, "redistribution_plans", func(r *core.RedistributionPlan) bool {
		if filter.NamespaceId != nil && r.NamespaceId != *filter.NamespaceId {
			return false
		}
		return matchStrings(r.State, filter.States)
	}, page)
}
func (s *EmbeddedStore) CompareAndSwapRedistributionPlan(ctx context.Context, id core.PlanId, expected int64, tr core.Transition) (*core.RedistributionPlan, error) {
	return casRecord[core.RedistributionPlan](ctx, s, "redistribution_plans", string(id), expected, tr, core.ErrorCodeRegistryConflict)
}
func (s *EmbeddedStore) CreateShardMovementBatch(ctx context.Context, record core.ShardMovementBatch, idem string) (*core.ShardMovementBatch, error) {
	return createRecord(ctx, s, "shard_movement_batches", string(record.BatchId), "shard-movement-batch:"+string(record.PlanId), idem, &record, nil)
}
func (s *EmbeddedStore) GetShardMovementBatch(ctx context.Context, id core.BatchId) (*core.ShardMovementBatch, error) {
	return loadRecord[core.ShardMovementBatch](ctx, s.db, "shard_movement_batches", string(id), core.ErrorCodeRegistryConflict)
}
func (s *EmbeddedStore) ListShardMovementBatches(ctx context.Context, filter core.ShardMovementBatchFilter, page core.PageRequest) (*core.Page[core.ShardMovementBatch], error) {
	return listRecords(ctx, s.db, "shard_movement_batches", func(r *core.ShardMovementBatch) bool {
		if filter.PlanId != nil && r.PlanId != *filter.PlanId {
			return false
		}
		return matchStrings(r.State, filter.States)
	}, page)
}
func (s *EmbeddedStore) CompareAndSwapShardMovementBatch(ctx context.Context, id core.BatchId, expected int64, tr core.Transition) (*core.ShardMovementBatch, error) {
	return casRecord[core.ShardMovementBatch](ctx, s, "shard_movement_batches", string(id), expected, tr, core.ErrorCodeRegistryConflict)
}

func loadConnRecord[T any](ctx context.Context, conn *sql.Conn, table, key string) (*T, error) {
	var data string
	err := conn.QueryRowContext(ctx, "SELECT record_json FROM "+table+" WHERE record_key=?", key).Scan(&data)
	if err != nil {
		return nil, err
	}
	var record T
	if err := json.Unmarshal([]byte(data), &record); err != nil {
		return nil, err
	}
	return &record, nil
}

func putConnRecord(ctx context.Context, conn *sql.Conn, table, key string, record any) error {
	encoded, err := encodeRecord(record)
	if err != nil {
		return err
	}
	_, err = conn.ExecContext(ctx, upsertSQL(table), key, encoded, recordVersionOf(record), stateOf(record), time.Now().UnixMilli())
	return err
}

// CommitMovement atomically completes movement and advances the placement owner
// epoch in the same SQLite control-plane transaction. Phase 1 validates the
// durable state/preconditions and supports idempotent terminal lookup.
func (s *EmbeddedStore) CommitMovement(ctx context.Context, req core.MovementCommitRequest) (*core.MovementCommitResult, error) {
	var result *core.MovementCommitResult
	err := s.writeTx(ctx, func(conn *sql.Conn) error {
		movement, err := loadConnRecord[core.MovementRecord](ctx, conn, "movements", string(req.MovementId))
		if err != nil {
			return err
		}
		placement, err := loadConnRecord[core.PlacementRecord](ctx, conn, "placements", string(movement.DatabaseId))
		if err != nil {
			return err
		}
		if movement.State == core.MovementCompleted && placement.OwnerEpoch > movement.SourceOwnerEpoch {
			result = &core.MovementCommitResult{Movement: *movement, Placement: *placement, AlreadyCommitted: true}
			return nil
		}
		if movement.RecordVersion != req.ExpectedMovementRecordVersion || placement.RecordVersion != req.ExpectedPlacementRecordVersion {
			return casConflict("sqlite.registry.commitMovement", max64(movement.RecordVersion, placement.RecordVersion))
		}
		if movement.State != core.MovementSwitching || placement.WriteFenceId == nil || placement.SchemaFreezeId == nil {
			return core.NewError(core.ErrorCodeMovementBlocked, "sqlite.registry.commitMovement", "movement is not in switching state with durable write and schema fences", false)
		}
		movement.State = core.MovementCompleted
		movement.UpdatedAt = nowMS()
		movement.RecordVersion++
		placement.State = req.TargetState
		placement.DataReadiness = req.TargetDataReadiness
		placement.OwnerInstanceId = movement.TargetInstanceId
		placement.OwnerEpoch++
		placement.TargetInstanceId = nil
		placement.ActiveMovementId = nil
		placement.WriteFenceId = nil
		placement.WriteFenceSequence = nil
		placement.SchemaFreezeId = nil
		placement.UpdatedAt = nowMS()
		placement.RecordVersion++
		if err := putConnRecord(ctx, conn, "movements", string(movement.MovementId), movement); err != nil {
			return err
		}
		if err := putConnRecord(ctx, conn, "placements", string(placement.DatabaseId), placement); err != nil {
			return err
		}
		result = &core.MovementCommitResult{Movement: *movement, Placement: *placement}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

// CommitShardBatch atomically commits batch state and assignment generation for
// the embedded single-process reference store.
func (s *EmbeddedStore) CommitShardBatch(ctx context.Context, req core.ShardBatchCommitRequest) (*core.ShardBatchCommitResult, error) {
	var result *core.ShardBatchCommitResult
	err := s.writeTx(ctx, func(conn *sql.Conn) error {
		batch, err := loadConnRecord[core.ShardMovementBatch](ctx, conn, "shard_movement_batches", string(req.BatchId))
		if err != nil {
			return err
		}
		key := assignmentKey("", 0)
		_ = key
		// Embedded static mode has no redistribution; the batch itself carries the
		// shard range. Locate the first matching assignment by scanning because its
		// namespace is not present in the commit request contract.
		rows, err := conn.QueryContext(ctx, "SELECT record_json FROM shard_assignments")
		if err != nil {
			return err
		}
		var assignments []core.ShardAssignment
		for rows.Next() {
			var data string
			if err := rows.Scan(&data); err != nil {
				rows.Close()
				return err
			}
			var item core.ShardAssignment
			if err := json.Unmarshal([]byte(data), &item); err != nil {
				rows.Close()
				return err
			}
			if item.ShardId == batch.FirstShardId {
				assignments = append(assignments, item)
			}
		}
		rows.Close()
		if len(assignments) != 1 {
			return core.NewError(core.ErrorCodeRegistryConflict, "sqlite.registry.commitShardBatch", "shard assignment is absent or ambiguous", false)
		}
		assignment := assignments[0]
		if batch.State == core.ShardMovementBatchCommitted {
			result = &core.ShardBatchCommitResult{Batch: *batch, Assignment: assignment, AlreadyCommitted: true}
			return nil
		}
		if batch.RecordVersion != req.ExpectedBatchRecordVersion || assignment.Generation != req.ExpectedAssignmentGeneration {
			return casConflict("sqlite.registry.commitShardBatch", batch.RecordVersion)
		}
		batch.State = core.ShardMovementBatchCommitted
		batch.UpdatedAt = nowMS()
		batch.RecordVersion++
		assignment.OwnerInstanceId = batch.TargetInstanceId
		assignment.Generation++
		assignment.State = core.ShardAssignmentActive
		assignment.TargetInstanceId = nil
		assignment.ActiveBatchId = nil
		assignment.UpdatedAt = nowMS()
		assignment.RecordVersion++
		if err := putConnRecord(ctx, conn, "shard_movement_batches", string(batch.BatchId), batch); err != nil {
			return err
		}
		if err := putConnRecord(ctx, conn, "shard_assignments", assignmentKey(assignment.NamespaceId, uint32(assignment.ShardId)), &assignment); err != nil {
			return err
		}
		result = &core.ShardBatchCommitResult{Batch: *batch, Assignment: assignment}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

var _ core.TenantDirectory = (*EmbeddedStore)(nil)
var _ core.OwnershipStore = (*EmbeddedStore)(nil)

// Ensure impossible SQL errors are preserved rather than mapped to success.
var errRegistryImpossible = errors.New("impossible embedded registry state")

func registryInvariant(err error) error {
	if err == nil {
		return errRegistryImpossible
	}
	return fmt.Errorf("embedded registry invariant: %w", err)
}
