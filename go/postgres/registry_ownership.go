package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/jackc/pgx/v5"
)

func assignmentKey(namespaceID string, shardID uint32) string {
	return namespaceID + "/" + strconv.FormatUint(uint64(shardID), 10)
}
func physicalShardKey(namespaceID string, index uint32) string {
	return namespaceID + "/" + strconv.FormatUint(uint64(index), 10)
}

func (s *Registry) GetPlacementNamespace(ctx context.Context, id string) (*core.PlacementNamespace, error) {
	return loadRecord[core.PlacementNamespace](ctx, s.pool, "placement_namespaces", id, core.ErrorCodeOwnerNotFound)
}
func (s *Registry) CreatePlacementNamespace(ctx context.Context, record core.PlacementNamespace, idem string) (*core.PlacementNamespace, error) {
	return createRecord(ctx, s, "placement_namespaces", record.NamespaceId, "placement-namespace:"+record.NamespaceId, idem, &record, nil)
}
func (s *Registry) GetShardAssignment(ctx context.Context, ns string, shard uint32) (*core.ShardAssignment, error) {
	return loadRecord[core.ShardAssignment](ctx, s.pool, "shard_assignments", assignmentKey(ns, shard), core.ErrorCodeOwnerNotFound)
}
func (s *Registry) InitializeShardAssignment(ctx context.Context, record core.ShardAssignment, idem string) (*core.ShardAssignment, error) {
	return createRecord(ctx, s, "shard_assignments", assignmentKey(record.NamespaceId, uint32(record.ShardId)), "shard-assignment:"+record.NamespaceId, idem, &record, nil)
}
func (s *Registry) CompareAndSwapShardAssignment(ctx context.Context, ns string, shard uint32, expected int64, tr core.Transition) (*core.ShardAssignment, error) {
	return casRecord[core.ShardAssignment](ctx, s, "shard_assignments", assignmentKey(ns, shard), expected, tr, core.ErrorCodeOwnerNotFound)
}
func (s *Registry) ListShardAssignments(ctx context.Context, filter core.ShardAssignmentFilter, page core.PageRequest) (*core.Page[core.ShardAssignment], error) {
	return listRecords(ctx, s.pool, "shard_assignments", func(r *core.ShardAssignment) bool {
		if filter.NamespaceId != nil && r.NamespaceId != *filter.NamespaceId {
			return false
		}
		if filter.Owner != nil && r.OwnerInstanceId != *filter.Owner {
			return false
		}
		return matchStrings(r.State, filter.States)
	}, page)
}

func (s *Registry) GetPhysicalShard(ctx context.Context, ns string, index uint32) (*core.PhysicalShardRecord, error) {
	return loadRecord[core.PhysicalShardRecord](ctx, s.pool, "physical_shards", physicalShardKey(ns, index), core.ErrorCodeOwnerNotFound)
}
func (s *Registry) CreatePhysicalShard(ctx context.Context, record core.PhysicalShardRecord, idem string) (*core.PhysicalShardRecord, error) {
	return createRecord(ctx, s, "physical_shards", physicalShardKey(record.NamespaceId, uint32(record.PhysicalShardIndex)), "physical-shard:"+record.NamespaceId, idem, &record, nil)
}
func (s *Registry) CompareAndSwapPhysicalShard(ctx context.Context, ns string, index uint32, expected int64, tr core.Transition) (*core.PhysicalShardRecord, error) {
	return casRecord[core.PhysicalShardRecord](ctx, s, "physical_shards", physicalShardKey(ns, index), expected, tr, core.ErrorCodeOwnerNotFound)
}
func (s *Registry) ListPhysicalShards(ctx context.Context, filter core.PhysicalShardFilter, page core.PageRequest) (*core.Page[core.PhysicalShardRecord], error) {
	return listRecords(ctx, s.pool, "physical_shards", func(r *core.PhysicalShardRecord) bool {
		if filter.NamespaceId != nil && r.NamespaceId != *filter.NamespaceId {
			return false
		}
		return matchStrings(r.State, filter.States)
	}, page)
}

func (s *Registry) GetPlacement(ctx context.Context, id core.DatabaseId) (*core.PlacementRecord, error) {
	return loadRecord[core.PlacementRecord](ctx, s.pool, "placements", string(id), core.ErrorCodeOwnerNotFound)
}
func placementActivationBarrierMutationError(op string, version int64) *core.Error {
	err := core.NewError(core.ErrorCodeRegistryConflict, op, "placement activation barriers are reserved for atomic direct provisioning", false).WithBackend(core.ErrorBackendRegistry)
	if version > 0 {
		err = err.WithRecordVersion(version)
	}
	return err
}

func validatePlacementHasNoActivationBarrier(op string, record *core.PlacementRecord) error {
	if record.ActivationBarrierBatchId != nil {
		return placementActivationBarrierMutationError(op, record.RecordVersion)
	}
	return nil
}

func (s *Registry) CreatePlacement(ctx context.Context, record core.PlacementRecord, idem string) (*core.PlacementRecord, error) {
	op := "postgres.registry.createPlacement"
	if err := validatePlacementHasNoActivationBarrier(op, &record); err != nil {
		return nil, err
	}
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
func (s *Registry) CompareAndSwapPlacement(ctx context.Context, id core.DatabaseId, expected int64, tr core.Transition) (*core.PlacementRecord, error) {
	op := "postgres.registry.compareAndSwapPlacement"
	if tr.Evidence != nil {
		if _, mutatesBarrier := tr.Evidence["activationBarrierBatchId"]; mutatesBarrier {
			return nil, placementActivationBarrierMutationError(op, 0)
		}
	}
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
	updated, err := casRecordWithValidation[core.PlacementRecord](ctx, s, "placements", string(id), expected, tr, core.ErrorCodeOwnerNotFound, func(record *core.PlacementRecord) error {
		return validatePlacementHasNoActivationBarrier(op, record)
	})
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
func (s *Registry) ResolvePlacement(ctx context.Context, id core.DatabaseId) (*core.PlacementRecord, error) {
	// The single-row read is inherently consistent for the one-authority record in
	// the embedded store; distributed stores must use their snapshot/CAS primitive.
	return s.GetPlacement(ctx, id)
}
func (s *Registry) ListPlacements(ctx context.Context, filter core.PlacementFilter, page core.PageRequest) (*core.Page[core.PlacementRecord], error) {
	return listRecords(ctx, s.pool, "placements", func(r *core.PlacementRecord) bool {
		if filter.OwnerInstanceId != nil && r.OwnerInstanceId != *filter.OwnerInstanceId {
			return false
		}
		if filter.TenantKey != nil && (r.TenantKey == nil || *r.TenantKey != *filter.TenantKey) {
			return false
		}
		return matchStrings(r.State, filter.States)
	}, page)
}

func (s *Registry) CreateMovement(ctx context.Context, record core.MovementRecord, idem string) (*core.MovementRecord, error) {
	return createRecord(ctx, s, "movements", string(record.MovementId), "movement:"+string(record.DatabaseId), idem, &record, nil)
}
func (s *Registry) GetMovement(ctx context.Context, id core.MovementId) (*core.MovementRecord, error) {
	return loadRecord[core.MovementRecord](ctx, s.pool, "movements", string(id), core.ErrorCodeMovementBlocked)
}
func (s *Registry) CompareAndSwapMovement(ctx context.Context, id core.MovementId, expected int64, tr core.Transition) (*core.MovementRecord, error) {
	return casRecord[core.MovementRecord](ctx, s, "movements", string(id), expected, tr, core.ErrorCodeMovementBlocked)
}
func (s *Registry) ListMovements(ctx context.Context, filter core.MovementFilter, page core.PageRequest) (*core.Page[core.MovementRecord], error) {
	return listRecords(ctx, s.pool, "movements", func(r *core.MovementRecord) bool {
		if filter.DatabaseId != nil && r.DatabaseId != *filter.DatabaseId {
			return false
		}
		if filter.BatchId != nil && (r.BatchId == nil || *r.BatchId != *filter.BatchId) {
			return false
		}
		return matchStrings(r.State, filter.States)
	}, page)
}

func (s *Registry) CreateRedistributionPlan(ctx context.Context, record core.RedistributionPlan, idem string) (*core.RedistributionPlan, error) {
	return createRecord(ctx, s, "redistribution_plans", string(record.PlanId), "redistribution-plan:"+record.NamespaceId, idem, &record, nil)
}
func (s *Registry) GetRedistributionPlan(ctx context.Context, id core.PlanId) (*core.RedistributionPlan, error) {
	return loadRecord[core.RedistributionPlan](ctx, s.pool, "redistribution_plans", string(id), core.ErrorCodeRegistryConflict)
}
func (s *Registry) ListRedistributionPlans(ctx context.Context, filter core.RedistributionPlanFilter, page core.PageRequest) (*core.Page[core.RedistributionPlan], error) {
	return listRecords(ctx, s.pool, "redistribution_plans", func(r *core.RedistributionPlan) bool {
		if filter.NamespaceId != nil && r.NamespaceId != *filter.NamespaceId {
			return false
		}
		return matchStrings(r.State, filter.States)
	}, page)
}
func (s *Registry) CompareAndSwapRedistributionPlan(ctx context.Context, id core.PlanId, expected int64, tr core.Transition) (*core.RedistributionPlan, error) {
	return casRecord[core.RedistributionPlan](ctx, s, "redistribution_plans", string(id), expected, tr, core.ErrorCodeRegistryConflict)
}
func (s *Registry) CreateShardMovementBatch(ctx context.Context, record core.ShardMovementBatch, idem string) (*core.ShardMovementBatch, error) {
	return createRecord(ctx, s, "shard_movement_batches", string(record.BatchId), "shard-movement-batch:"+string(record.PlanId), idem, &record, nil)
}
func (s *Registry) GetShardMovementBatch(ctx context.Context, id core.BatchId) (*core.ShardMovementBatch, error) {
	return loadRecord[core.ShardMovementBatch](ctx, s.pool, "shard_movement_batches", string(id), core.ErrorCodeRegistryConflict)
}
func (s *Registry) ListShardMovementBatches(ctx context.Context, filter core.ShardMovementBatchFilter, page core.PageRequest) (*core.Page[core.ShardMovementBatch], error) {
	return listRecords(ctx, s.pool, "shard_movement_batches", func(r *core.ShardMovementBatch) bool {
		if filter.PlanId != nil && r.PlanId != *filter.PlanId {
			return false
		}
		return matchStrings(r.State, filter.States)
	}, page)
}
func (s *Registry) CompareAndSwapShardMovementBatch(ctx context.Context, id core.BatchId, expected int64, tr core.Transition) (*core.ShardMovementBatch, error) {
	return casRecord[core.ShardMovementBatch](ctx, s, "shard_movement_batches", string(id), expected, tr, core.ErrorCodeRegistryConflict)
}

func loadConnRecord[T any](ctx context.Context, conn *registryConn, table, key string) (*T, error) {
	var data []byte
	err := conn.QueryRowContext(ctx, "SELECT document FROM tenantdb_registry.canonical_records WHERE record_table=? AND record_key=? FOR UPDATE", table, key).Scan(&data)
	if err != nil {
		return nil, err
	}
	var record T
	if err := json.Unmarshal(data, &record); err != nil {
		return nil, err
	}
	return &record, nil
}

func putConnRecord(ctx context.Context, conn *registryConn, table, key string, record any) error {
	return putRegistryTxRecord(ctx, conn.tx, table, key, record)
}

// CommitMovement atomically completes movement and advances the placement owner
// epoch in the same SQLite control-plane transaction. It is the single authority
// transition: target activation evidence, fence lineage, movement state, artifact
// purpose, CAS versions, and owner epoch all become durable or none do.
func (s *Registry) CommitMovement(ctx context.Context, req core.MovementCommitRequest) (*core.MovementCommitResult, error) {
	var result *core.MovementCommitResult
	err := s.writeTx(ctx, func(conn *registryConn) error {
		movement, err := loadConnRecord[core.MovementRecord](ctx, conn, "movements", string(req.MovementId))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return typedNotFound(core.ErrorCodeMovementBlocked, "postgres.registry.commitMovement", "movement record not found")
			}
			return err
		}
		placement, err := loadConnRecord[core.PlacementRecord](ctx, conn, "placements", string(movement.DatabaseId))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return typedNotFound(core.ErrorCodeOwnerNotFound, "postgres.registry.commitMovement", "placement record not found")
			}
			return err
		}
		if movement.State == core.MovementCompleted {
			if err := validateCompletedMovementRetry("postgres.registry.commitMovement", req, movement, placement); err != nil {
				return err
			}
			if placement.OwnerInstanceId == movement.TargetInstanceId && placement.OwnerEpoch > movement.SourceOwnerEpoch {
				result = &core.MovementCommitResult{Movement: *movement, Placement: *placement, AlreadyCommitted: true}
				return nil
			}
			return core.NewError(core.ErrorCodeRegistryConflict, "postgres.registry.commitMovement", "completed movement does not match placement authority", false).WithRecordVersion(placement.RecordVersion)
		}
		if movement.RecordVersion != req.ExpectedMovementRecordVersion || placement.RecordVersion != req.ExpectedPlacementRecordVersion {
			return casConflict("postgres.registry.commitMovement", max64(movement.RecordVersion, placement.RecordVersion))
		}
		if err := validateMovementCommitEvidence(ctx, conn, req, movement, placement); err != nil {
			return err
		}
		if movement.Evidence == nil {
			movement.Evidence = core.JSONObject{}
		}
		for key, value := range req.HandoffEvidence {
			movement.Evidence[key] = value
		}
		movement.State = core.MovementCompleted
		movement.UpdatedAt = nowMS()
		movement.RecordVersion++
		placement.State = core.PlacementActive
		placement.DataReadiness = req.TargetDataReadiness
		placement.OwnerInstanceId = movement.TargetInstanceId
		placement.OwnerEpoch++
		advancePlacementGenerationOnCommit(placement)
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

func validateCompletedMovementRetry(op string, req core.MovementCommitRequest, movement *core.MovementRecord, placement *core.PlacementRecord) error {
	conflict := func(message string) error {
		return core.NewError(core.ErrorCodeRegistryConflict, op, message, false).WithRecordVersion(movement.RecordVersion)
	}
	if req.FinalArtifactId != nil && (movement.FinalArtifactId == nil || *req.FinalArtifactId != *movement.FinalArtifactId) {
		return conflict("completed movement retry final artifact does not match terminal commit evidence")
	}
	if req.SchemaFreezeId != nil && (movement.SchemaFreezeId == nil || *req.SchemaFreezeId != *movement.SchemaFreezeId) {
		return conflict("completed movement retry schema freeze does not match terminal commit evidence")
	}
	if req.WriteFenceId != nil && (movement.WriteFenceId == nil || *req.WriteFenceId != *movement.WriteFenceId) {
		return conflict("completed movement retry write fence does not match terminal commit evidence")
	}
	if req.TargetState != placement.State || req.TargetDataReadiness != placement.DataReadiness {
		return conflict("completed movement retry target state/readiness does not match terminal placement evidence")
	}
	if req.FinalManifestSha256 != nil && movement.Evidence != nil {
		if digest, ok := movement.Evidence["finalArtifactSha256"].(string); ok && digest != *req.FinalManifestSha256 {
			return conflict("completed movement retry manifest digest does not match terminal evidence")
		}
	}
	return nil
}

func advancePlacementGenerationOnCommit(placement *core.PlacementRecord) {
	// Commit advances ownerEpoch first. A placement without an independent
	// generation inherits that already-advanced epoch; an explicit generation
	// advances monotonically in its own sequence.
	next := placement.OwnerEpoch
	if placement.PlacementGeneration != nil {
		next = *placement.PlacementGeneration + 1
	}
	placement.PlacementGeneration = &next
}

func evidenceBool(obj core.JSONObject, names ...string) bool {
	for _, name := range names {
		if value, ok := obj[name]; ok {
			switch typed := value.(type) {
			case bool:
				if typed {
					return true
				}
			case string:
				if typed == "true" {
					return true
				}
			}
		}
	}
	return false
}

func sameOptionalString[T ~string](label string, a, b *T) error {
	if a == nil || b == nil {
		return core.NewError(core.ErrorCodeMovementBlocked, "postgres.registry.commitMovement", label+" evidence is incomplete", false)
	}
	if *a != *b {
		return core.NewError(core.ErrorCodeMovementBlocked, "postgres.registry.commitMovement", label+" evidence does not match durable lineage", false)
	}
	return nil
}

func artifactLocatorEvidence(locator core.ArtifactLocator) core.JSONObject {
	out := core.JSONObject{}
	for _, key := range []string{"purpose", "coverage", "movementId", "writeFenceId", "writeFenceSequence"} {
		if value, ok := locator[key]; ok {
			out[key] = value
		}
	}
	if nested, ok := locator["metadata"]; ok {
		switch object := nested.(type) {
		case map[string]any:
			for key, value := range object {
				out[key] = value
			}
		case core.JSONObject:
			for key, value := range object {
				out[key] = value
			}
		}
	}
	return out
}

func evidenceString(obj core.JSONObject, key string) (string, bool) {
	value, ok := obj[key].(string)
	return value, ok && value != ""
}

func artifactEvidenceInt64(obj core.JSONObject, key string) (int64, bool) {
	switch value := obj[key].(type) {
	case string:
		n, err := strconv.ParseInt(value, 10, 64)
		return n, err == nil
	case int64:
		return value, true
	case int:
		return int64(value), true
	case float64:
		if value >= -9223372036854775808 && value <= 9223372036854775807 && value == float64(int64(value)) {
			return int64(value), true
		}
	}
	return 0, false
}

func validateMovementCommitEvidence(ctx context.Context, conn *registryConn, req core.MovementCommitRequest, movement *core.MovementRecord, placement *core.PlacementRecord) error {
	op := "postgres.registry.commitMovement"
	blocked := func(message string) error {
		return core.NewError(core.ErrorCodeMovementBlocked, op, message, false).WithOwnerEpoch(placement.OwnerEpoch).WithRecordVersion(placement.RecordVersion)
	}
	if movement.State != core.MovementSwitching {
		return blocked("movement is not in switching state")
	}
	if placement.ActiveMovementId == nil || *placement.ActiveMovementId != movement.MovementId {
		return blocked("placement does not name the committing movement")
	}
	if placement.TargetInstanceId == nil || *placement.TargetInstanceId != movement.TargetInstanceId {
		return blocked("placement target does not match movement target")
	}
	if placement.OwnerInstanceId != movement.SourceInstanceId || placement.OwnerEpoch != movement.SourceOwnerEpoch {
		return blocked("placement source authority or epoch does not match movement")
	}
	restoreFailover := movement.Kind == core.MovementKindRestoreFailover && movement.SourceParticipation == core.SourceParticipationAttestedSourceDeath
	if restoreFailover {
		if placement.State != core.PlacementMovingOut && placement.State != core.PlacementRestoring && placement.State != core.PlacementQuiesced {
			return blocked("restore failover source placement does not match movement authority")
		}
	} else if placement.State != core.PlacementQuiesced && placement.State != core.PlacementMovingIn && placement.State != core.PlacementRestoring {
		return blocked("source placement is not durably quiesced for commit")
	}
	if restoreFailover {
		source, sourceErr := loadConnRecord[core.InstanceRecord](ctx, conn, "instance_records", string(movement.SourceInstanceId))
		if sourceErr != nil || source.State != core.InstanceDecommissioned || source.Metadata == nil {
			return blocked("restore failover lacks durable source-death attestation")
		}
		evidence, ok := source.Metadata["decommissionAttestation"].(map[string]any)
		if !ok || evidence["kind"] == string(core.AttestationHeartbeatTimeoutSuspect) || evidence["reversible"] != false {
			return blocked("restore failover attestation is not accepted high-assurance source-death evidence")
		}
		if expiresText, hasExpiry := evidence["expiresAt"].(string); hasExpiry && expiresText != "" {
			expiresAt, parseErr := time.Parse(time.RFC3339Nano, expiresText)
			if parseErr != nil || !nowMS().Before(expiresAt.UTC()) {
				return blocked("restore failover attestation is expired or malformed")
			}
		}
		if req.TargetDataReadiness != core.DataReadinessRestoreVerified {
			return blocked("restore failover requires restore-verified readiness")
		}
	} else {
		if placement.WriteFenceId == nil || movement.WriteFenceId == nil || req.WriteFenceId == nil || *placement.WriteFenceId != *movement.WriteFenceId || *req.WriteFenceId != *movement.WriteFenceId {
			return blocked("write fence evidence is absent or inconsistent")
		}
		if placement.WriteFenceSequence == nil || req.WriteFenceSequence == nil || *placement.WriteFenceSequence != *req.WriteFenceSequence {
			return blocked("write fence sequence evidence is absent or inconsistent")
		}
		if placement.SchemaFreezeId == nil || movement.SchemaFreezeId == nil || req.SchemaFreezeId == nil || *placement.SchemaFreezeId != *movement.SchemaFreezeId || *req.SchemaFreezeId != *movement.SchemaFreezeId {
			return blocked("schema freeze evidence is absent or inconsistent")
		}
	}
	if req.TargetState != core.PlacementActive {
		return blocked("movement commit target state must be active")
	}
	if movement.Kind == core.MovementKindSameStorageHandoff {
		if req.TargetDataReadiness != core.DataReadinessHandoffClosed {
			return blocked("same-storage handoff requires handoff-closed readiness")
		}
		if !evidenceBool(req.HandoffEvidence, "verifiedClose", "verified-close", "resourceReleaseVerified", "closeVerified") {
			return blocked("same-storage handoff lacks verified resource-release evidence")
		}
		return nil
	}
	if req.TargetDataReadiness != core.DataReadinessCopyVerified && req.TargetDataReadiness != core.DataReadinessRestoreVerified {
		return blocked("copy movement requires copy-verified or restore-verified readiness")
	}
	if movement.FinalArtifactId == nil || req.FinalArtifactId == nil || *movement.FinalArtifactId != *req.FinalArtifactId {
		return blocked("complete post-freeze final artifact identity is absent or inconsistent")
	}
	artifact, err := loadConnRecord[core.ArtifactRecord](ctx, conn, "artifact_records", string(*req.FinalArtifactId))
	if errors.Is(err, pgx.ErrNoRows) {
		return blocked("final movement artifact is not cataloged")
	}
	if err != nil {
		return err
	}
	if artifact.Purpose == core.ArtifactPurposeMovementPrefetch {
		return core.NewError(core.ErrorCodeTransferFailed, op, "prefetch artifacts are non-authoritative and can never activate a target", false).WithOwnerEpoch(placement.OwnerEpoch).WithRecordVersion(placement.RecordVersion)
	}
	if restoreFailover {
		if artifact.Purpose != core.ArtifactPurposeMovementFinal && artifact.Purpose != core.ArtifactPurposeBackup && artifact.Purpose != core.ArtifactPurposeArchive {
			return core.NewError(core.ErrorCodeTransferFailed, op, "restore failover artifact is not an authoritative movement/backup/archive artifact", false).WithOwnerEpoch(placement.OwnerEpoch).WithRecordVersion(placement.RecordVersion)
		}
		if artifact.Coverage != core.ArtifactCoverageCompletePostFreeze && artifact.Coverage != core.ArtifactCoverageConsistentSnapshot && artifact.Coverage != core.ArtifactCoverageArchivePoint {
			return core.NewError(core.ErrorCodeTransferFailed, op, "restore failover artifact coverage cannot establish an RPO restoration point", false).WithOwnerEpoch(placement.OwnerEpoch).WithRecordVersion(placement.RecordVersion)
		}
	} else {
		if artifact.Purpose != core.ArtifactPurposeMovementFinal {
			return core.NewError(core.ErrorCodeTransferFailed, op, "commit artifact is not a movement-final artifact", false).WithOwnerEpoch(placement.OwnerEpoch).WithRecordVersion(placement.RecordVersion)
		}
		if artifact.Coverage != core.ArtifactCoverageCompletePostFreeze {
			return core.NewError(core.ErrorCodeTransferFailed, op, "commit artifact is not complete-post-freeze authoritative coverage", false).WithOwnerEpoch(placement.OwnerEpoch).WithRecordVersion(placement.RecordVersion)
		}
	}
	if artifact.State != core.ArtifactStateAvailable {
		return blocked("final movement artifact is not validated/available")
	}
	if artifact.DatabaseId == nil || *artifact.DatabaseId != movement.DatabaseId {
		return blocked("final artifact database lineage does not match movement")
	}
	artifactEvidence := artifactLocatorEvidence(artifact.Locator)
	if !restoreFailover {
		// Cataloged artifact lineage is part of the commit proof. A digest alone
		// cannot prove that these bytes were produced after this movement's write
		// fence; require the same movement/fence lineage TypeScript validates.
		coverage, coverageOK := evidenceString(artifactEvidence, "coverage")
		if !coverageOK || coverage != string(core.ArtifactCoverageCompletePostFreeze) {
			return blocked("final artifact catalog coverage evidence is not complete-post-freeze")
		}
		artifactMovement, movementOK := evidenceString(artifactEvidence, "movementId")
		if !movementOK || artifactMovement != string(movement.MovementId) {
			return blocked("final artifact movement lineage does not match the committing movement")
		}
		artifactFence, fenceOK := evidenceString(artifactEvidence, "writeFenceId")
		if !fenceOK || movement.WriteFenceId == nil || artifactFence != string(*movement.WriteFenceId) {
			return blocked("final artifact write-fence lineage does not match the committing fence")
		}
		artifactFenceSeq, seqOK := artifactEvidenceInt64(artifactEvidence, "writeFenceSequence")
		if !seqOK || req.WriteFenceSequence == nil || artifactFenceSeq != *req.WriteFenceSequence {
			return blocked("final artifact write-fence sequence lineage does not match the committing fence")
		}
	}
	if req.FinalManifestSha256 == nil || artifact.ManifestSha256 == "" || artifact.ManifestSha256 != *req.FinalManifestSha256 {
		return blocked("final artifact manifest digest is absent or does not match catalog evidence")
	}
	return nil
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func directProvisionReadinessVerified(readiness core.DataReadiness) bool {
	switch readiness {
	case core.DataReadinessLocalReady, core.DataReadinessCopyVerified, core.DataReadinessRestoreVerified:
		return true
	default:
		return false
	}
}

func validateDirectProvisionedPlacementForBatch(op string, batch *core.ShardMovementBatch, placement *core.PlacementRecord) error {
	if placement.OwnerInstanceId != batch.TargetInstanceId {
		return core.NewError(core.ErrorCodeMovementBlocked, op, "direct-provisioned placement does not belong to the batch target", false).WithRecordVersion(batch.RecordVersion)
	}
	if placement.State != core.PlacementInactive && placement.State != core.PlacementProvisioning {
		return core.NewError(core.ErrorCodeMovementBlocked, op, "direct-provisioned placement is not inactive/provisioning", false).WithRecordVersion(batch.RecordVersion)
	}
	if !directProvisionReadinessVerified(placement.DataReadiness) {
		return core.NewError(core.ErrorCodeMovementBlocked, op, "direct-provisioned placement lacks verified data readiness", false).WithRecordVersion(batch.RecordVersion)
	}
	if placement.ActivationBarrierBatchId == nil || *placement.ActivationBarrierBatchId != batch.BatchId {
		return core.NewError(core.ErrorCodeMovementBlocked, op, "direct-provisioned placement activation barrier does not match batch", false).WithRecordVersion(batch.RecordVersion)
	}
	return nil
}

// CreateDirectProvisionedPlacement atomically creates the inactive/provisioning
// target placement and appends its directProvisioned item to the governing
// shard batch. The two records must advance together: a placement without a
// batch item could bypass commit validation, while a batch item without the
// placement would make the batch permanently uncommitable.
func (s *Registry) CreateDirectProvisionedPlacement(ctx context.Context, record core.PlacementRecord, idempotencyKey string) (*core.DirectProvisionedPlacementResult, error) {
	op := "postgres.registry.createDirectProvisionedPlacement"
	if err := record.Validate(); err != nil {
		return nil, err
	}
	if err := record.State.Validate(); err != nil {
		return nil, err
	}
	if err := record.DataReadiness.Validate(); err != nil {
		return nil, err
	}
	var result *core.DirectProvisionedPlacementResult
	err := s.writeTx(ctx, func(conn *registryConn) error {
		blocked := func(message string, version int64) error {
			return core.NewError(core.ErrorCodeRegistryConflict, op, message, false).WithBackend(core.ErrorBackendRegistry).WithRecordVersion(version)
		}
		if record.ActivationBarrierBatchId == nil {
			return blocked("direct-provisioned placement lacks its activation barrier batch", record.RecordVersion)
		}
		batchID := *record.ActivationBarrierBatchId
		batch, err := loadConnRecord[core.ShardMovementBatch](ctx, conn, "shard_movement_batches", string(batchID))
		if errors.Is(err, pgx.ErrNoRows) {
			return typedNotFound(core.ErrorCodeRegistryConflict, op, "activation barrier shard batch not found")
		}
		if err != nil {
			return err
		}
		if batch.State != core.ShardMovementBatchPlanned && batch.State != core.ShardMovementBatchExecuting {
			return blocked("direct provisioning requires a planned/executing shard batch", batch.RecordVersion)
		}
		if record.OwnerInstanceId != batch.TargetInstanceId || record.ShardId < batch.FirstShardId || record.ShardId >= batch.FirstShardId+batch.ShardCount {
			return blocked("direct-provisioned placement does not belong to the batch target/range", batch.RecordVersion)
		}
		if record.State != core.PlacementInactive && record.State != core.PlacementProvisioning {
			return blocked("direct-provisioned placement must start inactive/provisioning", record.RecordVersion)
		}
		if !directProvisionReadinessVerified(record.DataReadiness) {
			return blocked("direct-provisioned placement must carry verified data readiness", record.RecordVersion)
		}
		plan, err := loadConnRecord[core.RedistributionPlan](ctx, conn, "redistribution_plans", string(batch.PlanId))
		if err != nil {
			return err
		}
		assignment, err := loadConnRecord[core.ShardAssignment](ctx, conn, "shard_assignments", assignmentKey(plan.NamespaceId, uint32(record.ShardId)))
		if errors.Is(err, pgx.ErrNoRows) {
			return blocked("shard assignment barrier is missing for direct provisioning", 0)
		}
		if err != nil {
			return err
		}
		if assignment.ActiveBatchId == nil || *assignment.ActiveBatchId != batch.BatchId || assignment.TargetInstanceId == nil || *assignment.TargetInstanceId != batch.TargetInstanceId {
			return blocked("shard assignment barrier does not match direct provisioning", assignment.RecordVersion)
		}

		setRecordDefaults(&record)
		if idempotencyKey == "" {
			idempotencyKey = string(record.DatabaseId)
		}
		scope := "direct-placement:" + string(record.DatabaseId)
		var existingTable, existingKey string
		idemErr := conn.QueryRowContext(ctx, "SELECT record_table,record_key FROM tenantdb_registry.idempotency_keys WHERE scope=? AND idempotency_key=?", scope, idempotencyKey).Scan(&existingTable, &existingKey)
		if idemErr == nil {
			if existingTable != "placements" {
				return blocked("direct-provision idempotency key resolved to a different record table", record.RecordVersion)
			}
			existing, loadErr := loadConnRecord[core.PlacementRecord](ctx, conn, existingTable, existingKey)
			if loadErr != nil {
				return loadErr
			}
			currentBatch, batchErr := loadConnRecord[core.ShardMovementBatch](ctx, conn, "shard_movement_batches", string(batchID))
			if batchErr != nil {
				return batchErr
			}
			result = &core.DirectProvisionedPlacementResult{Placement: *existing, Batch: *currentBatch}
			return nil
		}
		if !errors.Is(idemErr, pgx.ErrNoRows) {
			return idemErr
		}
		if _, err := loadConnRecord[core.PlacementRecord](ctx, conn, "placements", string(record.DatabaseId)); err == nil {
			return blocked("placement already exists", record.RecordVersion)
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		for _, item := range batch.Items {
			if item.DatabaseId == record.DatabaseId {
				return blocked("batch already contains database item", batch.RecordVersion)
			}
		}

		placementJSON, err := encodeRecord(&record)
		if err != nil {
			return err
		}
		if err := insertRegistryTxRecord(ctx, conn.tx, "placements", string(record.DatabaseId), placementJSON, &record, op); err != nil {
			return err
		}

		oldBatchVersion := batch.RecordVersion
		batch.Items = append(append([]core.ShardMovementBatchItem(nil), batch.Items...), core.ShardMovementBatchItem{DatabaseId: record.DatabaseId, State: "completed", DirectProvisioned: true})
		batch.UpdatedAt = nowMS()
		batch.RecordVersion++
		batchJSON, err := encodeRecord(batch)
		if err != nil {
			return err
		}
		if err := updateRegistryTxRecordCas(ctx, conn.tx, "shard_movement_batches", string(batch.BatchId), oldBatchVersion, batchJSON, batch, op); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, "INSERT INTO tenantdb_registry.idempotency_keys(scope,idempotency_key,record_table,record_key,created_at_unix_ms) VALUES(?,?,?,?,?)", scope, idempotencyKey, "placements", string(record.DatabaseId), time.Now().UnixMilli()); err != nil {
			return err
		}
		result = &core.DirectProvisionedPlacementResult{Placement: record, Batch: *batch}
		return nil
	})
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	return result, nil
}

// CommitShardBatch atomically commits batch state, every virtual shard in the
// batch range, and every direct-provision activation barrier governed by that
// batch. For sqlite-query shardCount=G, all G assignments advance in the same
// transaction; the first assignment is returned as representative evidence.
func (s *Registry) CommitShardBatch(ctx context.Context, req core.ShardBatchCommitRequest) (*core.ShardBatchCommitResult, error) {
	var result *core.ShardBatchCommitResult
	err := s.writeTx(ctx, func(conn *registryConn) error {
		committed, err := s.commitShardBatchTx(ctx, conn, req)
		if err != nil {
			return err
		}
		result = committed
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (s *Registry) commitShardBatchTx(ctx context.Context, conn *registryConn, req core.ShardBatchCommitRequest) (*core.ShardBatchCommitResult, error) {
	op := "postgres.registry.commitShardBatch"
	batch, err := loadConnRecord[core.ShardMovementBatch](ctx, conn, "shard_movement_batches", string(req.BatchId))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, typedNotFound(core.ErrorCodeRegistryConflict, op, "shard movement batch not found")
	}
	if err != nil {
		return nil, err
	}
	namespaceID, assignments, err := loadBatchAssignments(ctx, conn, batch)
	if err != nil {
		return nil, err
	}
	if batch.State == core.ShardMovementBatchCommitted {
		return &core.ShardBatchCommitResult{Batch: *batch, Assignment: assignments[0], AlreadyCommitted: true}, nil
	}
	if batch.RecordVersion != req.ExpectedBatchRecordVersion {
		return nil, casConflict(op, batch.RecordVersion)
	}
	if batch.State != core.ShardMovementBatchCompleting {
		return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "shard batch is not in completing state", false).WithRecordVersion(batch.RecordVersion)
	}
	if batch.AssignmentGeneration != req.ExpectedAssignmentGeneration {
		return nil, casConflict(op, batch.AssignmentGeneration)
	}
	for _, item := range batch.Items {
		if item.DirectProvisioned {
			if item.State != "direct-provisioned" && item.State != "completed" {
				return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "direct-provisioned batch item is not complete", false).WithRecordVersion(batch.RecordVersion)
			}
			placement, err := loadConnRecord[core.PlacementRecord](ctx, conn, "placements", string(item.DatabaseId))
			if errors.Is(err, pgx.ErrNoRows) {
				return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "direct-provisioned batch item placement is missing", false).WithRecordVersion(batch.RecordVersion)
			}
			if err != nil {
				return nil, err
			}
			if err := validateDirectProvisionedPlacementForBatch(op, batch, placement); err != nil {
				return nil, err
			}
			continue
		}
		if item.MovementId == nil {
			return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "copy batch item has no movement identity", false).WithRecordVersion(batch.RecordVersion)
		}
		movement, err := loadConnRecord[core.MovementRecord](ctx, conn, "movements", string(*item.MovementId))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "batch item movement is missing", false).WithRecordVersion(batch.RecordVersion)
		}
		if err != nil {
			return nil, err
		}
		if movement.State != core.MovementCompleted || movement.DatabaseId != item.DatabaseId || movement.TargetInstanceId != batch.TargetInstanceId || movement.BatchId == nil || *movement.BatchId != batch.BatchId || item.State != "completed" {
			return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "batch item movement is not complete for this item, batch, and target", false).WithRecordVersion(batch.RecordVersion)
		}
	}
	for _, assignment := range assignments {
		if assignment.Generation != req.ExpectedAssignmentGeneration || assignment.Generation != batch.AssignmentGeneration {
			return nil, casConflict(op, assignment.Generation)
		}
		if assignment.ActiveBatchId == nil || *assignment.ActiveBatchId != batch.BatchId || assignment.TargetInstanceId == nil || *assignment.TargetInstanceId != batch.TargetInstanceId {
			return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "shard assignment barrier evidence does not match batch", false).WithRecordVersion(assignment.RecordVersion)
		}
	}
	now := nowMS()
	batch.State = core.ShardMovementBatchCommitted
	batch.UpdatedAt = now
	batch.RecordVersion++
	if err := putConnRecord(ctx, conn, "shard_movement_batches", string(batch.BatchId), batch); err != nil {
		return nil, err
	}
	updated := make([]core.ShardAssignment, 0, len(assignments))
	for _, assignment := range assignments {
		assignment.OwnerInstanceId = batch.TargetInstanceId
		assignment.Generation++
		assignment.State = core.ShardAssignmentActive
		assignment.TargetInstanceId = nil
		assignment.ActiveBatchId = nil
		assignment.UpdatedAt = now
		assignment.RecordVersion++
		if err := putConnRecord(ctx, conn, "shard_assignments", assignmentKey(namespaceID, uint32(assignment.ShardId)), &assignment); err != nil {
			return nil, err
		}
		updated = append(updated, assignment)
	}
	if err := clearBatchPlacementBarriers(ctx, conn, batch); err != nil {
		return nil, err
	}
	return &core.ShardBatchCommitResult{Batch: *batch, Assignment: updated[0]}, nil
}

func loadBatchAssignments(ctx context.Context, conn *registryConn, batch *core.ShardMovementBatch) (string, []core.ShardAssignment, error) {
	plan, err := loadConnRecord[core.RedistributionPlan](ctx, conn, "redistribution_plans", string(batch.PlanId))
	if err != nil {
		return "", nil, err
	}
	if err := batch.Validate(); err != nil {
		return "", nil, err
	}
	assignments := make([]core.ShardAssignment, 0, batch.ShardCount)
	for offset := 0; offset < batch.ShardCount; offset++ {
		shardID := uint32(batch.FirstShardId + offset)
		assignment, err := loadConnRecord[core.ShardAssignment](ctx, conn, "shard_assignments", assignmentKey(plan.NamespaceId, shardID))
		if err != nil {
			return "", nil, core.NewError(core.ErrorCodeRegistryConflict, "postgres.registry.batchAssignments", "shard assignment is absent for batch range", false).WithCause(err)
		}
		assignments = append(assignments, *assignment)
	}
	return plan.NamespaceId, assignments, nil
}

func scanConnRecords[T any](ctx context.Context, conn *registryConn, table string) ([]T, error) {
	rows, err := conn.QueryContext(ctx, "SELECT document FROM tenantdb_registry.canonical_records WHERE record_table=? ORDER BY record_key FOR UPDATE", table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]T, 0)
	if err := scanRecord(rows, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func clearBatchPlacementBarriers(ctx context.Context, conn *registryConn, batch *core.ShardMovementBatch) error {
	op := "postgres.registry.commitShardBatch"
	directItems := make(map[core.DatabaseId]core.ShardMovementBatchItem)
	for _, item := range batch.Items {
		if item.DirectProvisioned {
			directItems[item.DatabaseId] = item
		}
	}
	placements, err := scanConnRecords[core.PlacementRecord](ctx, conn, "placements")
	if err != nil {
		return err
	}
	barriered := make([]core.PlacementRecord, 0)
	for _, placement := range placements {
		if placement.ActivationBarrierBatchId == nil || *placement.ActivationBarrierBatchId != batch.BatchId {
			continue
		}
		item, referenced := directItems[placement.DatabaseId]
		if !referenced || (item.State != "direct-provisioned" && item.State != "completed") {
			return core.NewError(core.ErrorCodeMovementBlocked, op, "activation-barrier placement is not a completed direct-provisioned batch item", false).WithRecordVersion(batch.RecordVersion)
		}
		if err := validateDirectProvisionedPlacementForBatch(op, batch, &placement); err != nil {
			return err
		}
		barriered = append(barriered, placement)
	}
	for _, placement := range barriered {
		placement.ActivationBarrierBatchId = nil
		placement.UpdatedAt = nowMS()
		placement.RecordVersion++
		if err := putConnRecord(ctx, conn, "placements", string(placement.DatabaseId), &placement); err != nil {
			return err
		}
	}
	return nil
}

// AbortMovement atomically proves that commit did not occur and only then
// unfreezes the source under the same owner epoch. If ownerEpoch advanced or
// authority moved, the no-commit proof failed and abort is rejected.
func (s *Registry) AbortMovement(ctx context.Context, req core.MovementAbortRequest) (*core.MovementAbortResult, error) {
	var result *core.MovementAbortResult
	err := s.writeTx(ctx, func(conn *registryConn) error {
		aborted, err := abortMovementTx(ctx, conn, req)
		if err != nil {
			return err
		}
		result = aborted
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func abortMovementTx(ctx context.Context, conn *registryConn, req core.MovementAbortRequest) (*core.MovementAbortResult, error) {
	op := "postgres.registry.abortMovement"
	movement, err := loadConnRecord[core.MovementRecord](ctx, conn, "movements", string(req.MovementId))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, typedNotFound(core.ErrorCodeMovementBlocked, op, "movement record not found")
	}
	if err != nil {
		return nil, err
	}
	placement, err := loadConnRecord[core.PlacementRecord](ctx, conn, "placements", string(movement.DatabaseId))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, typedNotFound(core.ErrorCodeOwnerNotFound, op, "placement record not found")
	}
	if err != nil {
		return nil, err
	}
	if movement.State == core.MovementAborted && placement.OwnerInstanceId == movement.SourceInstanceId && placement.OwnerEpoch == movement.SourceOwnerEpoch {
		return &core.MovementAbortResult{Movement: *movement, Placement: *placement, AlreadyAborted: true}, nil
	}
	if movement.RecordVersion != req.ExpectedMovementRecordVersion || placement.RecordVersion != req.ExpectedPlacementRecordVersion {
		return nil, casConflict(op, max64(movement.RecordVersion, placement.RecordVersion))
	}
	if movement.State == core.MovementCompleted || placement.OwnerInstanceId != movement.SourceInstanceId || placement.OwnerEpoch != movement.SourceOwnerEpoch {
		return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "no-commit proof failed; source must never be unfrozen after ownership commit", false).WithOwnerEpoch(placement.OwnerEpoch)
	}
	switch movement.State {
	case core.MovementPlanned, core.MovementInitiated, core.MovementPrefetching, core.MovementQuiescing, core.MovementFinalCopying, core.MovementHandoffClosing, core.MovementVerifying, core.MovementSwitching, core.MovementAborting, core.MovementBlocked, core.MovementFailed:
	default:
		return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "movement state does not admit abort", false)
	}
	if req.WriteFenceId != nil && movement.WriteFenceId != nil && *req.WriteFenceId != *movement.WriteFenceId {
		return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "write fence evidence does not match abort lineage", false)
	}
	if req.SchemaFreezeId != nil && movement.SchemaFreezeId != nil && *req.SchemaFreezeId != *movement.SchemaFreezeId {
		return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "schema freeze evidence does not match abort lineage", false)
	}
	now := nowMS()
	movement.State = core.MovementAborted
	movement.UpdatedAt = now
	movement.RecordVersion++
	if movement.Evidence == nil {
		movement.Evidence = core.JSONObject{}
	}
	movement.Evidence["abortReason"] = req.Reason
	// The source resumes under the same owner epoch only because the atomic
	// registry state above proves commit did not occur. Fences are released as
	// compensating evidence rather than by forging a new ownership generation.
	placement.State = core.PlacementActive
	placement.TargetInstanceId = nil
	placement.ActiveMovementId = nil
	placement.WriteFenceId = nil
	placement.WriteFenceSequence = nil
	placement.SchemaFreezeId = nil
	placement.UpdatedAt = now
	placement.RecordVersion++
	if err := putConnRecord(ctx, conn, "movements", string(movement.MovementId), movement); err != nil {
		return nil, err
	}
	if err := putConnRecord(ctx, conn, "placements", string(placement.DatabaseId), placement); err != nil {
		return nil, err
	}
	return &core.MovementAbortResult{Movement: *movement, Placement: *placement}, nil
}

// AbortShardBatch atomically aborts an uncommitted redistribution batch and
// closes the direct-provisioning race: assignments return to the source under a
// new generation while unactivated barrier-carrying placements are quarantined
// in the control plane and can never become serving evidence.
func (s *Registry) AbortShardBatch(ctx context.Context, req core.ShardBatchAbortRequest) (*core.ShardBatchAbortResult, error) {
	var result *core.ShardBatchAbortResult
	err := s.writeTx(ctx, func(conn *registryConn) error {
		aborted, err := abortShardBatchTx(ctx, conn, req)
		if err != nil {
			return err
		}
		result = aborted
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func abortShardBatchTx(ctx context.Context, conn *registryConn, req core.ShardBatchAbortRequest) (*core.ShardBatchAbortResult, error) {
	op := "postgres.registry.abortShardBatch"
	batch, err := loadConnRecord[core.ShardMovementBatch](ctx, conn, "shard_movement_batches", string(req.BatchId))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, typedNotFound(core.ErrorCodeRegistryConflict, op, "shard movement batch not found")
	}
	if err != nil {
		return nil, err
	}
	namespaceID, assignments, err := loadBatchAssignments(ctx, conn, batch)
	if err != nil {
		return nil, err
	}
	if batch.State == core.ShardMovementBatchAborted {
		return &core.ShardBatchAbortResult{Batch: *batch, Assignment: assignments[0], AlreadyAborted: true}, nil
	}
	if batch.State == core.ShardMovementBatchCommitted {
		return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "committed shard batch cannot be aborted", false).WithRecordVersion(batch.RecordVersion)
	}
	if batch.RecordVersion != req.ExpectedBatchRecordVersion {
		return nil, casConflict(op, batch.RecordVersion)
	}
	if batch.AssignmentGeneration != req.ExpectedAssignmentGeneration {
		return nil, casConflict(op, batch.AssignmentGeneration)
	}
	now := nowMS()
	batch.State = core.ShardMovementBatchAborted
	batch.UpdatedAt = now
	batch.RecordVersion++
	for i := range batch.Items {
		if batch.Items[i].State != "completed" {
			batch.Items[i].State = "aborted"
		}
	}
	if err := putConnRecord(ctx, conn, "shard_movement_batches", string(batch.BatchId), batch); err != nil {
		return nil, err
	}
	var first *core.ShardAssignment
	for _, assignment := range assignments {
		if assignment.Generation != req.ExpectedAssignmentGeneration {
			return nil, casConflict(op, assignment.Generation)
		}
		assignment.OwnerInstanceId = batch.SourceInstanceId
		assignment.Generation++
		assignment.State = core.ShardAssignmentActive
		assignment.TargetInstanceId = nil
		assignment.ActiveBatchId = nil
		assignment.UpdatedAt = now
		assignment.RecordVersion++
		if err := putConnRecord(ctx, conn, "shard_assignments", assignmentKey(namespaceID, uint32(assignment.ShardId)), &assignment); err != nil {
			return nil, err
		}
		if first == nil {
			copy := assignment
			first = &copy
		}
	}
	placements, err := scanConnRecords[core.PlacementRecord](ctx, conn, "placements")
	if err != nil {
		return nil, err
	}
	for _, placement := range placements {
		if placement.ActivationBarrierBatchId == nil || *placement.ActivationBarrierBatchId != batch.BatchId {
			continue
		}
		placement.State = core.PlacementQuarantined
		placement.DataReadiness = core.DataReadinessUnknown
		placement.UpdatedAt = now
		placement.RecordVersion++
		if err := putConnRecord(ctx, conn, "placements", string(placement.DatabaseId), &placement); err != nil {
			return nil, err
		}
	}
	return &core.ShardBatchAbortResult{Batch: *batch, Assignment: *first}, nil
}

var _ core.TenantDirectory = (*Registry)(nil)
var _ core.OwnershipStore = (*Registry)(nil)

// Ensure impossible SQL errors are preserved rather than mapped to success.
var errRegistryImpossible = errors.New("impossible embedded registry state")

func registryInvariant(err error) error {
	if err == nil {
		return errRegistryImpossible
	}
	return fmt.Errorf("embedded registry invariant: %w", err)
}

// StartMovement atomically starts one movement and binds placement authority to
// it. The placement remains serving until FenceMovement; no write/schema fence
// is invented before the durable quiescing transition.
func (s *Registry) StartMovement(ctx context.Context, movement core.MovementRecord) (*core.MovementRecord, error) {
	var result *core.MovementRecord
	err := s.writeTx(ctx, func(conn *registryConn) error {
		if err := movement.Validate(); err != nil {
			return err
		}
		if movement.State != core.MovementInitiated && movement.State != core.MovementPlanned {
			return core.NewError(core.ErrorCodeMovementBlocked, "postgres.registry.createMovement", "movement must start planned/initiated", false)
		}
		if movement.WriteFenceId != nil || movement.SchemaFreezeId != nil {
			return core.NewError(core.ErrorCodeMovementBlocked, "postgres.registry.createMovement", "movement cannot carry fences before durable quiescing", false)
		}
		placement, err := loadConnRecord[core.PlacementRecord](ctx, conn, "placements", string(movement.DatabaseId))
		if errors.Is(err, pgx.ErrNoRows) {
			return typedNotFound(core.ErrorCodeOwnerNotFound, "postgres.registry.createMovement", "placement record not found")
		}
		if err != nil {
			return err
		}
		if placement.OwnerInstanceId != movement.SourceInstanceId || placement.OwnerEpoch != movement.SourceOwnerEpoch {
			return core.NewError(core.ErrorCodeOwnerMoved, "postgres.registry.createMovement", "movement source does not match current placement authority", false).WithOwnerEpoch(placement.OwnerEpoch).WithRecordVersion(placement.RecordVersion)
		}
		if placement.ActiveMovementId != nil || placement.WriteFenceId != nil || placement.ActivationBarrierBatchId != nil || placement.DataReadiness == core.DataReadinessUnknown {
			return core.NewError(core.ErrorCodeMovementBlocked, "postgres.registry.createMovement", "placement does not admit movement initiation", false).WithOwnerEpoch(placement.OwnerEpoch).WithRecordVersion(placement.RecordVersion)
		}
		if placement.State != core.PlacementActive && placement.State != core.PlacementMovingOut {
			return core.NewError(core.ErrorCodeMovementBlocked, "postgres.registry.createMovement", "placement state does not admit movement initiation", false).WithOwnerEpoch(placement.OwnerEpoch).WithRecordVersion(placement.RecordVersion)
		}
		now := nowMS()
		movement.CreatedAt = now
		movement.UpdatedAt = now
		movement.RecordVersion = 1
		target := movement.TargetInstanceId
		placement.TargetInstanceId = &target
		placement.ActiveMovementId = &movement.MovementId
		placement.State = core.PlacementMovingOut
		placement.UpdatedAt = now
		placement.RecordVersion++
		if err := putConnRecord(ctx, conn, "movements", string(movement.MovementId), &movement); err != nil {
			return err
		}
		if err := putConnRecord(ctx, conn, "placements", string(placement.DatabaseId), placement); err != nil {
			return err
		}
		result = &movement
		return nil
	})
	return result, err
}

// FreezeMovementSchema atomically installs the durable schema/DDL freeze while
// the movement remains in its pre-quiescence state. Movement prefetch snapshots
// are allowed only after this barrier exists; write fencing is a separate later
// barrier installed by FenceMovement.
func (s *Registry) FreezeMovementSchema(ctx context.Context, movementID core.MovementId, expectedMovementVersion int64, schemaFreezeID core.FenceId) (*core.MovementRecord, *core.PlacementRecord, error) {
	var movementOut *core.MovementRecord
	var placementOut *core.PlacementRecord
	op := "postgres.registry.freezeMovementSchema"
	err := s.writeTx(ctx, func(conn *registryConn) error {
		movement, err := loadConnRecord[core.MovementRecord](ctx, conn, "movements", string(movementID))
		if errors.Is(err, pgx.ErrNoRows) {
			return typedNotFound(core.ErrorCodeMovementBlocked, op, "movement record not found")
		}
		if err != nil {
			return err
		}
		placement, err := loadConnRecord[core.PlacementRecord](ctx, conn, "placements", string(movement.DatabaseId))
		if err != nil {
			return err
		}
		if movement.RecordVersion != expectedMovementVersion {
			return casConflict(op, movement.RecordVersion)
		}
		if movement.State != core.MovementPlanned && movement.State != core.MovementInitiated {
			return core.NewError(core.ErrorCodeMovementBlocked, op, "schema freeze must be installed before prefetch/quiescence", false).WithRecordVersion(movement.RecordVersion)
		}
		if placement.ActiveMovementId == nil || *placement.ActiveMovementId != movement.MovementId || placement.WriteFenceId != nil {
			return core.NewError(core.ErrorCodeMovementBlocked, op, "placement movement lineage does not admit schema freeze", false)
		}
		if movement.SchemaFreezeId != nil && *movement.SchemaFreezeId != schemaFreezeID {
			return core.NewError(core.ErrorCodeMovementBlocked, op, "movement schema freeze lineage conflict", false)
		}
		if placement.SchemaFreezeId != nil && *placement.SchemaFreezeId != schemaFreezeID {
			return core.NewError(core.ErrorCodeMovementBlocked, op, "placement schema freeze lineage conflict", false)
		}
		now := nowMS()
		movement.SchemaFreezeId = &schemaFreezeID
		movement.UpdatedAt = now
		movement.RecordVersion++
		placement.SchemaFreezeId = &schemaFreezeID
		placement.UpdatedAt = now
		placement.RecordVersion++
		if err := putConnRecord(ctx, conn, "movements", string(movement.MovementId), movement); err != nil {
			return err
		}
		if err := putConnRecord(ctx, conn, "placements", string(placement.DatabaseId), placement); err != nil {
			return err
		}
		movementOut, placementOut = movement, placement
		return nil
	})
	return movementOut, placementOut, err
}

// FenceMovement atomically performs the quiescing barrier: placement write and
// schema fences, movement fence lineage, and state quiescing are durable or none
// are. Fence sequence is monotonically derived from placement evidence to avoid
// a separate mutable sequence table.
func (s *Registry) FenceMovement(ctx context.Context, movementID core.MovementId, expectedMovementVersion int64, writeFenceID, schemaFreezeID core.FenceId) (*core.MovementRecord, *core.PlacementRecord, error) {
	var movementOut *core.MovementRecord
	var placementOut *core.PlacementRecord
	err := s.writeTx(ctx, func(conn *registryConn) error {
		movement, err := loadConnRecord[core.MovementRecord](ctx, conn, "movements", string(movementID))
		if errors.Is(err, pgx.ErrNoRows) {
			return typedNotFound(core.ErrorCodeMovementBlocked, "postgres.registry.fenceMovement", "movement record not found")
		}
		if err != nil {
			return err
		}
		placement, err := loadConnRecord[core.PlacementRecord](ctx, conn, "placements", string(movement.DatabaseId))
		if err != nil {
			return err
		}
		if movement.RecordVersion != expectedMovementVersion {
			return casConflict("postgres.registry.fenceMovement", movement.RecordVersion)
		}
		if movement.State != core.MovementInitiated && movement.State != core.MovementPrefetching && movement.State != core.MovementPlanned {
			return core.NewError(core.ErrorCodeMovementBlocked, "postgres.registry.fenceMovement", "movement state does not admit initial fencing", false)
		}
		if placement.ActiveMovementId == nil || *placement.ActiveMovementId != movement.MovementId || placement.WriteFenceId != nil {
			return core.NewError(core.ErrorCodeMovementBlocked, "postgres.registry.fenceMovement", "placement movement lineage does not admit fencing", false)
		}
		if movement.SchemaFreezeId != nil && *movement.SchemaFreezeId != schemaFreezeID {
			return core.NewError(core.ErrorCodeMovementBlocked, "postgres.registry.fenceMovement", "movement schema freeze lineage does not match write fence request", false)
		}
		if placement.SchemaFreezeId != nil && *placement.SchemaFreezeId != schemaFreezeID {
			return core.NewError(core.ErrorCodeMovementBlocked, "postgres.registry.fenceMovement", "placement schema freeze lineage does not match write fence request", false)
		}
		seq := int64(1)
		if placement.WriteFenceSequence != nil {
			seq = *placement.WriteFenceSequence + 1
		}
		now := nowMS()
		movement.State = core.MovementQuiescing
		movement.WriteFenceId = &writeFenceID
		movement.SchemaFreezeId = &schemaFreezeID
		movement.UpdatedAt = now
		movement.RecordVersion++
		placement.State = core.PlacementQuiesced
		placement.WriteFenceId = &writeFenceID
		placement.WriteFenceSequence = &seq
		placement.SchemaFreezeId = &schemaFreezeID
		placement.UpdatedAt = now
		placement.RecordVersion++
		if err := putConnRecord(ctx, conn, "movements", string(movement.MovementId), movement); err != nil {
			return err
		}
		if err := putConnRecord(ctx, conn, "placements", string(placement.DatabaseId), placement); err != nil {
			return err
		}
		movementOut, placementOut = movement, placement
		return nil
	})
	return movementOut, placementOut, err
}

// TransitionMovement applies one validated forward state transition with CAS and
// optional evidence fields. It deliberately cannot clear fences or commit; those
// have dedicated atomic authority transitions.
func (s *Registry) TransitionMovement(ctx context.Context, movementID core.MovementId, expectedVersion int64, from, to core.MovementState, mutate func(*core.MovementRecord) error) (*core.MovementRecord, error) {
	var result *core.MovementRecord
	err := s.writeTx(ctx, func(conn *registryConn) error {
		movement, err := loadConnRecord[core.MovementRecord](ctx, conn, "movements", string(movementID))
		if errors.Is(err, pgx.ErrNoRows) {
			return typedNotFound(core.ErrorCodeMovementBlocked, "postgres.registry.transitionMovement", "movement record not found")
		}
		if err != nil {
			return err
		}
		if movement.RecordVersion != expectedVersion {
			return casConflict("postgres.registry.transitionMovement", movement.RecordVersion)
		}
		if movement.State != from {
			return core.NewError(core.ErrorCodeMovementBlocked, "postgres.registry.transitionMovement", "movement is not in expected source state", false).WithRecordVersion(movement.RecordVersion)
		}
		copy := *movement
		copy.State = to
		copy.UpdatedAt = nowMS()
		copy.RecordVersion++
		if mutate != nil {
			if err := mutate(&copy); err != nil {
				return err
			}
			copy.State = to
			copy.UpdatedAt = movement.UpdatedAt
			copy.RecordVersion = movement.RecordVersion + 1
		}
		if err := copy.Validate(); err != nil {
			return err
		}
		if err := putConnRecord(ctx, conn, "movements", string(movement.MovementId), &copy); err != nil {
			return err
		}
		result = &copy
		return nil
	})
	return result, err
}

// StartShardBatch atomically attaches one planned batch to every assignment in
// its complete sqlite-query group. This is the redistribution activation
// barrier for shard ownership; assignments never change one shard at a time.
func (s *Registry) StartShardBatch(ctx context.Context, batchID core.BatchId, expectedBatchRecordVersion int64) (*core.ShardMovementBatch, error) {
	var result *core.ShardMovementBatch
	err := s.writeTx(ctx, func(conn *registryConn) error {
		batch, err := loadConnRecord[core.ShardMovementBatch](ctx, conn, "shard_movement_batches", string(batchID))
		if errors.Is(err, pgx.ErrNoRows) {
			return typedNotFound(core.ErrorCodeRegistryConflict, "postgres.registry.startShardBatch", "shard movement batch not found")
		}
		if err != nil {
			return err
		}
		if batch.RecordVersion != expectedBatchRecordVersion {
			return casConflict("postgres.registry.startShardBatch", batch.RecordVersion)
		}
		if batch.State != core.ShardMovementBatchPlanned {
			return core.NewError(core.ErrorCodeMovementBlocked, "postgres.registry.startShardBatch", "batch is not planned", false).WithRecordVersion(batch.RecordVersion)
		}
		namespaceID, assignments, err := loadBatchAssignments(ctx, conn, batch)
		if err != nil {
			return err
		}
		now := nowMS()
		installingBarrier := len(assignments) != 0 && assignments[0].ActiveBatchId == nil
		for _, assignment := range assignments {
			if assignment.OwnerInstanceId != batch.SourceInstanceId || assignment.Generation != batch.AssignmentGeneration {
				return core.NewError(core.ErrorCodeMovementBlocked, "postgres.registry.startShardBatch", "assignment group does not match batch source/generation", false).WithRecordVersion(assignment.RecordVersion)
			}
			if installingBarrier {
				if assignment.ActiveBatchId != nil || assignment.TargetInstanceId != nil || assignment.State != core.ShardAssignmentActive {
					return core.NewError(core.ErrorCodeMovementBlocked, "postgres.registry.startShardBatch", "assignment group is not uniformly available for batch barrier installation", false).WithRecordVersion(assignment.RecordVersion)
				}
				continue
			}
			// Redistribution planning may install the assignment barrier before execution
			// so direct provisioning is race-free even while the batch is still planned.
			// Starting the batch then validates that exact barrier lineage instead of
			// installing a second, potentially different ownership intent.
			if assignment.ActiveBatchId == nil || *assignment.ActiveBatchId != batch.BatchId || assignment.TargetInstanceId == nil || *assignment.TargetInstanceId != batch.TargetInstanceId || assignment.State != core.ShardAssignmentRedistributing {
				return core.NewError(core.ErrorCodeMovementBlocked, "postgres.registry.startShardBatch", "assignment group does not match batch barrier lineage", false).WithRecordVersion(assignment.RecordVersion)
			}
		}
		if installingBarrier {
			for _, assignment := range assignments {
				assignment.State = core.ShardAssignmentRedistributing
				assignment.TargetInstanceId = &batch.TargetInstanceId
				assignment.ActiveBatchId = &batch.BatchId
				assignment.UpdatedAt = now
				assignment.RecordVersion++
				if err := putConnRecord(ctx, conn, "shard_assignments", assignmentKey(namespaceID, uint32(assignment.ShardId)), &assignment); err != nil {
					return err
				}
			}
		}
		batch.State = core.ShardMovementBatchExecuting
		batch.UpdatedAt = now
		batch.RecordVersion++
		if err := putConnRecord(ctx, conn, "shard_movement_batches", string(batch.BatchId), batch); err != nil {
			return err
		}
		result = batch
		return nil
	})
	return result, err
}
