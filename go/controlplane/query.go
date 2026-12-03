package controlplane

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
)

// QueryProvisionRequest provisions a tenant row-set identity in a shared
// sqlite-query physical shard. G is the power-of-two physical shard group size.
type QueryProvisionRequest struct {
	TenantID                core.TenantId
	SchemaUnitID            core.SchemaUnitId
	DesiredSchemaSQL        string
	TargetSchemaVersion     int64
	MinimumToleratedVersion int64
	GroupSize               uint32
	IdempotencyKey          string
	ActorRef                string
}

type QueryProvisionResult struct {
	Tenant         core.TenantRecord
	PhysicalShard  core.PhysicalShardRecord
	Placement      core.PlacementRecord
	SharedDatabase core.DatabaseId
}

func queryPhysicalMapping(shardID, groupSize uint32) (index uint32, firstShard uint32, databaseID core.DatabaseId, err error) {
	if groupSize == 0 {
		groupSize = core.DefaultQueryPhysicalShardGroupSize
	}
	if groupSize < core.MinQueryPhysicalShardGroupSize || groupSize > core.MaxQueryPhysicalShardGroupSize || (groupSize&(groupSize-1)) != 0 {
		return 0, 0, "", fmt.Errorf("sqlite-query physical shard group size must be a power of two in [1,64]")
	}
	index = shardID / groupSize
	firstShard = index * groupSize
	databaseID = core.DatabaseId(fmt.Sprintf("sq-%d", index))
	if err = databaseID.Validate(); err != nil {
		return 0, 0, "", err
	}
	return index, firstShard, databaseID, nil
}

func mustPathForValidation(storageRoot string, shardID uint32, databaseID core.DatabaseId) string {
	path, _ := sqlite.CanonicalDatabasePath(storageRoot, shardID, databaseID)
	return path
}

// ProvisionQueryTenant creates a stable logical tenant in a shared physical
// shard. TenantID never appears in paths/object keys; the physical shard file
// is keyed only by sq-{decimal physical index}.
func (s *Standalone) ProvisionQueryTenant(ctx context.Context, req QueryProvisionRequest) (*QueryProvisionResult, error) {
	op := "controlplane.query.provision"
	if err := req.TenantID.Validate(); err != nil {
		return nil, err
	}
	if req.IdempotencyKey == "" {
		req.IdempotencyKey = "query-provision:" + string(req.TenantID)
	}
	s.provisionMu.Lock()
	defer s.provisionMu.Unlock()
	shardID, err := core.ComputeVirtualShard(req.TenantID, s.cfg.VirtualShardCount)
	if err != nil {
		return nil, err
	}
	namespace, err := s.Store.GetPlacementNamespace(ctx, s.cfg.NamespaceID)
	if err != nil {
		return nil, err
	}
	groupSize := uint32(namespace.QueryPhysicalShardGroupSize)
	physicalIndex, firstShard, sharedDatabaseID, err := queryPhysicalMapping(shardID, groupSize)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	physical, err := s.Store.GetPhysicalShard(ctx, s.cfg.NamespaceID, physicalIndex)
	if err != nil {
		if !core.IsCode(err, core.ErrorCodeOwnerNotFound) {
			return nil, err
		}
		sharedSchemaUnit := core.SchemaUnitId("sqlite-shard/" + string(sharedDatabaseID))
		identity := sqlite.IdentityMetadata{
			NamespaceID: s.cfg.NamespaceID, ShardID: firstShard, DatabaseID: sharedDatabaseID, Isolation: core.IsolationSQLiteQuery,
			PhysicalShardIndex: ptr(physicalIndex), LifecycleGeneration: 1, MetadataVersion: sqlite.TenantDBMetadataVersion, CreatedAtUnixMillis: now.UnixMilli(),
		}
		targetVersion := req.TargetSchemaVersion
		if targetVersion == 0 && req.DesiredSchemaSQL != "" {
			targetVersion = 1
		}
		schemaState := sqlite.SchemaStateMetadata{SchemaUnitID: sharedSchemaUnit, TargetSchemaVersion: targetVersion, MinimumToleratedSchemaVersion: req.MinimumToleratedVersion, State: "pending", UpdatedAtUnixMillis: now.UnixMilli()}
		if _, err := sqlite.StageInitializePublishDatabase(ctx, s.Manager.Config(), firstShard, identity, schemaState, sqlite.StagingPurposeProvision, core.OperationId(core.MustNewUUIDv7())); err != nil {
			// Another crash/interrupted attempt may have completed publication. The
			// registry transaction below is the authoritative deduplication point.
			if validateErr := sqlite.ValidateDatabaseFile(ctx, mustPathForValidation(s.cfg.StorageRoot, firstShard, sharedDatabaseID), s.Manager.Config(), &identity); validateErr != nil {
				return nil, errors.Join(err, validateErr)
			}
		}
		unit := core.SchemaUnitRecord{SchemaUnitId: sharedSchemaUnit, Engine: core.EngineSQLite, Scope: core.SchemaUnitScopeSQLitePhysicalShard, DatabaseId: &sharedDatabaseID, State: core.SchemaUnitCurrent, UpdatedAt: now, RecordVersion: 1}
		_, _ = s.Store.PutSchemaUnit(ctx, unit)
		physicalRecord := core.PhysicalShardRecord{
			NamespaceId: s.cfg.NamespaceID, PhysicalShardIndex: int(physicalIndex), DatabaseId: sharedDatabaseID,
			FirstShardId: int(firstShard), ShardCount: int(groupSize), State: core.PhysicalShardActive,
			SchemaUnitId: sharedSchemaUnit, CreatedAt: now, UpdatedAt: now, RecordVersion: 1,
		}
		if physicalRecord.ShardCount == 0 {
			physicalRecord.ShardCount = int(groupSize)
		}
		physical, err = s.Store.CreatePhysicalShard(ctx, physicalRecord, "physical-shard:"+string(sharedDatabaseID))
		if err != nil {
			return nil, err
		}
		finalPath, err := sqlite.CanonicalDatabasePath(s.cfg.StorageRoot, firstShard, sharedDatabaseID)
		if err != nil {
			return nil, err
		}
		placementRecord := core.PlacementRecord{
			DatabaseId: sharedDatabaseID, ShardId: int(firstShard), OwnerInstanceId: s.cfg.InstanceID, OwnerEpoch: 1,
			State: core.PlacementActive, DataReadiness: core.DataReadinessLocalReady, StorageUri: "file://" + finalPath,
			UpdatedAt: now, RecordVersion: 1,
		}
		_, err = s.Store.CreatePlacement(ctx, placementRecord, "placement:"+string(sharedDatabaseID))
		if err != nil {
			return nil, err
		}
		if req.DesiredSchemaSQL != "" {
			db, openErr := sqlite.OpenDatabase(ctx, s.Manager, sqlite.AcquireRequest{
				DatabaseID: sharedDatabaseID, ShardID: firstShard, Type: sqlite.LeaseProvisioning,
				ExpectedIdentity: &identity, OwnerEpoch: 1,
			})
			if openErr != nil {
				return nil, openErr
			}
			_, reconcileErr := db.ReconcileSchema(ctx, sqlite.SchemaReconcileRequest{
				SchemaUnitID: sharedSchemaUnit, DesiredSQL: req.DesiredSchemaSQL, TargetSchemaVersion: targetVersion,
				MinimumToleratedSchemaVersion: req.MinimumToleratedVersion,
			})
			closeErr := db.Close()
			if reconcileErr != nil {
				return nil, errors.Join(reconcileErr, closeErr)
			}
			if closeErr != nil {
				return nil, closeErr
			}
		}
	}
	if physical.DatabaseId != sharedDatabaseID || physical.FirstShardId != int(firstShard) {
		return nil, core.NewError(core.ErrorCodeLifecycleOperationConflict, op, "sqlite-query physical shard mapping conflicts with durable evidence", false)
	}
	tenantKey, err := core.NewTenantKey()
	if err != nil {
		return nil, err
	}
	tenantSchemaUnit := req.SchemaUnitID
	if tenantSchemaUnit == "" {
		tenantSchemaUnit = physical.SchemaUnitId
	}
	record := core.TenantRecord{
		TenantId: &req.TenantID, TenantKey: tenantKey, Isolation: core.IsolationSQLiteQuery, State: core.TenantActive,
		NamespaceId: &s.cfg.NamespaceID, ShardId: &shardID, PhysicalShardIndex: ptr(physicalIndex), SchemaUnitId: &tenantSchemaUnit,
		LifecycleGeneration: 1, CreatedAt: now, UpdatedAt: now, RecordVersion: 1,
	}
	tenant, err := s.Store.CreateTenant(ctx, record, req.IdempotencyKey)
	if err != nil {
		return nil, err
	}
	placement, err := s.Store.ResolvePlacement(ctx, sharedDatabaseID)
	if err != nil {
		return nil, err
	}
	return &QueryProvisionResult{Tenant: *tenant, PhysicalShard: *physical, Placement: *placement, SharedDatabase: sharedDatabaseID}, nil
}

func (s *Standalone) openQueryTenantDatabase(ctx context.Context, tenant *core.TenantRecord, lease sqlite.LeaseType) (*sqlite.Database, error) {
	op := "controlplane.query.open"
	if tenant.PhysicalShardIndex == nil || tenant.ShardId == nil {
		return nil, core.NewError(core.ErrorCodeTenantStateConflict, op, "sqlite-query tenant physical placement is incomplete", false)
	}
	physical, err := s.Store.GetPhysicalShard(ctx, s.cfg.NamespaceID, uint32(*tenant.PhysicalShardIndex))
	if err != nil {
		return nil, err
	}
	placement, err := s.Store.ResolvePlacement(ctx, physical.DatabaseId)
	if err != nil {
		return nil, err
	}
	identity := sqlite.IdentityMetadata{
		NamespaceID: s.cfg.NamespaceID, ShardID: uint32(physical.FirstShardId), DatabaseID: physical.DatabaseId, Isolation: core.IsolationSQLiteQuery,
		PhysicalShardIndex: ptr(uint32(*tenant.PhysicalShardIndex)), LifecycleGeneration: tenant.LifecycleGeneration, MetadataVersion: sqlite.TenantDBMetadataVersion,
	}
	validator := sqlite.AccessValidatorFunc(func(ctx context.Context, id core.DatabaseId, epoch int64) error {
		current, err := s.Store.GetTenantByKey(ctx, tenant.TenantKey)
		if err != nil {
			return err
		}
		if current.State != core.TenantActive && current.State != core.TenantSuspended && current.State != core.TenantDeleting && current.State != core.TenantErasing {
			return lifecycleError(op, current.State)
		}
		resolved, err := s.Store.ResolvePlacement(ctx, id)
		if err != nil {
			return err
		}
		if resolved.OwnerInstanceId != s.cfg.InstanceID || resolved.OwnerEpoch != epoch || resolved.State != core.PlacementActive {
			return core.NewError(core.ErrorCodeStaleEpoch, op, "sqlite-query shared shard ownership is stale", false)
		}
		return nil
	})
	return sqlite.OpenDatabase(ctx, s.Manager, sqlite.AcquireRequest{
		DatabaseID: physical.DatabaseId, ShardID: uint32(physical.FirstShardId), Type: lease, ExpectedIdentity: &identity,
		OwnerEpoch: placement.OwnerEpoch, Validator: validator,
	})
}

func exportQueryTenantImage(ctx context.Context, s *Standalone, tenant *core.TenantRecord, operation *core.LifecycleOperationRecord, inventory core.TenantDataInventory, dataSubjectRef string, subjectColumns map[string]string) (string, sqlite.SchemaStateMetadata, error) {
	db, err := s.openQueryTenantDatabase(ctx, tenant, sqlite.LeaseMaintenance)
	if err != nil {
		return "", sqlite.SchemaStateMetadata{}, err
	}
	targetDatabaseID, err := core.NewSQLiteDatabaseId()
	if err != nil {
		_ = db.Close()
		return "", sqlite.SchemaStateMetadata{}, err
	}
	targetPath, err := sqlite.CanonicalStagingDatabasePath(s.cfg.StorageRoot, "export", operation.OperationId, targetDatabaseID)
	if err != nil {
		_ = db.Close()
		return "", sqlite.SchemaStateMetadata{}, err
	}
	schemaUnitID := core.SchemaUnitId("sqlite-db/" + string(targetDatabaseID))
	if tenant.SchemaUnitId != nil {
		schemaUnitID = *tenant.SchemaUnitId
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	schemaState := sqlite.SchemaStateMetadata{SchemaUnitID: schemaUnitID, State: "current", UpdatedAtUnixMillis: now.UnixMilli()}
	report, err := db.ExportTenantLogicalBundle(ctx, targetPath, tenant.TenantKey, inventory, dataSubjectRef, subjectColumns)
	closeErr := db.Close()
	if err != nil {
		return "", sqlite.SchemaStateMetadata{}, err
	}
	if closeErr != nil {
		return "", sqlite.SchemaStateMetadata{}, closeErr
	}
	if report == nil {
		return "", sqlite.SchemaStateMetadata{}, fmt.Errorf("logical export returned no report")
	}
	return targetPath, schemaState, nil
}

// DeleteQueryTenantRows performs inventory-driven row deletion in a shared
// sqlite-query shard. It is intentionally separate from file-set deletion.
func (s *Standalone) DeleteQueryTenantRows(ctx context.Context, tenantKey core.TenantKey, inventory core.TenantDataInventory) (int64, error) {
	tenant, err := s.Store.GetTenantByKey(ctx, tenantKey)
	if err != nil {
		return 0, err
	}
	if tenant.Isolation != core.IsolationSQLiteQuery {
		return 0, core.NewError(core.ErrorCodeTenantStateConflict, "controlplane.query.delete", "tenant is not sqlite-query", false)
	}
	db, err := s.openQueryTenantDatabase(ctx, tenant, sqlite.LeaseMaintenance)
	if err != nil {
		return 0, err
	}
	deleted, deleteErr := db.DeleteInventoryTenantRows(ctx, tenantKey, inventory)
	closeErr := db.Close()
	return deleted, errors.Join(deleteErr, closeErr)
}
