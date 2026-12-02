package controlplane

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/ownership"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
)

// StandaloneConfig wires the `standalone-single-process` deployment profile:
// one process, one storage root, one embedded/static ownership registry, no
// redistribution. InstanceID is stable local control-plane identity, not a raw tenant ID.
type StandaloneConfig struct {
	StorageRoot       string
	InstanceID        core.InstanceId
	NamespaceID       string
	VirtualShardCount uint32
	Manager           sqlite.Config
}

// Standalone composes the Phase 1 embedded control plane and SQLite data plane.
type Standalone struct {
	cfg     StandaloneConfig
	Store   *sqlite.EmbeddedStore
	Manager *sqlite.Manager
}

func OpenStandalone(ctx context.Context, cfg StandaloneConfig) (*Standalone, error) {
	if cfg.InstanceID == "" {
		cfg.InstanceID = "standalone"
	}
	if cfg.NamespaceID == "" {
		cfg.NamespaceID = "standalone"
	}
	if cfg.VirtualShardCount == 0 {
		cfg.VirtualShardCount = core.DefaultVirtualShardCount
	}
	if err := core.ValidateVirtualShardCount(cfg.VirtualShardCount); err != nil {
		return nil, err
	}
	cfg.Manager.StorageRoot = cfg.StorageRoot
	store, err := sqlite.OpenEmbeddedStore(ctx, filepath.Join(cfg.StorageRoot, "controlplane", "registry.db"))
	if err != nil {
		return nil, err
	}
	manager := sqlite.NewManager(cfg.Manager)
	if err := manager.Start(ctx); err != nil {
		_ = store.Close(ctx)
		return nil, err
	}
	return &Standalone{cfg: cfg, Store: store, Manager: manager}, nil
}

func (s *Standalone) Close(ctx context.Context) error {
	return errors.Join(s.Manager.Close(ctx), s.Store.Close(ctx))
}

// ProvisionRequest is the minimum SQLite `DATABASE` provisioning contract.
// DesiredSchemaSQL is optional; reconciliation is driven separately by
// ReconcileTenantSchema so provisioning crash recovery can rerun the same unit.
type ProvisionRequest struct {
	TenantID                core.TenantId
	SchemaUnitID            core.SchemaUnitId
	TargetSchemaVersion     int64
	MinimumToleratedVersion int64
	IdempotencyKey          string
	ActorRef                string
	Reason                  string
}

type ProvisionResult struct {
	Tenant    core.TenantRecord
	Placement core.PlacementRecord
	Path      string
}

func hashTenantID(id core.TenantId) string {
	sum := sha256.Sum256([]byte(id))
	return hex.EncodeToString(sum[:])
}

func (s *Standalone) accessValidator() ownership.StaticAccessValidator {
	return ownership.StaticAccessValidator{Directory: s.Store, Ownership: s.Store, InstanceID: s.cfg.InstanceID}
}

func (s *Standalone) validator(tenantKey core.TenantKey, databaseID core.DatabaseId) sqlite.AccessValidator {
	return sqlite.AccessValidatorFunc(func(ctx context.Context, id core.DatabaseId, generation int64) error {
		if id != databaseID {
			return core.NewError(core.ErrorCodeOwnerMoved, "controlplane.validate", "database identity changed underneath handle", false)
		}
		// Handle generations are not ownership epochs; current-authority epoch
		// validation is performed by the portable ownership validator on every use.
		return s.accessValidator().ValidateDatabaseAccess(ctx, tenantKey, databaseID, 0)
	})
}

func lifecycleError(op string, state core.TenantLifecycleState) error {
	switch state {
	case core.TenantActive:
		return nil
	case core.TenantProvisioning:
		return core.NewError(core.ErrorCodeTenantProvisioning, op, "tenant is provisioning", true)
	case core.TenantSuspended:
		return core.NewError(core.ErrorCodeTenantSuspended, op, "tenant is suspended", false)
	case core.TenantArchiving:
		return core.NewError(core.ErrorCodeTenantStateConflict, op, "tenant is archiving", true)
	case core.TenantArchived:
		return core.NewError(core.ErrorCodeTenantArchived, op, "tenant is archived", false)
	case core.TenantRestoring:
		return core.NewError(core.ErrorCodeTenantRestoring, op, "tenant is restoring", true)
	case core.TenantDeleting:
		return core.NewError(core.ErrorCodeTenantDeleting, op, "tenant is deleting", true)
	case core.TenantDeleted, core.TenantPurging, core.TenantPurged:
		return core.NewError(core.ErrorCodeTenantDeleted, op, "tenant is deleted", false)
	case core.TenantErasing:
		return core.NewError(core.ErrorCodeTenantErasing, op, "tenant is erasing", true)
	case core.TenantErased:
		return core.NewError(core.ErrorCodeTenantErased, op, "tenant is erased", false)
	default:
		return core.NewError(core.ErrorCodeTenantStateConflict, op, "tenant state does not admit access", true)
	}
}

// ProvisionTenant performs Phase 1 sqlite-database provisioning in standalone
// mode: durable lifecycle/ownership rows, staged metadata initialization,
// validation, atomic publication, then activation.
func (s *Standalone) ProvisionTenant(ctx context.Context, req ProvisionRequest) (*ProvisionResult, error) {
	if err := req.TenantID.Validate(); err != nil {
		return nil, err
	}
	databaseIDForUnit, err := core.NewSQLiteDatabaseId()
	if err != nil {
		return nil, err
	}
	if req.SchemaUnitID == "" {
		req.SchemaUnitID = core.SchemaUnitId("sqlite-db/" + string(databaseIDForUnit))
	}
	if req.TargetSchemaVersion < 0 || req.MinimumToleratedVersion < 0 || req.MinimumToleratedVersion > req.TargetSchemaVersion {
		return nil, fmt.Errorf("invalid schema version window")
	}
	if req.IdempotencyKey == "" {
		req.IdempotencyKey = string(req.TenantID)
	}
	if req.ActorRef == "" {
		req.ActorRef = "standalone-control-plane"
	}
	tenantKey, err := core.NewTenantKey()
	if err != nil {
		return nil, err
	}
	databaseID := databaseIDForUnit
	operationID, err := core.NewOperationId()
	if err != nil {
		return nil, err
	}
	shardID, err := core.ComputeVirtualShard(req.TenantID, s.cfg.VirtualShardCount)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	unit := core.SchemaUnitRecord{
		SchemaUnitId: req.SchemaUnitID, Engine: core.EngineSQLite, Scope: core.SchemaUnitScopeSQLiteDatabase,
		DatabaseId: &databaseID, TenantKey: &tenantKey, TargetSchemaVersion: req.TargetSchemaVersion,
		MinimumToleratedSchemaVersion: req.MinimumToleratedVersion, State: core.SchemaUnitPending,
		UpdatedAt: now, RecordVersion: 1,
	}
	if _, err := s.Store.PutSchemaUnit(ctx, unit); err != nil {
		return nil, err
	}
	record := core.TenantRecord{
		TenantId: &req.TenantID, TenantKey: tenantKey, Isolation: core.IsolationSQLiteDatabase,
		State: core.TenantProvisioning, NamespaceId: &s.cfg.NamespaceID, DatabaseId: &databaseID,
		ShardId: &shardID, SchemaUnitId: &req.SchemaUnitID, LifecycleGeneration: 1,
		CreatedAt: now, UpdatedAt: now, RecordVersion: 1,
	}
	tenant, err := s.Store.CreateTenant(ctx, record, req.IdempotencyKey)
	if err != nil {
		return nil, err
	}
	tenantKey = tenant.TenantKey
	if tenant.DatabaseId != nil {
		databaseID = *tenant.DatabaseId
	}
	if tenant.ShardId != nil {
		shardID = *tenant.ShardId
	}
	idemHash := hashTenantID(req.TenantID)
	operation := core.LifecycleOperationRecord{
		OperationId: operationID, IdempotencyKey: req.IdempotencyKey, TenantKey: tenantKey,
		TenantIdHash: &idemHash, Kind: core.LifecycleOperationProvision, State: core.LifecycleOperationRunning,
		TargetTenantState: ptr(core.TenantActive), ActorRef: req.ActorRef, Reason: req.Reason,
		CreatedAt: now, UpdatedAt: now, RecordVersion: 1,
	}
	_, _ = s.Store.CreateLifecycleOperation(ctx, operation, req.IdempotencyKey)
	path, err := sqlite.CanonicalDatabasePath(s.cfg.StorageRoot, shardID, databaseID)
	if err != nil {
		return nil, err
	}
	placement := core.PlacementRecord{
		DatabaseId: databaseID, TenantKey: &tenantKey, ShardId: int(shardID), OwnerInstanceId: s.cfg.InstanceID,
		OwnerEpoch: 1, State: core.PlacementProvisioning, DataReadiness: core.DataReadinessUnknown,
		StorageUri: "file://" + path, RecordVersion: 1, UpdatedAt: now,
	}
	if _, err := s.Store.CreatePlacement(ctx, placement, req.IdempotencyKey); err != nil {
		if _, loadErr := s.Store.GetPlacement(ctx, databaseID); loadErr != nil {
			return nil, err
		}
	}
	identity := sqlite.IdentityMetadata{
		NamespaceID: s.cfg.NamespaceID, ShardID: shardID, DatabaseID: databaseID, TenantKey: &tenantKey,
		Isolation: core.IsolationSQLiteDatabase, LifecycleGeneration: tenant.LifecycleGeneration,
		MetadataVersion: sqlite.TenantDBMetadataVersion, CreatedAtUnixMillis: now.UnixMilli(),
	}
	schemaState := sqlite.SchemaStateMetadata{
		SchemaUnitID: req.SchemaUnitID, TargetSchemaVersion: req.TargetSchemaVersion,
		MinimumToleratedSchemaVersion: req.MinimumToleratedVersion, State: "pending", UpdatedAtUnixMillis: now.UnixMilli(),
	}
	if _, err := s.Store.CompareAndSwapPlacement(ctx, databaseID, 1, core.Transition{TargetState: string(core.PlacementActivating)}); err != nil {
		// Idempotent retries may have already advanced the row; continue only if current evidence matches.
		if _, loadErr := s.Store.GetPlacement(ctx, databaseID); loadErr != nil {
			return nil, err
		}
	}
	publishedPath, err := sqlite.StageInitializePublishDatabase(ctx, s.Manager.Config(), shardID, identity, schemaState)
	if err != nil {
		if _, statErr := sqlite.CanonicalDatabasePath(s.cfg.StorageRoot, shardID, databaseID); statErr == nil {
			if validateErr := sqlite.ValidateDatabaseFile(ctx, publishedPath, s.Manager.Config(), &identity); validateErr == nil {
				// Publish completed before an ambiguous crash/error report.
				goto activate
			}
		}
		return nil, err
	}
activate:
	if current, err := s.Store.ResolvePlacement(ctx, databaseID); err == nil {
		_, _ = s.Store.CompareAndSwapPlacement(ctx, databaseID, current.RecordVersion, core.Transition{
			TargetState: string(core.PlacementActive), Evidence: map[string]any{"dataReadiness": string(core.DataReadinessLocalReady)},
		})
	}
	if current, err := s.Store.GetTenantByKey(ctx, tenantKey); err == nil {
		tenant, err = s.Store.CompareAndSwapTenant(ctx, tenantKey, current.RecordVersion, core.Transition{
			ExpectedState: string(core.TenantProvisioning), TargetState: string(core.TenantActive),
		})
		if err != nil {
			return nil, err
		}
	}
	finalPlacement, err := s.Store.ResolvePlacement(ctx, databaseID)
	if err != nil {
		return nil, err
	}
	return &ProvisionResult{Tenant: *tenant, Placement: *finalPlacement, Path: publishedPath}, nil
}

func ptr[T any](v T) *T { return &v }

// OpenTenantDatabase performs lifecycle, placement/ownership, epoch/fence and
// reactivation validation before acquiring the pinned single-writer handle.
func (s *Standalone) OpenTenantDatabase(ctx context.Context, tenantKey core.TenantKey) (*sqlite.Database, error) {
	op := "controlplane.database.open"
	tenant, err := s.Store.GetTenantByKey(ctx, tenantKey)
	if err != nil {
		return nil, err
	}
	if err := lifecycleError(op, tenant.State); err != nil {
		return nil, err
	}
	if tenant.DatabaseId == nil || tenant.ShardId == nil {
		return nil, core.NewError(core.ErrorCodeTenantStateConflict, op, "sqlite tenant placement identity is incomplete", false)
	}
	placement, err := s.Store.ResolvePlacement(ctx, *tenant.DatabaseId)
	if err != nil {
		return nil, err
	}
	if placement.OwnerInstanceId != s.cfg.InstanceID {
		return nil, core.NewError(core.ErrorCodeOwnerMoved, op, "sqlite database is owned by another instance", false).
			WithOwnerEpoch(placement.OwnerEpoch)
	}
	if placement.State != core.PlacementActive || placement.TargetInstanceId != nil {
		return nil, core.NewError(core.ErrorCodeOwnerFenced, op, "sqlite database placement is not active", false)
	}
	identity := sqlite.IdentityMetadata{
		NamespaceID: s.cfg.NamespaceID, ShardID: *tenant.ShardId, DatabaseID: *tenant.DatabaseId,
		TenantKey: &tenantKey, Isolation: core.IsolationSQLiteDatabase,
		LifecycleGeneration: tenant.LifecycleGeneration, MetadataVersion: sqlite.TenantDBMetadataVersion,
	}
	if err := sqlite.ValidateReactivation(identity, tenant, placement); err != nil {
		return nil, err
	}
	return sqlite.OpenDatabase(ctx, s.Manager, sqlite.AcquireRequest{
		DatabaseID: *tenant.DatabaseId, ShardID: *tenant.ShardId, Type: sqlite.LeaseOperation,
		Validator: s.validator(tenantKey, *tenant.DatabaseId),
	})
}

// DeleteTenant implements crash-recoverable operational deletion fencing for
// Phase 1 standalone mode: tombstone first, local handle fence/verified close,
// then one-file-set quarantine and final tombstone.
func (s *Standalone) DeleteTenant(ctx context.Context, tenantKey core.TenantKey, reason string) (*core.TenantRecord, error) {
	op := "controlplane.tenant.delete"
	tenant, err := s.Store.GetTenantByKey(ctx, tenantKey)
	if err != nil {
		return nil, err
	}
	if tenant.DatabaseId == nil || tenant.ShardId == nil {
		return nil, core.NewError(core.ErrorCodeTenantStateConflict, op, "sqlite tenant placement identity is incomplete", false)
	}
	if tenant.State != core.TenantDeleting && tenant.State != core.TenantDeleted {
		updated, err := s.Store.CompareAndSwapTenant(ctx, tenantKey, tenant.RecordVersion, core.Transition{
			TargetState: string(core.TenantDeleting), Evidence: map[string]any{"reason": reason},
		})
		if err != nil {
			return nil, err
		}
		tenant = updated
	}
	s.Manager.MarkDeleting(*tenant.DatabaseId)
	if placement, err := s.Store.ResolvePlacement(ctx, *tenant.DatabaseId); err == nil {
		_, _ = s.Store.CompareAndSwapPlacement(ctx, *tenant.DatabaseId, placement.RecordVersion, core.Transition{TargetState: string(core.PlacementDeleting)})
	}
	_, closeReport, err := s.Manager.Evict(ctx, *tenant.DatabaseId, "tenant-deletion", time.Now().Add(30*time.Second))
	if err != nil && !core.IsCode(err, core.ErrorCodeOwnerNotFound) && !core.IsCode(err, core.ErrorCodeDatabaseClosed) {
		return nil, err
	}
	if closeReport.DatabaseID != "" && !closeReport.CloseVerified {
		return nil, core.NewError(core.ErrorCodeDatabaseClosed, op, "tenant sqlite close was not verified", false)
	}
	if tenant.State != core.TenantDeleted {
		if _, err := sqlite.DeletePublishedFileSet(s.cfg.StorageRoot, *tenant.ShardId, *tenant.DatabaseId, nil); err != nil {
			return nil, err
		}
		if placement, err := s.Store.ResolvePlacement(ctx, *tenant.DatabaseId); err == nil {
			_, _ = s.Store.CompareAndSwapPlacement(ctx, *tenant.DatabaseId, placement.RecordVersion, core.Transition{TargetState: string(core.PlacementQuarantined)})
		}
		current, err := s.Store.GetTenantByKey(ctx, tenantKey)
		if err != nil {
			return nil, err
		}
		tenant, err = s.Store.CompareAndSwapTenant(ctx, tenantKey, current.RecordVersion, core.Transition{
			ExpectedState: string(core.TenantDeleting), TargetState: string(core.TenantDeleted),
		})
		if err != nil {
			return nil, err
		}
	}
	return tenant, nil
}

// ReconcileTenantSchema serializes one schema-reconciler run for one SQLite
// tenant database. Durable schema freezes are validated before the attempt and
// SchemaUnitRecord evidence is advanced only through the portable registry.
func (s *Standalone) ReconcileTenantSchema(ctx context.Context, tenantKey core.TenantKey, desiredSQL string) (*sqlite.SchemaReconcileResult, error) {
	op := "controlplane.schema.reconcile"
	tenant, err := s.Store.GetTenantByKey(ctx, tenantKey)
	if err != nil {
		return nil, err
	}
	if err := lifecycleError(op, tenant.State); err != nil {
		return nil, err
	}
	if tenant.DatabaseId == nil || tenant.SchemaUnitId == nil {
		return nil, core.NewError(core.ErrorCodeMigrationFailed, op, "tenant schema identity is incomplete", false)
	}
	if err := s.accessValidator().ValidateSchemaMutation(ctx, *tenant.DatabaseId); err != nil {
		return nil, err
	}
	unit, err := s.Store.GetSchemaUnit(ctx, *tenant.SchemaUnitId)
	if err != nil {
		return nil, err
	}
	db, err := s.OpenTenantDatabase(ctx, tenantKey)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	result, runErr := db.ReconcileSchema(ctx, sqlite.SchemaReconcileRequest{
		SchemaUnitID: *tenant.SchemaUnitId, DesiredSQL: desiredSQL,
		TargetSchemaVersion: unit.TargetSchemaVersion, MinimumToleratedSchemaVersion: unit.MinimumToleratedSchemaVersion,
	})
	current, loadErr := s.Store.GetSchemaUnit(ctx, *tenant.SchemaUnitId)
	if loadErr == nil {
		transition := core.Transition{Evidence: map[string]any{}}
		if runErr == nil {
			transition.TargetState = string(core.SchemaUnitCurrent)
			transition.Evidence["appliedSchemaVersion"] = unit.TargetSchemaVersion
			if result != nil && result.SchemaFingerprint != "" {
				transition.Evidence["schemaFingerprint"] = string(result.SchemaFingerprint)
			}
		} else {
			transition.TargetState = string(core.SchemaUnitFailedRetryable)
			message := runErr.Error()
			transition.Evidence["lastError"] = message
		}
		_, _ = s.Store.CompareAndSwapSchemaUnit(ctx, *tenant.SchemaUnitId, current.RecordVersion, transition)
	}
	if runErr != nil {
		return nil, runErr
	}
	return result, nil
}
