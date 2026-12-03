package controlplane

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/ownership"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
	"github.com/EpicQuest-Studios/tenant-db/go/transfer"
)

// StandaloneConfig wires the `standalone-single-process` deployment profile:
// one process, one storage root, one embedded/static ownership registry, no
// redistribution. InstanceID is stable local control-plane identity, not a raw tenant ID.
type StandaloneConfig struct {
	StorageRoot              string
	InstanceID               core.InstanceId
	NamespaceID              string
	VirtualShardCount        uint32
	Manager                  sqlite.Config
	ReplicationAdapter       core.ReplicationAdapter
	ReplicaTechnologyVersion string
	ArtifactTransport        core.TransferTransport
	KeyProvider              core.KeyProvider
	AuditSink                core.AuditSink
}

// Standalone composes the Phase 1 embedded control plane and SQLite data plane.
type Standalone struct {
	cfg                     StandaloneConfig
	Store                   *sqlite.EmbeddedStore
	Manager                 *sqlite.Manager
	Artifacts               core.TransferTransport
	Keys                    core.KeyProvider
	Audit                   core.AuditSink
	provisionMu             sync.Mutex
	lifecycleMu             sync.Mutex
	lifecycleExecutionMu    sync.Mutex
	cancels                 map[core.OperationId]context.CancelFunc
	restorePlacementCASHook func(context.Context, core.DatabaseId) error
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
	now := time.Now().UTC().Truncate(time.Millisecond)
	namespace, nsErr := store.GetPlacementNamespace(ctx, cfg.NamespaceID)
	if nsErr != nil {
		if !core.IsCode(nsErr, core.ErrorCodeOwnerNotFound) {
			_ = store.Close(ctx)
			return nil, nsErr
		}
		namespace, err = store.CreatePlacementNamespace(ctx, core.PlacementNamespace{
			NamespaceId: cfg.NamespaceID, VirtualShardCount: int(cfg.VirtualShardCount),
			QueryPhysicalShardGroupSize: core.DefaultQueryPhysicalShardGroupSize,
			HashAlgorithm:               core.PlacementHashSHA256First8BEModV, HashVersion: 1,
			State: core.PlacementNamespaceActive, CreatedAt: now, RecordVersion: 1,
		}, "placement-namespace:"+cfg.NamespaceID)
		if err != nil {
			_ = store.Close(ctx)
			return nil, err
		}
	}
	if namespace.VirtualShardCount != int(cfg.VirtualShardCount) || namespace.HashAlgorithm != core.PlacementHashSHA256First8BEModV || namespace.HashVersion != 1 {
		_ = store.Close(ctx)
		return nil, core.NewError(core.ErrorCodeLifecycleOperationConflict, "controlplane.open", "placement namespace hashing policy conflicts with standalone configuration", false)
	}
	manager := sqlite.NewManager(cfg.Manager)
	if err := manager.Start(ctx); err != nil {
		_ = store.Close(ctx)
		return nil, err
	}
	artifactTransport := cfg.ArtifactTransport
	if artifactTransport == nil {
		artifactTransport, err = transfer.NewLocalFSTransferTransport(ctx, transfer.LocalFSConfig{Root: filepath.Join(cfg.StorageRoot, "artifact-transport")})
		if err != nil {
			_ = manager.Close(ctx)
			_ = store.Close(ctx)
			return nil, err
		}
	}
	return &Standalone{cfg: cfg, Store: store, Manager: manager, Artifacts: artifactTransport, Keys: cfg.KeyProvider, Audit: cfg.AuditSink, cancels: make(map[core.OperationId]context.CancelFunc)}, nil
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
	DesiredSchemaSQL        string
	IdempotencyKey          string
	ActorRef                string
	Reason                  string
}

type ProvisionResult struct {
	Tenant    core.TenantRecord
	Placement core.PlacementRecord
	Path      string
	Operation core.LifecycleOperationRecord
}

func hashTenantID(id core.TenantId) string {
	sum := sha256.Sum256([]byte(id))
	return hex.EncodeToString(sum[:])
}

func (s *Standalone) accessValidator() ownership.StaticAccessValidator {
	return ownership.StaticAccessValidator{Directory: s.Store, Ownership: s.Store, InstanceID: s.cfg.InstanceID}
}

func (s *Standalone) validator(tenantKey core.TenantKey, databaseID core.DatabaseId) sqlite.AccessValidator {
	return sqlite.AccessValidatorFunc(func(ctx context.Context, id core.DatabaseId, ownerEpoch int64) error {
		if id != databaseID {
			return core.NewError(core.ErrorCodeOwnerMoved, "controlplane.validate", "database identity changed underneath handle", false)
		}
		return s.accessValidator().ValidateDatabaseAccess(ctx, tenantKey, databaseID, ownerEpoch)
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
// mode as a durable, idempotent stage/validate/publish/activate operation.
func (s *Standalone) ProvisionTenant(ctx context.Context, req ProvisionRequest) (*ProvisionResult, error) {
	if err := req.TenantID.Validate(); err != nil {
		return nil, err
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
	s.provisionMu.Lock()
	defer s.provisionMu.Unlock()

	newDatabaseID, err := core.NewSQLiteDatabaseId()
	if err != nil {
		return nil, err
	}
	callerSuppliedSchemaUnit := req.SchemaUnitID != ""
	if req.SchemaUnitID == "" {
		req.SchemaUnitID = core.SchemaUnitId("sqlite-db/" + string(newDatabaseID))
	}
	tenantKey, err := core.NewTenantKey()
	if err != nil {
		return nil, err
	}
	shardID, err := core.ComputeVirtualShard(req.TenantID, s.cfg.VirtualShardCount)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	record := core.TenantRecord{
		TenantId: &req.TenantID, TenantKey: tenantKey, Isolation: core.IsolationSQLiteDatabase,
		State: core.TenantProvisioning, NamespaceId: &s.cfg.NamespaceID, DatabaseId: &newDatabaseID,
		ShardId: &shardID, SchemaUnitId: &req.SchemaUnitID, LifecycleGeneration: 1,
		CreatedAt: now, UpdatedAt: now, RecordVersion: 1,
	}
	tenant, err := s.Store.CreateTenant(ctx, record, req.IdempotencyKey)
	if err != nil {
		return nil, err
	}
	tenantKey = tenant.TenantKey
	databaseID := newDatabaseID
	if tenant.DatabaseId != nil {
		databaseID = *tenant.DatabaseId
	}
	if tenant.ShardId != nil {
		shardID = *tenant.ShardId
	}
	if tenant.SchemaUnitId != nil {
		if callerSuppliedSchemaUnit && req.SchemaUnitID != *tenant.SchemaUnitId {
			return nil, core.NewError(core.ErrorCodeLifecycleOperationConflict, "controlplane.provision", "idempotent provision request uses a different schema unit", false)
		}
		req.SchemaUnitID = *tenant.SchemaUnitId
	}
	finalPath, err := sqlite.CanonicalDatabasePath(s.cfg.StorageRoot, shardID, databaseID)
	if err != nil {
		return nil, err
	}
	if err := s.ensureProvisionSchemaUnit(ctx, req, tenant, databaseID, now); err != nil {
		return nil, err
	}

	operationID, err := core.NewOperationId()
	if err != nil {
		return nil, err
	}
	idemHash := hashTenantID(req.TenantID)
	operationSeed := core.LifecycleOperationRecord{
		OperationId: operationID, IdempotencyKey: req.IdempotencyKey, TenantKey: tenantKey,
		TenantIdHash: &idemHash, Kind: core.LifecycleOperationProvision, State: core.LifecycleOperationRunning,
		TargetTenantState: ptr(core.TenantActive), ActorRef: req.ActorRef, Reason: req.Reason,
		CreatedAt: now, UpdatedAt: now, RecordVersion: 1,
	}
	operation, err := s.Store.CreateLifecycleOperation(ctx, operationSeed, req.IdempotencyKey)
	if err != nil {
		return nil, err
	}
	if operation.Kind != core.LifecycleOperationProvision || operation.TenantKey != tenantKey || operation.IdempotencyKey != req.IdempotencyKey {
		return nil, core.NewError(core.ErrorCodeLifecycleOperationConflict, "controlplane.provision", "idempotency key resolved to a different provision operation", false)
	}

	identity := sqlite.IdentityMetadata{
		NamespaceID: s.cfg.NamespaceID, ShardID: shardID, DatabaseID: databaseID, TenantKey: &tenantKey,
		Isolation: core.IsolationSQLiteDatabase, LifecycleGeneration: tenant.LifecycleGeneration,
		MetadataVersion: sqlite.TenantDBMetadataVersion, CreatedAtUnixMillis: tenant.CreatedAt.UnixMilli(),
	}
	schemaState := sqlite.SchemaStateMetadata{
		SchemaUnitID: req.SchemaUnitID, TargetSchemaVersion: req.TargetSchemaVersion,
		MinimumToleratedSchemaVersion: req.MinimumToleratedVersion, State: "pending", UpdatedAtUnixMillis: tenant.CreatedAt.UnixMilli(),
	}
	validatePlacement := func(p *core.PlacementRecord) error {
		return validateProvisionPlacement(p, identity, finalPath, s.cfg.InstanceID)
	}
	placement, err := s.ensureProvisionPlacement(ctx, databaseID, tenantKey, shardID, finalPath, req.IdempotencyKey, now, validatePlacement)
	if err != nil {
		return nil, err
	}
	if operation.State == core.LifecycleOperationCompleted {
		return s.validatedProvisionResult(ctx, tenant.TenantKey, operation.OperationId, finalPath, identity, validatePlacement)
	}
	if operation.State == core.LifecycleOperationFailed {
		operation, err = s.casOperationState(ctx, operation.OperationId, core.LifecycleOperationRunning, core.LifecycleOperationFailed, map[string]any{"errorCode": nil})
		if err != nil {
			return nil, err
		}
	}
	if operation.State != core.LifecycleOperationRunning {
		return nil, core.NewError(core.ErrorCodeLifecycleOperationConflict, "controlplane.provision", "provision operation is not running or recoverable", false)
	}

	fail := func(cause error) error {
		if core.IsCrashFault(cause) {
			return cause
		}
		var out error = cause
		if placement != nil {
			if _, err := s.casPlacementState(ctx, databaseID, core.PlacementFailed, "", nil, validatePlacement); err != nil && !core.IsCode(err, core.ErrorCodeOwnerNotFound) {
				out = errors.Join(out, err)
			}
		}
		if err := s.failProvisionOperation(ctx, operation.OperationId, cause); err != nil {
			out = errors.Join(out, err)
		}
		return out
	}

	publishedPath := finalPath
	_, publishErr := sqlite.StageInitializePublishDatabase(ctx, s.Manager.Config(), shardID, identity, schemaState, sqlite.StagingPurposeProvision, operation.OperationId)
	if publishErr != nil {
		if core.IsCrashFault(publishErr) {
			return nil, publishErr
		}
		// Publication/fsync can be ambiguous. Validate the independently computed
		// canonical path rather than trusting a zero result from the staging call.
		if validateErr := sqlite.ValidateDatabaseFile(ctx, finalPath, s.Manager.Config(), &identity); validateErr != nil {
			return nil, fail(publishErr)
		}
	}
	if err := sqlite.ValidateDatabaseFile(ctx, publishedPath, s.Manager.Config(), &identity); err != nil {
		return nil, fail(err)
	}
	if req.DesiredSchemaSQL != "" {
		if err := s.reconcileProvisionedSchema(ctx, shardID, placement.OwnerEpoch, identity, req); err != nil {
			return nil, fail(err)
		}
	}

	if placement.State == core.PlacementFailed {
		placement, err = s.casPlacementState(ctx, databaseID, core.PlacementProvisioning, core.PlacementFailed, nil, validatePlacement)
		if err != nil {
			return nil, fail(err)
		}
	}
	if placement.State == core.PlacementProvisioning {
		placement, err = s.casPlacementState(ctx, databaseID, core.PlacementActivating, core.PlacementProvisioning, nil, validatePlacement)
		if err != nil {
			return nil, fail(err)
		}
	}
	if placement.State != core.PlacementActivating && placement.State != core.PlacementActive {
		return nil, fail(core.NewError(core.ErrorCodeLifecycleOperationConflict, "controlplane.provision", "placement state is not recoverable for provisioning", false))
	}
	if err := sqlite.ValidateDatabaseFile(ctx, publishedPath, s.Manager.Config(), &identity); err != nil {
		return nil, fail(err)
	}
	if placement.State == core.PlacementActivating {
		placement, err = s.casPlacementState(ctx, databaseID, core.PlacementActive, core.PlacementActivating, map[string]any{"dataReadiness": string(core.DataReadinessLocalReady)}, validatePlacement)
		if err != nil {
			return nil, fail(err)
		}
	}
	currentTenant, err := s.Store.GetTenantByKey(ctx, tenantKey)
	if err != nil {
		return nil, fail(err)
	}
	if currentTenant.State == core.TenantProvisioning {
		tenant, err = s.casTenantActive(ctx, tenantKey, currentTenant)
		if err != nil {
			return nil, fail(err)
		}
	} else if currentTenant.State == core.TenantActive {
		tenant = currentTenant
	} else {
		return nil, fail(core.NewError(core.ErrorCodeTenantStateConflict, "controlplane.provision", "tenant state is not recoverable for activation", false))
	}
	operation, err = s.casOperationState(ctx, operation.OperationId, core.LifecycleOperationCompleted, core.LifecycleOperationRunning, nil)
	if err != nil {
		return nil, err
	}
	finalPlacement, err := s.Store.ResolvePlacement(ctx, databaseID)
	if err != nil {
		return nil, err
	}
	if err := validatePlacement(finalPlacement); err != nil {
		return nil, err
	}
	return &ProvisionResult{Tenant: *tenant, Placement: *finalPlacement, Path: publishedPath, Operation: *operation}, nil
}

func validateProvisionPlacement(p *core.PlacementRecord, identity sqlite.IdentityMetadata, finalPath string, instanceID core.InstanceId) error {
	if p == nil || p.DatabaseId != identity.DatabaseID || p.TenantKey == nil || identity.TenantKey == nil || *p.TenantKey != *identity.TenantKey ||
		p.ShardId != int(identity.ShardID) || p.OwnerInstanceId != instanceID || p.OwnerEpoch < 1 || p.StorageUri != "file://"+finalPath {
		return core.NewError(core.ErrorCodeLifecycleOperationConflict, "controlplane.provision.placement", "placement evidence does not match the expected tenant database incarnation", false)
	}
	return nil
}

// reconcileProvisionedSchema converges optional application schema before
// activation. The placement is still non-active, so this intentionally uses the
// provisioning lease lane rather than the serving admission path. Retrying the
// same provisioning operation reruns the idempotent reconciler until both the
// database metadata row and durable schema-unit evidence reach the target.
func (s *Standalone) reconcileProvisionedSchema(ctx context.Context, shardID uint32, ownerEpoch int64, identity sqlite.IdentityMetadata, req ProvisionRequest) error {
	db, err := sqlite.OpenDatabase(ctx, s.Manager, sqlite.AcquireRequest{
		DatabaseID: identity.DatabaseID, ShardID: shardID, Type: sqlite.LeaseProvisioning,
		ExpectedIdentity: &identity, OwnerEpoch: ownerEpoch,
	})
	if err != nil {
		return err
	}
	result, reconcileErr := db.ReconcileSchema(ctx, sqlite.SchemaReconcileRequest{
		SchemaUnitID: req.SchemaUnitID, DesiredSQL: req.DesiredSchemaSQL,
		TargetSchemaVersion: req.TargetSchemaVersion, MinimumToleratedSchemaVersion: req.MinimumToleratedVersion,
		ReplicationAdapter: s.cfg.ReplicationAdapter, ReplicaTechnologyVersion: s.cfg.ReplicaTechnologyVersion,
	})
	closeErr := db.Close()
	if reconcileErr != nil {
		return errors.Join(reconcileErr, closeErr)
	}
	if closeErr != nil {
		return closeErr
	}
	if result == nil {
		return core.NewError(core.ErrorCodeMigrationFailed, "controlplane.provision.schema", "schema reconciliation returned no result", false)
	}

	unit, err := s.Store.GetSchemaUnit(ctx, req.SchemaUnitID)
	if err != nil {
		return err
	}
	fingerprintMatches := (unit.SchemaFingerprint == nil && result.SchemaFingerprint == "") ||
		(unit.SchemaFingerprint != nil && result.SchemaFingerprint != "" && *unit.SchemaFingerprint == result.SchemaFingerprint)
	if unit.State == core.SchemaUnitCurrent && unit.AppliedSchemaVersion != nil &&
		*unit.AppliedSchemaVersion == req.TargetSchemaVersion && fingerprintMatches {
		return nil
	}
	evidence := map[string]any{"appliedSchemaVersion": req.TargetSchemaVersion}
	if result.SchemaFingerprint != "" {
		evidence["schemaFingerprint"] = string(result.SchemaFingerprint)
	}
	_, err = s.Store.CompareAndSwapSchemaUnit(ctx, req.SchemaUnitID, unit.RecordVersion, core.Transition{
		TargetState: string(core.SchemaUnitCurrent), Evidence: evidence,
	})
	if err == nil {
		return nil
	}
	reloaded, loadErr := s.Store.GetSchemaUnit(ctx, req.SchemaUnitID)
	if loadErr == nil && reloaded.State == core.SchemaUnitCurrent && reloaded.AppliedSchemaVersion != nil &&
		*reloaded.AppliedSchemaVersion == req.TargetSchemaVersion {
		return nil
	}
	return err
}

func (s *Standalone) ensureProvisionSchemaUnit(ctx context.Context, req ProvisionRequest, tenant *core.TenantRecord, databaseID core.DatabaseId, now time.Time) error {
	unit := core.SchemaUnitRecord{
		SchemaUnitId: req.SchemaUnitID, Engine: core.EngineSQLite, Scope: core.SchemaUnitScopeSQLiteDatabase,
		DatabaseId: &databaseID, TenantKey: &tenant.TenantKey, TargetSchemaVersion: req.TargetSchemaVersion,
		MinimumToleratedSchemaVersion: req.MinimumToleratedVersion, State: core.SchemaUnitPending,
		UpdatedAt: now, RecordVersion: 1,
	}
	existing, err := s.Store.GetSchemaUnit(ctx, req.SchemaUnitID)
	if err != nil {
		if !core.IsCode(err, core.ErrorCodeMigrationFailed) {
			return err
		}
		_, err = s.Store.PutSchemaUnit(ctx, unit)
		return err
	}
	if existing.Engine != unit.Engine || existing.Scope != unit.Scope || existing.DatabaseId == nil || *existing.DatabaseId != databaseID ||
		existing.TenantKey == nil || *existing.TenantKey != tenant.TenantKey || existing.TargetSchemaVersion != req.TargetSchemaVersion ||
		existing.MinimumToleratedSchemaVersion != req.MinimumToleratedVersion {
		return core.NewError(core.ErrorCodeLifecycleOperationConflict, "controlplane.provision.schemaunit", "schema unit evidence does not match the provision request", false)
	}
	return nil
}

func (s *Standalone) ensureProvisionPlacement(ctx context.Context, databaseID core.DatabaseId, tenantKey core.TenantKey, shardID uint32, finalPath, idem string, now time.Time, validate func(*core.PlacementRecord) error) (*core.PlacementRecord, error) {
	placement, err := s.Store.GetPlacement(ctx, databaseID)
	if err == nil {
		if err := validate(placement); err != nil {
			return nil, err
		}
		switch placement.State {
		case core.PlacementProvisioning, core.PlacementActivating, core.PlacementActive, core.PlacementFailed:
			return placement, nil
		default:
			return nil, core.NewError(core.ErrorCodeLifecycleOperationConflict, "controlplane.provision.placement", "placement state conflicts with provisioning recovery", false)
		}
	}
	if !core.IsCode(err, core.ErrorCodeOwnerNotFound) {
		return nil, err
	}
	record := core.PlacementRecord{
		DatabaseId: databaseID, TenantKey: &tenantKey, ShardId: int(shardID), OwnerInstanceId: s.cfg.InstanceID,
		OwnerEpoch: 1, State: core.PlacementProvisioning, DataReadiness: core.DataReadinessUnknown,
		StorageUri: "file://" + finalPath, RecordVersion: 1, UpdatedAt: now,
	}
	placement, err = s.Store.CreatePlacement(ctx, record, idem)
	if err != nil {
		return nil, err
	}
	if err := validate(placement); err != nil {
		return nil, err
	}
	return placement, nil
}

func (s *Standalone) casPlacementState(ctx context.Context, id core.DatabaseId, target, expected core.PlacementState, evidence map[string]any, validate func(*core.PlacementRecord) error) (*core.PlacementRecord, error) {
	current, err := s.Store.GetPlacement(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := validate(current); err != nil {
		return nil, err
	}
	if current.State == target {
		return current, nil
	}
	if expected != "" && current.State != expected {
		return nil, core.NewError(core.ErrorCodeLifecycleOperationConflict, "controlplane.provision.placement-cas", "placement state does not match provisioning transition expectation", false)
	}
	tr := core.Transition{TargetState: string(target), Evidence: evidence}
	if expected != "" {
		tr.ExpectedState = string(expected)
	}
	updated, casErr := s.Store.CompareAndSwapPlacement(ctx, id, current.RecordVersion, tr)
	if core.IsCrashFault(casErr) {
		return nil, casErr
	}
	if casErr == nil {
		if err := validate(updated); err != nil {
			return nil, err
		}
		return updated, nil
	}
	reloaded, loadErr := s.Store.GetPlacement(ctx, id)
	if loadErr == nil && reloaded.State == target && validate(reloaded) == nil {
		return reloaded, nil
	}
	return nil, casErr
}

func (s *Standalone) casTenantActive(ctx context.Context, tenantKey core.TenantKey, current *core.TenantRecord) (*core.TenantRecord, error) {
	updated, err := s.Store.CompareAndSwapTenant(ctx, tenantKey, current.RecordVersion, core.Transition{
		ExpectedState: string(core.TenantProvisioning), TargetState: string(core.TenantActive),
	})
	if err == nil {
		return updated, nil
	}
	reloaded, loadErr := s.Store.GetTenantByKey(ctx, tenantKey)
	if loadErr == nil && reloaded.State == core.TenantActive && reloaded.LifecycleGeneration == current.LifecycleGeneration && reloaded.DatabaseId != nil && current.DatabaseId != nil && *reloaded.DatabaseId == *current.DatabaseId {
		return reloaded, nil
	}
	return nil, err
}

func (s *Standalone) casOperationState(ctx context.Context, id core.OperationId, target, expected core.LifecycleOperationState, evidence map[string]any) (*core.LifecycleOperationRecord, error) {
	current, err := s.Store.GetLifecycleOperation(ctx, id)
	if err != nil {
		return nil, err
	}
	if current.State == target {
		return current, nil
	}
	if current.State != expected {
		return nil, core.NewError(core.ErrorCodeLifecycleOperationConflict, "controlplane.provision.operation-cas", "lifecycle operation state does not match transition expectation", false)
	}
	tr := core.Transition{ExpectedState: string(expected), TargetState: string(target), Evidence: evidence}
	updated, casErr := s.Store.CompareAndSwapLifecycleOperation(ctx, id, current.RecordVersion, tr)
	if casErr == nil {
		return updated, nil
	}
	reloaded, loadErr := s.Store.GetLifecycleOperation(ctx, id)
	if loadErr == nil && reloaded.State == target && reloaded.Kind == current.Kind && reloaded.TenantKey == current.TenantKey && reloaded.IdempotencyKey == current.IdempotencyKey {
		return reloaded, nil
	}
	return nil, casErr
}

func (s *Standalone) failProvisionOperation(ctx context.Context, id core.OperationId, cause error) error {
	code, ok := core.CodeOf(cause)
	if !ok {
		code = core.ErrorCodeProvisioningFailed
	}
	_, err := s.casOperationState(ctx, id, core.LifecycleOperationFailed, core.LifecycleOperationRunning, map[string]any{"errorCode": string(code)})
	return err
}

func (s *Standalone) validatedProvisionResult(ctx context.Context, tenantKey core.TenantKey, operationID core.OperationId, finalPath string, identity sqlite.IdentityMetadata, validatePlacement func(*core.PlacementRecord) error) (*ProvisionResult, error) {
	tenant, err := s.Store.GetTenantByKey(ctx, tenantKey)
	if err != nil {
		return nil, err
	}
	placement, err := s.Store.ResolvePlacement(ctx, identity.DatabaseID)
	if err != nil {
		return nil, err
	}
	operation, err := s.Store.GetLifecycleOperation(ctx, operationID)
	if err != nil {
		return nil, err
	}
	if tenant.State != core.TenantActive || placement.State != core.PlacementActive || operation.State != core.LifecycleOperationCompleted {
		return nil, core.NewError(core.ErrorCodeLifecycleOperationConflict, "controlplane.provision.recovery", "completed provision evidence is not in the expected terminal state", false)
	}
	if err := validatePlacement(placement); err != nil {
		return nil, err
	}
	if err := sqlite.ValidateDatabaseFile(ctx, finalPath, s.Manager.Config(), &identity); err != nil {
		return nil, err
	}
	return &ProvisionResult{Tenant: *tenant, Placement: *placement, Path: finalPath, Operation: *operation}, nil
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
	db, err := sqlite.OpenDatabase(ctx, s.Manager, sqlite.AcquireRequest{
		DatabaseID: *tenant.DatabaseId, ShardID: *tenant.ShardId, Type: sqlite.LeaseOperation,
		ExpectedIdentity: &identity, OwnerEpoch: placement.OwnerEpoch,
		Validator: s.validator(tenantKey, *tenant.DatabaseId),
	})
	if err != nil {
		return nil, err
	}
	revalidated, err := s.Store.ResolvePlacement(ctx, *tenant.DatabaseId)
	if err == nil {
		if revalidated.OwnerInstanceId != s.cfg.InstanceID {
			err = core.NewError(core.ErrorCodeOwnerMoved, op, "sqlite database ownership moved during open", false).WithOwnerEpoch(revalidated.OwnerEpoch)
		} else if revalidated.OwnerEpoch != placement.OwnerEpoch {
			err = core.NewError(core.ErrorCodeStaleEpoch, op, "sqlite database owner epoch advanced during open", false).WithOwnerEpoch(revalidated.OwnerEpoch)
		} else if revalidated.State != core.PlacementActive || revalidated.TargetInstanceId != nil {
			err = core.NewError(core.ErrorCodeOwnerFenced, op, "sqlite database placement changed during open", false).WithOwnerEpoch(revalidated.OwnerEpoch)
		}
	}
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

// DeleteTenant implements crash-recoverable operational deletion fencing for
// Phase 1 standalone mode: tombstone first, local handle fence/verified close,
// then one-file-set quarantine and final tombstone.
func (s *Standalone) deleteTenantFileSetInternal(ctx context.Context, tenantKey core.TenantKey, reason string) (*core.TenantRecord, error) {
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
	placement, err := s.Store.ResolvePlacement(ctx, *tenant.DatabaseId)
	if err != nil {
		return nil, err
	}
	if placement.State != core.PlacementDeleting {
		if _, err := s.Store.CompareAndSwapPlacement(ctx, *tenant.DatabaseId, placement.RecordVersion, core.Transition{TargetState: string(core.PlacementDeleting)}); err != nil {
			reloaded, loadErr := s.Store.ResolvePlacement(ctx, *tenant.DatabaseId)
			if loadErr != nil || reloaded.State != core.PlacementDeleting {
				return nil, err
			}
		}
	}
	_, closeReport, err := s.Manager.Evict(ctx, *tenant.DatabaseId, "tenant-deletion", time.Now().Add(30*time.Second))
	if err != nil && !core.IsCode(err, core.ErrorCodeOwnerNotFound) && !core.IsCode(err, core.ErrorCodeDatabaseClosed) {
		return nil, err
	}
	if closeReport.DatabaseID != "" && !closeReport.CloseVerified {
		return nil, core.NewError(core.ErrorCodeDatabaseClosed, op, "tenant sqlite close was not verified", false)
	}
	if err := core.FireCrashFaultPoint("controlplane.delete.preQuarantine"); err != nil {
		return nil, err
	}
	if tenant.State != core.TenantDeleted {
		if _, err := sqlite.DeletePublishedFileSet(s.cfg.StorageRoot, *tenant.ShardId, *tenant.DatabaseId, nil); err != nil {
			return nil, err
		}
		placement, err := s.Store.ResolvePlacement(ctx, *tenant.DatabaseId)
		if err != nil {
			return nil, err
		}
		if placement.State != core.PlacementQuarantined {
			if _, err := s.Store.CompareAndSwapPlacement(ctx, *tenant.DatabaseId, placement.RecordVersion, core.Transition{TargetState: string(core.PlacementQuarantined)}); err != nil {
				reloaded, loadErr := s.Store.ResolvePlacement(ctx, *tenant.DatabaseId)
				if loadErr != nil || reloaded.State != core.PlacementQuarantined {
					return nil, err
				}
			}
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

// DeleteTenant is retained as the simple standalone deletion facade. It now
// delegates to the durable/idempotent lifecycle operation implementation using
// a stable per-incarnation idempotency key.
func (s *Standalone) DeleteTenant(ctx context.Context, tenantKey core.TenantKey, reason string) (*core.TenantRecord, error) {
	result, err := s.DeleteTenantWithOptions(ctx, tenantKey, DeleteOptions{Reason: reason}, "legacy-delete:"+string(tenantKey))
	if err != nil {
		return nil, err
	}
	return &result.Tenant, nil
}

// ReconcileTenantSchemaOptions controls one tenant schema reconciliation run.
type ReconcileTenantSchemaOptions struct {
	VerifyOnly          bool
	ExpectedFingerprint *core.SchemaFingerprint
}

// ReconcileTenantSchema serializes one schema-reconciler run for one SQLite
// tenant database. Durable schema freezes are validated before the attempt and
// SchemaUnitRecord evidence is advanced only through the portable registry for
// mutating runs; verify-only runs report drift without advancing version state.
func (s *Standalone) ReconcileTenantSchema(ctx context.Context, tenantKey core.TenantKey, desiredSQL string, options ...ReconcileTenantSchemaOptions) (*sqlite.SchemaReconcileResult, error) {
	op := "controlplane.schema.reconcile"
	verifyOnly := false
	var expectedFingerprint *core.SchemaFingerprint
	if len(options) != 0 {
		verifyOnly = options[0].VerifyOnly
		expectedFingerprint = options[0].ExpectedFingerprint
	}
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
		ExpectedSchemaFingerprint: expectedFingerprint,
		VerifyOnly:                verifyOnly, ReplicationAdapter: s.cfg.ReplicationAdapter, ReplicaTechnologyVersion: s.cfg.ReplicaTechnologyVersion,
	})
	if validationErr := s.accessValidator().ValidateSchemaMutation(ctx, *tenant.DatabaseId); validationErr != nil {
		runErr = errors.Join(runErr, validationErr)
	}
	if verifyOnly {
		if runErr != nil {
			return nil, runErr
		}
		return result, nil
	}
	current, loadErr := s.Store.GetSchemaUnit(ctx, *tenant.SchemaUnitId)
	if loadErr != nil {
		return nil, errors.Join(runErr, loadErr)
	}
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
	if _, casErr := s.Store.CompareAndSwapSchemaUnit(ctx, *tenant.SchemaUnitId, current.RecordVersion, transition); casErr != nil {
		reloaded, reloadErr := s.Store.GetSchemaUnit(ctx, *tenant.SchemaUnitId)
		alreadyTerminal := reloadErr == nil && reloaded.State == core.SchemaUnitState(transition.TargetState) && reloaded.DatabaseId != nil && *reloaded.DatabaseId == *tenant.DatabaseId
		if !alreadyTerminal {
			return nil, errors.Join(runErr, casErr)
		}
	}
	if runErr != nil {
		return nil, runErr
	}
	return result, nil
}
