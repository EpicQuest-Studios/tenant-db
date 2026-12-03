package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// StagingPurposeProvision is the provisioning operation purpose used in the
// canonical staging layout. The other lifecycle purposes share the same path
// contract as they are implemented.
const StagingPurposeProvision = "provision"

func validStagingPurpose(purpose string) bool {
	switch purpose {
	case StagingPurposeProvision, "movement", "restore", "archive", "export", "erasure", "backup", "restore-test":
		return true
	default:
		return false
	}
}

// CanonicalStagingDatabasePath resolves the canonical operation-scoped staging
// path {storageRoot}/sqlite/staging/{purpose}/{operationId}/{databaseId}.db.
func CanonicalStagingDatabasePath(storageRoot, purpose string, operationID core.OperationId, databaseID core.DatabaseId) (string, error) {
	if !validStagingPurpose(purpose) {
		return "", fmt.Errorf("invalid sqlite staging purpose %q", purpose)
	}
	if err := operationID.Validate(); err != nil {
		return "", err
	}
	if err := databaseID.Validate(); err != nil {
		return "", err
	}
	root, err := canonicalStorageRoot(storageRoot)
	if err != nil {
		return "", err
	}
	path := filepath.Join(root, "sqlite", "staging", purpose, string(operationID), string(databaseID)+".db")
	if !withinRoot(root, path) {
		return "", fmt.Errorf("staging path escapes storage root")
	}
	if err := rejectSymlinkComponents(root, path); err != nil {
		return "", err
	}
	return path, nil
}

func validationError(op string, err error) error {
	if err == nil {
		return nil
	}
	if core.IsCode(err, core.ErrorCodeOwnerMoved) {
		return err
	}
	return core.WrapError(core.ErrorCodeDatabaseCorrupt, op, "sqlite database validation failed", false, err)
}

func validateExistingPublished(ctx context.Context, finalPath string, cfg Config, identity *IdentityMetadata) error {
	if _, err := os.Lstat(finalPath); err != nil {
		return err
	}
	return validationError("sqlite.provision.validate-published", ValidateDatabaseFile(ctx, finalPath, cfg, identity))
}

func cleanupOperationStaging(stageDir string) error {
	if err := os.RemoveAll(stageDir); err != nil {
		return err
	}
	return fsyncDir(filepath.Dir(stageDir))
}

// StageInitializePublishDatabase creates a tenant SQLite image in canonical
// operation-scoped staging, validates metadata v1, checkpoints/closes it, then
// publishes the self-contained main database file without overwriting existing
// canonical bytes. Retrying with the same operation id reuses valid staging or
// recognizes an already-published exact incarnation; foreign or mismatched
// canonical files fail closed and are never adopted or overwritten.
func StageInitializePublishDatabase(ctx context.Context, cfg Config, shardID uint32, identity IdentityMetadata, schemaState SchemaStateMetadata, purpose string, operationID core.OperationId) (string, error) {
	ctx = contextOrBackground(ctx)
	cfg = cfg.withDefaults()
	if err := validateIdentityMetadata(identity); err != nil {
		return "", err
	}
	finalPath, err := CanonicalDatabasePath(cfg.StorageRoot, shardID, identity.DatabaseID)
	if err != nil {
		return "", err
	}
	if _, err := os.Lstat(finalPath); err == nil {
		if err := validateExistingPublished(ctx, finalPath, cfg, &identity); err == nil {
			return finalPath, nil
		} else {
			return "", err
		}
	} else if !os.IsNotExist(err) {
		return "", err
	}
	stagePath, err := CanonicalStagingDatabasePath(cfg.StorageRoot, purpose, operationID, identity.DatabaseID)
	if err != nil {
		return "", err
	}
	stageDir := filepath.Dir(stagePath)
	if st, err := os.Lstat(stagePath); err == nil {
		if st.IsDir() {
			return "", fmt.Errorf("staging database path is a directory")
		}
		// Operation staging is not authoritative. A valid image can be republished;
		// partial/foreign staging is discarded because it can never contain serving
		// tenant state that is not also represented by the canonical final file.
		if err := ValidateDatabaseFile(ctx, stagePath, cfg, &identity); err != nil {
			if err := cleanupOperationStaging(stageDir); err != nil {
				return "", err
			}
		}
	} else if !os.IsNotExist(err) {
		return "", err
	}
	if err := os.MkdirAll(stageDir, 0o700); err != nil {
		return "", err
	}
	if err := os.Chmod(stageDir, 0o700); err != nil {
		return "", err
	}
	if _, err := os.Lstat(stagePath); os.IsNotExist(err) {
		db, err := OpenInitializedFile(ctx, stagePath, cfg, identity, schemaState)
		if err != nil {
			_ = cleanupOperationStaging(stageDir)
			return "", core.WrapError(core.ErrorCodeProvisioningFailed, "sqlite.provision.initialize", "sqlite tenant initialization failed", true, err)
		}
		if err := checkpointDatabaseForPublish(ctx, db); err != nil {
			_ = db.Close()
			_ = cleanupOperationStaging(stageDir)
			return "", core.WrapError(core.ErrorCodeProvisioningFailed, "sqlite.provision.checkpoint", "sqlite tenant checkpoint before publication failed", true, err)
		}
		if err := db.Close(); err != nil {
			_ = cleanupOperationStaging(stageDir)
			return "", classifyDriverError("sqlite.provision.close", err)
		}
	}
	if err := ValidateDatabaseFile(ctx, stagePath, cfg, &identity); err != nil {
		_ = cleanupOperationStaging(stageDir)
		return "", core.WrapError(core.ErrorCodeProvisioningFailed, "sqlite.provision.validate", "sqlite tenant validation failed", true, validationError("sqlite.provision.validate", err))
	}
	// The controlled TRUNCATE checkpoint above makes the main file self-contained.
	// Operation-owned sidecars are therefore not part of the publication payload;
	// removing them before linking makes publication of the durable content a
	// single no-overwrite atomic filesystem operation.
	for _, sidecar := range []string{stagePath + "-wal", stagePath + "-shm"} {
		if err := os.Remove(sidecar); err != nil && !os.IsNotExist(err) {
			return "", err
		}
	}
	if err := fsyncFile(stagePath); err != nil {
		return "", err
	}
	if err := fsyncDir(stageDir); err != nil {
		return "", err
	}
	if err := prepareDatabaseDirectories(finalPath); err != nil {
		return "", err
	}
	if err := core.FireCrashFaultPoint("sqlite.provision.prePublish"); err != nil {
		return "", err
	}
	if err := os.Link(stagePath, finalPath); err != nil {
		if os.IsExist(err) {
			if validateErr := validateExistingPublished(ctx, finalPath, cfg, &identity); validateErr == nil {
				_ = cleanupOperationStaging(stageDir)
				return finalPath, nil
			} else {
				return "", validateErr
			}
		}
		return "", err
	}
	publishErr := error(nil)
	if err := os.Remove(stagePath); err != nil && !os.IsNotExist(err) {
		publishErr = err
	}
	if err := os.Remove(stageDir); err != nil && !os.IsNotExist(err) && publishErr == nil {
		publishErr = err
	}
	if err := fsyncDir(filepath.Dir(stageDir)); err != nil && publishErr == nil {
		publishErr = err
	}
	if err := fsyncDir(filepath.Dir(finalPath)); err != nil && publishErr == nil {
		publishErr = err
	}
	if err := FsyncDatabaseAndDirectory(ctx, finalPath); err != nil && publishErr == nil {
		publishErr = err
	}
	if publishErr != nil {
		return "", publishErr
	}
	return finalPath, nil
}

func checkpointDatabaseForPublish(ctx context.Context, db interface {
	Conn(context.Context) (*sql.Conn, error)
}) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return classifyDriverError("sqlite.provision.checkpoint.conn", err)
	}
	var busy, logFrames, checkpointed int64
	err = conn.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &logFrames, &checkpointed)
	closeErr := conn.Close()
	if err != nil {
		return classifyDriverError("sqlite.provision.checkpoint", err)
	}
	if busy != 0 {
		return core.NewError(core.ErrorCodeDatabaseBusy, "sqlite.provision.checkpoint", "sqlite database is busy during provisioning checkpoint", true)
	}
	return closeErr
}

// ValidateDatabaseFile performs the mandatory `open` integrity level: open
// through the correctness profile, verify required pragmas/application identity
// and singleton metadata v1. It never runs expensive quick/full integrity checks.
func ValidateDatabaseFile(ctx context.Context, path string, cfg Config, expected *IdentityMetadata) error {
	db, err := openSQLDB(path, cfg.withDefaults())
	if err != nil {
		return err
	}
	conn, err := db.Conn(contextOrBackground(ctx))
	if err != nil {
		_ = db.Close()
		return classifyDriverError("sqlite.validate.conn", err)
	}
	if err := applyRequiredPragmas(ctx, conn, cfg, false); err != nil {
		_ = conn.Close()
		_ = db.Close()
		return validationError("sqlite.validate.pragmas", err)
	}
	err = ValidateMetadata(ctx, conn, expected)
	if err != nil {
		err = validationError("sqlite.validate.metadata", err)
	}
	closeErr := conn.Close()
	dbErr := db.Close()
	return errors.Join(err, closeErr, dbErr)
}

// DeletePublishedFileSet quarantines one verified-closed canonical database
// file set. It returns typed deletion-state errors rather than unlinking live
// bytes in place.
func DeletePublishedFileSet(storageRoot string, shardID uint32, databaseID core.DatabaseId, operationID *core.OperationId) (*core.QuarantineRecord, error) {
	quarantineID, err := core.NewUUIDv7()
	if err != nil {
		return nil, err
	}
	record, err := QuarantineFileSet(storageRoot, shardID, databaseID, quarantineID, "tenant-operational-deletion", operationID)
	if err != nil {
		return nil, core.WrapError(core.ErrorCodeTenantDeleting, "sqlite.delete.quarantine", "sqlite tenant file-set quarantine failed", true, err)
	}
	return record, nil
}

// ValidateReactivation validates that an embedded metadata identity still
// matches registry placement/lifecycle evidence supplied by the control plane.
// SQLite never blindly adopts a file whose database identity or incarnation
// generation diverges.
func ValidateReactivation(identity IdentityMetadata, tenant *core.TenantRecord, placement *core.PlacementRecord) error {
	if tenant == nil || placement == nil {
		return core.NewError(core.ErrorCodeOwnerNotFound, "sqlite.reactivation", "tenant or placement evidence is absent", false)
	}
	if tenant.State != core.TenantActive && tenant.State != core.TenantSuspended {
		return lifecycleStateError("sqlite.reactivation", tenant.State)
	}
	if identity.DatabaseID != placement.DatabaseId || identity.LifecycleGeneration != tenant.LifecycleGeneration {
		return core.NewError(core.ErrorCodeOwnerMoved, "sqlite.reactivation", "sqlite identity does not match current ownership/incarnation", false)
	}
	if identity.TenantKey == nil || tenant.TenantKey != *identity.TenantKey || placement.TenantKey == nil || *placement.TenantKey != tenant.TenantKey {
		return core.NewError(core.ErrorCodeOwnerMoved, "sqlite.reactivation", "sqlite tenant incarnation key mismatch", false)
	}
	return nil
}

func lifecycleStateError(op string, state core.TenantLifecycleState) error {
	switch state {
	case core.TenantProvisioning:
		return core.NewError(core.ErrorCodeTenantProvisioning, op, "tenant is provisioning", true)
	case core.TenantSuspended:
		return core.NewError(core.ErrorCodeTenantSuspended, op, "tenant is suspended", false)
	case core.TenantArchived:
		return core.NewError(core.ErrorCodeTenantArchived, op, "tenant is archived", false)
	case core.TenantRestoring:
		return core.NewError(core.ErrorCodeTenantRestoring, op, "tenant is restoring", true)
	case core.TenantDeleting:
		return core.NewError(core.ErrorCodeTenantDeleting, op, "tenant is deleting", true)
	case core.TenantDeleted, core.TenantPurging, core.TenantPurged:
		return core.NewError(core.ErrorCodeTenantDeleted, op, "tenant is deleted or purged", false)
	case core.TenantErasing:
		return core.NewError(core.ErrorCodeTenantErasing, op, "tenant is erasing", true)
	case core.TenantErased:
		return core.NewError(core.ErrorCodeTenantErased, op, "tenant is erased", false)
	case core.TenantArchiving:
		return core.NewError(core.ErrorCodeTenantStateConflict, op, "tenant is archiving", true)
	default:
		return core.NewError(core.ErrorCodeTenantStateConflict, op, "tenant state does not admit data-plane access", true)
	}
}
