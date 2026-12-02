package sqlite

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// StageInitializePublishDatabase creates a tenant SQLite image in staging,
// validates metadata v1, closes it, then publishes the complete file set by
// rename within the storage root. A crash before publish leaves only staging;
// a crash after rename leaves the canonical file. Existing canonical files are
// never overwritten.
func StageInitializePublishDatabase(ctx context.Context, cfg Config, shardID uint32, identity IdentityMetadata, schemaState SchemaStateMetadata) (string, error) {
	ctx = contextOrBackground(ctx)
	cfg = cfg.withDefaults()
	finalPath, err := CanonicalDatabasePath(cfg.StorageRoot, shardID, identity.DatabaseID)
	if err != nil {
		return "", err
	}
	if _, err := os.Lstat(finalPath); err == nil {
		return "", core.NewError(core.ErrorCodeTenantStateConflict, "sqlite.provision.publish", "canonical sqlite database file already exists", false)
	} else if !os.IsNotExist(err) {
		return "", err
	}
	root, err := canonicalStorageRoot(cfg.StorageRoot)
	if err != nil {
		return "", err
	}
	stageID, err := core.NewUUIDv7()
	if err != nil {
		return "", err
	}
	stageDir := filepath.Join(root, "sqlite", "staging", string(identity.DatabaseID), stageID)
	if !withinRoot(root, stageDir) {
		return "", fmt.Errorf("staging path escapes storage root")
	}
	if err := rejectSymlinkComponents(root, stageDir); err != nil {
		return "", err
	}
	if err := os.MkdirAll(stageDir, 0o700); err != nil {
		return "", err
	}
	stagePath := filepath.Join(stageDir, filepath.Base(finalPath))
	db, err := OpenInitializedFile(ctx, stagePath, cfg, identity, schemaState)
	if err != nil {
		_ = os.RemoveAll(stageDir)
		return "", core.WrapError(core.ErrorCodeProvisioningFailed, "sqlite.provision.initialize", "sqlite tenant initialization failed", true, err)
	}
	if err := db.Close(); err != nil {
		_ = os.RemoveAll(stageDir)
		return "", classifyDriverError("sqlite.provision.close", err)
	}
	if err := ValidateDatabaseFile(ctx, stagePath, cfg, &identity); err != nil {
		_ = os.RemoveAll(stageDir)
		return "", core.WrapError(core.ErrorCodeProvisioningFailed, "sqlite.provision.validate", "sqlite tenant validation failed", true, err)
	}
	if err := prepareDatabaseDirectories(finalPath); err != nil {
		return "", err
	}
	for _, src := range sidecarPaths(stagePath) {
		if _, err := os.Lstat(src); err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return "", err
		}
		dst := filepath.Join(filepath.Dir(finalPath), filepath.Base(src))
		if filepath.Base(src) == filepath.Base(stagePath) {
			dst = finalPath
		}
		if err := os.Rename(src, dst); err != nil {
			return "", err
		}
		_ = chmodRestrictive(dst)
	}
	_ = os.RemoveAll(stageDir)
	if err := fsyncDir(filepath.Dir(finalPath)); err != nil {
		return "", err
	}
	if err := FsyncDatabaseAndDirectory(ctx, finalPath); err != nil {
		return "", err
	}
	if err := fsyncDir(stageDir); err != nil && !os.IsNotExist(err) {
		return "", err
	}
	return finalPath, nil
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
		return err
	}
	err = ValidateMetadata(ctx, conn, expected)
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
