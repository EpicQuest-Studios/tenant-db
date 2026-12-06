package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	moderncsqlite "modernc.org/sqlite"
)

// FileOnlineBackupPort is the SQLite engine implementation of the portable
// OnlineBackupPort. It opens the canonical database through the SQLite driver
// and uses the SQLite Online Backup API; portable control-plane packages never
// import the driver or database/sql for movement.
type FileOnlineBackupPort struct{ cfg Config }

func NewFileOnlineBackupPort(cfg Config) *FileOnlineBackupPort {
	return &FileOnlineBackupPort{cfg: cfg.withDefaults()}
}

var _ core.OnlineBackupPort = (*FileOnlineBackupPort)(nil)

func closeDBConn(conn *sql.Conn, db *sql.DB) error {
	var connErr error
	if conn != nil {
		connErr = conn.Close()
	}
	var dbErr error
	if db != nil {
		dbErr = db.Close()
	}
	return errors.Join(connErr, dbErr)
}

// BackupToStaging produces a consistent raw SQLite database image in the
// caller-selected operation staging path using sqlite3_backup_step. A partial
// destination is always removed; validation/finalization happens before the
// report is returned, but publication/activation remains a separate decision.
func (p *FileOnlineBackupPort) BackupToStaging(ctx context.Context, request core.OnlineBackupRequest) (*core.OnlineBackupReport, error) {
	op := "sqlite.onlineBackup"
	ctx = contextOrBackground(ctx)
	started := time.Now()
	if err := request.DatabaseId.Validate(); err != nil {
		return nil, err
	}
	if err := core.ValidateVirtualShardId(request.ShardId); err != nil {
		return nil, err
	}
	if request.SourcePath == "" || request.StagingPath == "" || filepath.Clean(request.SourcePath) == filepath.Clean(request.StagingPath) {
		return nil, core.NewError(core.ErrorCodeBackupFailed, op, "online backup source/staging paths are invalid", false)
	}
	if _, err := os.Lstat(request.StagingPath); err == nil {
		return nil, core.NewError(core.ErrorCodeBackupFailed, op, "online backup staging path already exists", false)
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(request.StagingPath), 0o700); err != nil {
		return nil, err
	}
	cleanup := func(err error) (*core.OnlineBackupReport, error) {
		_ = os.Remove(request.StagingPath)
		_ = os.Remove(request.StagingPath + "-wal")
		_ = os.Remove(request.StagingPath + "-shm")
		return nil, err
	}
	db, err := openSQLDB(request.SourcePath, p.cfg)
	if err != nil {
		return nil, err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return nil, classifyDriverError(op+".conn", err)
	}
	if err := applyRequiredPragmas(ctx, conn, p.cfg, false); err != nil {
		_ = closeDBConn(conn, db)
		return nil, validationError(op+".pragmas", err)
	}
	if err := ValidateMetadata(ctx, conn, nil); err != nil {
		_ = closeDBConn(conn, db)
		return nil, validationError(op+".metadata", err)
	}
	var backup *moderncsqlite.Backup
	rawErr := conn.Raw(func(driverConn any) error {
		backuper, ok := driverConn.(sqliteBackuper)
		if !ok {
			return fmt.Errorf("modernc sqlite connection does not expose online backup")
		}
		var err error
		backup, err = backuper.NewBackup(request.StagingPath)
		return err
	})
	if rawErr != nil {
		_ = closeDBConn(conn, db)
		return cleanup(classifyDriverError(op+".init", rawErr))
	}
	finished := false
	finish := func() error {
		if finished {
			return nil
		}
		finished = true
		return backup.Finish()
	}
	for {
		if err := core.ContextError(op, ctx.Err()); err != nil {
			finishErr := finish()
			_ = closeDBConn(conn, db)
			return cleanup(errors.Join(err, finishErr))
		}
		more, stepErr := backup.Step(128)
		if stepErr != nil {
			finishErr := finish()
			_ = closeDBConn(conn, db)
			return cleanup(errors.Join(classifyDriverError(op+".step", stepErr), finishErr))
		}
		if !more {
			break
		}
	}
	if err := finish(); err != nil {
		_ = closeDBConn(conn, db)
		return cleanup(classifyDriverError(op+".finish", err))
	}
	if err := closeDBConn(conn, db); err != nil {
		return cleanup(err)
	}
	level := IntegrityLevel(request.IntegrityLevel)
	if level == "" {
		level = IntegrityQuick
	}
	validation, length, digest, err := FinalizeStagedSQLiteImage(ctx, request.StagingPath, p.cfg, nil, level)
	if err != nil {
		return cleanup(err)
	}
	identity, schemaState, err := ReadMetadataFile(ctx, request.StagingPath, p.cfg)
	if err != nil {
		return cleanup(err)
	}
	if identity.DatabaseID != request.DatabaseId || identity.ShardID != request.ShardId {
		return cleanup(core.NewError(core.ErrorCodeDatabaseCorrupt, op, "online backup identity does not match requested movement unit", false))
	}
	appID := int32(TenantDBApplicationID)
	metadataVersion := int64(TenantDBMetadataVersion)
	return &core.OnlineBackupReport{
		OutputPath: request.StagingPath, Method: string(BackupMethodOnlineBackup), ByteLength: length, Sha256: digest,
		SchemaUnitId: schemaState.SchemaUnitID, TargetSchemaVersion: &schemaState.TargetSchemaVersion,
		AppliedSchemaVersion: schemaState.AppliedSchemaVersion, SchemaFingerprint: schemaState.SchemaFingerprint,
		SQLiteApplicationId: &appID, TenantDbMetadataVersion: &metadataVersion,
		Validation: core.JSONObject{
			"level": string(validation.Level), "quickCheck": validation.QuickCheck,
			"integrityCheck": validation.IntegrityCheck, "foreignKeyCheck": validation.ForeignKeyCheck,
			"durationMs": validation.DurationMS, "backupDurationMs": time.Since(started).Milliseconds(),
		},
	}, nil
}
