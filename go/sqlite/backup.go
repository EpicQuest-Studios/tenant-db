package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	moderncsqlite "modernc.org/sqlite"
)

// BackupMethod selects the consistent SQLite image production mechanism.
type BackupMethod string

const (
	BackupMethodOnlineBackup BackupMethod = "online-backup"
	BackupMethodVacuumInto   BackupMethod = "vacuum-into"
)

func (v BackupMethod) Validate() error {
	switch v {
	case BackupMethodOnlineBackup, BackupMethodVacuumInto:
		return nil
	default:
		return fmt.Errorf("invalid sqlite backup method %q", string(v))
	}
}

// IntegrityLevel is the ordered artifact/restore validation level in
// SPEC-SQLITE.md §9.6.
type IntegrityLevel string

const (
	IntegrityOpen  IntegrityLevel = "open"
	IntegrityQuick IntegrityLevel = "quick"
	IntegrityFull  IntegrityLevel = "full"
)

func (v IntegrityLevel) Validate() error {
	switch v {
	case IntegrityOpen, IntegrityQuick, IntegrityFull:
		return nil
	default:
		return fmt.Errorf("invalid sqlite integrity level %q", string(v))
	}
}

// BackupOptions controls one owner-scoped staging backup operation.
type BackupOptions struct {
	Method           BackupMethod
	IntegrityLevel   IntegrityLevel
	PagesPerStep     int32
	ExpectedIdentity *IdentityMetadata
}

// ImageValidationReport is the privacy-minimized integrity evidence retained
// in lifecycle operation checkpoints/audit evidence.
type ImageValidationReport struct {
	Level           IntegrityLevel `json:"level"`
	ApplicationID   int64          `json:"applicationId"`
	UserVersion     int64          `json:"userVersion"`
	QuickCheck      bool           `json:"quickCheck"`
	IntegrityCheck  bool           `json:"integrityCheck"`
	ForeignKeyCheck bool           `json:"foreignKeyCheck"`
	DurationMS      int64          `json:"durationMs"`
}

// BackupReport records backup completion before envelope compression/encryption.
type BackupReport struct {
	OutputPath     string                `json:"outputPath"`
	Method         BackupMethod          `json:"method"`
	ByteLength     int64                 `json:"byteLength"`
	Sha256         string                `json:"sha256"`
	PageCount      int                   `json:"pageCount,omitempty"`
	RemainingPages int                   `json:"remainingPages,omitempty"`
	Validation     ImageValidationReport `json:"validation"`
	Identity       IdentityMetadata      `json:"-"`
	SchemaState    SchemaStateMetadata   `json:"-"`
	DurationMS     int64                 `json:"durationMs"`
}

func quoteSQLiteString(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

// QuoteSQLiteIdentifier centrally quotes one SQLite identifier. It permits any
// non-NUL SQLite identifier text by escaping double quotes; callers still use
// inventory allow-lists to decide which identifiers are in scope.
func QuoteSQLiteIdentifier(value string) (string, error) {
	if value == "" || strings.ContainsRune(value, 0) {
		return "", fmt.Errorf("sqlite identifier is empty or contains NUL")
	}
	return `"` + strings.ReplaceAll(value, `"`, `""`) + `"`, nil
}

func checkSingleOKRows(ctx context.Context, conn *sql.Conn, query string) (bool, error) {
	rows, err := conn.QueryContext(ctx, query)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	ok := true
	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			return false, err
		}
		if !strings.EqualFold(value, "ok") {
			ok = false
		}
	}
	return ok, rows.Err()
}

func checkNoRows(ctx context.Context, conn *sql.Conn, query string) (bool, error) {
	rows, err := conn.QueryContext(ctx, query)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	if rows.Next() {
		return false, nil
	}
	return true, rows.Err()
}

// ValidateSQLiteImageIntegrity validates a staged database image at the exact
// ordered level required by artifact/restore policy. `open` is always included.
// It never performs quick/full validation as part of lazy request-path opens.
func ValidateSQLiteImageIntegrity(ctx context.Context, path string, cfg Config, expected *IdentityMetadata, level IntegrityLevel) (*ImageValidationReport, error) {
	ctx = contextOrBackground(ctx)
	if err := level.Validate(); err != nil {
		return nil, err
	}
	started := time.Now()
	db, err := openSQLDB(path, cfg.withDefaults())
	if err != nil {
		return nil, err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return nil, classifyDriverError("sqlite.integrity.conn", err)
	}
	report := &ImageValidationReport{Level: level}
	if err := applyRequiredPragmas(ctx, conn, cfg, false); err != nil {
		_ = conn.Close()
		_ = db.Close()
		return nil, validationError("sqlite.integrity.pragmas", err)
	}
	if err := ValidateMetadata(ctx, conn, expected); err != nil {
		_ = conn.Close()
		_ = db.Close()
		return nil, validationError("sqlite.integrity.metadata", err)
	}
	report.ApplicationID, err = queryInt64(ctx, conn, "PRAGMA application_id")
	if err == nil {
		report.UserVersion, err = queryInt64(ctx, conn, "PRAGMA user_version")
	}
	if err != nil {
		_ = conn.Close()
		_ = db.Close()
		return nil, classifyDriverError("sqlite.integrity.pragmas-read", err)
	}
	if level == IntegrityQuick || level == IntegrityFull {
		quickQuery := "PRAGMA quick_check"
		if level == IntegrityFull {
			quickQuery = "PRAGMA integrity_check"
		}
		ok, checkErr := checkSingleOKRows(ctx, conn, quickQuery)
		if checkErr != nil {
			_ = conn.Close()
			_ = db.Close()
			return nil, classifyDriverError("sqlite.integrity.check", checkErr)
		}
		if level == IntegrityQuick {
			report.QuickCheck = ok
		} else {
			report.IntegrityCheck = ok
		}
		if !ok {
			_ = conn.Close()
			_ = db.Close()
			return nil, core.NewError(core.ErrorCodeDatabaseCorrupt, "sqlite.integrity.check", "sqlite staged image failed integrity validation", false)
		}
	}
	if level == IntegrityFull {
		ok, fkErr := checkNoRows(ctx, conn, "PRAGMA foreign_key_check")
		if fkErr != nil {
			_ = conn.Close()
			_ = db.Close()
			return nil, classifyDriverError("sqlite.integrity.foreign-key-check", fkErr)
		}
		report.ForeignKeyCheck = ok
		if !ok {
			_ = conn.Close()
			_ = db.Close()
			return nil, core.NewError(core.ErrorCodeDatabaseCorrupt, "sqlite.integrity.foreign-key-check", "sqlite staged image failed foreign-key validation", false)
		}
	}
	report.DurationMS = time.Since(started).Milliseconds()
	closeErr := conn.Close()
	dbErr := db.Close()
	if err := errors.Join(closeErr, dbErr); err != nil {
		return nil, err
	}
	return report, nil
}

// FinalizeStagedSQLiteImage validates, checkpoints, closes, removes operation
// owned empty sidecars, fsyncs, and measures a staging image. It does not make
// the image authoritative; publication is a separate atomic no-overwrite step.
func FinalizeStagedSQLiteImage(ctx context.Context, path string, cfg Config, expected *IdentityMetadata, level IntegrityLevel) (*ImageValidationReport, int64, string, error) {
	validation, err := ValidateSQLiteImageIntegrity(ctx, path, cfg, expected, level)
	if err != nil {
		return nil, 0, "", err
	}
	db, err := openSQLDB(path, cfg.withDefaults())
	if err != nil {
		return nil, 0, "", err
	}
	if err := checkpointDatabaseForPublish(ctx, db); err != nil {
		_ = db.Close()
		return nil, 0, "", err
	}
	if err := db.Close(); err != nil {
		return nil, 0, "", err
	}
	// After a verified TRUNCATE checkpoint and close these operation-owned
	// sidecars are not durable payload. Remove them only in that quiesced state.
	for _, sidecar := range []string{path + "-wal", path + "-shm"} {
		if err := os.Remove(sidecar); err != nil && !os.IsNotExist(err) {
			return nil, 0, "", err
		}
	}
	if err := fsyncFile(path); err != nil {
		return nil, 0, "", err
	}
	if err := fsyncDir(filepath.Dir(path)); err != nil {
		return nil, 0, "", err
	}
	digest, length, err := fileSHA256(path)
	if err != nil {
		return nil, 0, "", err
	}
	return validation, length, digest, nil
}

type sqliteBackuper interface {
	NewBackup(dstURI string) (*moderncsqlite.Backup, error)
}

// BackupToStaging creates a consistent raw SQLite main-database image in a new
// operation-owned staging path. Online Backup uses the driver-visible SQLite
// backup object while holding a typed backup lease; VACUUM INTO runs on the
// pinned writer path. Interrupted/partial output is removed and never published.
func (d *Database) BackupToStaging(ctx context.Context, stagingPath string, options BackupOptions) (*BackupReport, error) {
	op := "sqlite.backup"
	ctx = contextOrBackground(ctx)
	started := time.Now()
	if strings.TrimSpace(stagingPath) == "" {
		return nil, fmt.Errorf("backup staging path must not be empty")
	}
	if options.Method == "" {
		options.Method = BackupMethodOnlineBackup
	}
	if options.IntegrityLevel == "" {
		options.IntegrityLevel = IntegrityQuick
	}
	if err := options.Method.Validate(); err != nil {
		return nil, err
	}
	if err := options.IntegrityLevel.Validate(); err != nil {
		return nil, err
	}
	if options.PagesPerStep == 0 {
		options.PagesPerStep = 128
	}
	if options.PagesPerStep < 0 {
		return nil, fmt.Errorf("backup pages per step must not be negative")
	}
	if err := d.lease.validateUse(ctx, op); err != nil {
		return nil, err
	}
	if _, err := os.Lstat(stagingPath); err == nil {
		return nil, core.NewError(core.ErrorCodeBackupFailed, op, "backup staging path already exists", false)
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(stagingPath), 0o700); err != nil {
		return nil, err
	}
	backupLease, err := d.lease.entry.manager.acquireNested(d.lease, LeaseBackup)
	if err != nil {
		return nil, err
	}
	defer backupLease.Release()
	conn, err := d.lease.entry.db.Conn(ctx)
	if err != nil {
		return nil, classifyDriverError(op+".conn", err)
	}
	defer conn.Close()
	cleanup := func(err error) (*BackupReport, error) {
		_ = os.Remove(stagingPath)
		_ = os.Remove(stagingPath + "-wal")
		_ = os.Remove(stagingPath + "-shm")
		return nil, err
	}
	pageCount := 0
	remaining := 0
	if options.Method == BackupMethodOnlineBackup {
		var backup *moderncsqlite.Backup
		rawErr := conn.Raw(func(driverConn any) error {
			backuper, ok := driverConn.(sqliteBackuper)
			if !ok {
				return fmt.Errorf("modernc sqlite connection does not expose online backup")
			}
			var err error
			backup, err = backuper.NewBackup(stagingPath)
			return err
		})
		if rawErr != nil {
			return cleanup(classifyDriverError(op+".init", rawErr))
		}
		finished := false
		finishBackup := func() error {
			if finished {
				return nil
			}
			finished = true
			return backup.Finish()
		}
		for {
			if err := core.ContextError(op, ctx.Err()); err != nil {
				finishErr := finishBackup()
				return cleanup(errors.Join(err, finishErr))
			}
			more, stepErr := backup.Step(options.PagesPerStep)
			pageCount = backup.PageCount()
			remaining = backup.Remaining()
			if stepErr != nil {
				finishErr := finishBackup()
				return cleanup(errors.Join(classifyDriverError(op+".step", stepErr), finishErr))
			}
			if !more {
				break
			}
		}
		if err := finishBackup(); err != nil {
			return cleanup(classifyDriverError(op+".finish", err))
		}
	} else {
		if _, err := conn.ExecContext(ctx, "VACUUM INTO "+quoteSQLiteString(stagingPath)); err != nil {
			return cleanup(classifyDriverError(op+".vacuum", err))
		}
	}
	if err := d.lease.validateUse(ctx, op); err != nil {
		return cleanup(err)
	}
	validation, length, digest, err := FinalizeStagedSQLiteImage(ctx, stagingPath, d.lease.entry.manager.cfg, options.ExpectedIdentity, options.IntegrityLevel)
	if err != nil {
		return cleanup(err)
	}
	identity, schemaState, metadataErr := ReadMetadataFile(ctx, stagingPath, d.lease.entry.manager.cfg)
	if metadataErr != nil {
		return cleanup(metadataErr)
	}
	return &BackupReport{
		OutputPath: stagingPath, Method: options.Method, ByteLength: length, Sha256: digest,
		PageCount: pageCount, RemainingPages: remaining, Validation: *validation,
		Identity: identity, SchemaState: schemaState, DurationMS: time.Since(started).Milliseconds(),
	}, nil
}

// VacuumRebuildStagedSQLiteImage rebuilds an already closed operation-owned
// staging image into a fresh target file. VACUUM reconstructs the logical
// database pages and therefore excludes deleted-row freelist/unallocated bytes
// from the target. The source is left untouched; callers decide when to discard
// it after validating the fresh image.
func VacuumRebuildStagedSQLiteImage(ctx context.Context, sourcePath, targetPath string, cfg Config, level IntegrityLevel) (*BackupReport, error) {
	op := "sqlite.vacuum-rebuild"
	ctx = contextOrBackground(ctx)
	started := time.Now()
	if level == "" {
		level = IntegrityQuick
	}
	if err := level.Validate(); err != nil {
		return nil, err
	}
	if sourcePath == "" || targetPath == "" || filepath.Clean(sourcePath) == filepath.Clean(targetPath) {
		return nil, fmt.Errorf("vacuum rebuild requires distinct source and target paths")
	}
	if _, err := os.Lstat(targetPath); err == nil {
		return nil, core.NewError(core.ErrorCodeBackupFailed, op, "vacuum rebuild target already exists", false)
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(targetPath), 0o700); err != nil {
		return nil, err
	}
	cleanup := func(err error) (*BackupReport, error) {
		_ = os.Remove(targetPath)
		_ = os.Remove(targetPath + "-wal")
		_ = os.Remove(targetPath + "-shm")
		return nil, err
	}
	db, err := openSQLDB(sourcePath, cfg.withDefaults())
	if err != nil {
		return nil, err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return nil, classifyDriverError(op+".conn", err)
	}
	if _, err := conn.ExecContext(ctx, "VACUUM INTO "+quoteSQLiteString(targetPath)); err != nil {
		_ = conn.Close()
		_ = db.Close()
		return cleanup(classifyDriverError(op+".vacuum", err))
	}
	if err := conn.Close(); err != nil {
		_ = db.Close()
		return cleanup(err)
	}
	if err := db.Close(); err != nil {
		return cleanup(err)
	}
	validation, length, digest, err := FinalizeStagedSQLiteImage(ctx, targetPath, cfg, nil, level)
	if err != nil {
		return cleanup(err)
	}
	identity, schemaState, err := ReadMetadataFile(ctx, targetPath, cfg)
	if err != nil {
		return cleanup(err)
	}
	return &BackupReport{OutputPath: targetPath, Method: BackupMethodVacuumInto, ByteLength: length, Sha256: digest, Validation: *validation, Identity: identity, SchemaState: schemaState, DurationMS: time.Since(started).Milliseconds()}, nil
}

// ReadMetadataFile reads identity and schema singleton metadata without making
// the file serviceable.
func ReadMetadataFile(ctx context.Context, path string, cfg Config) (IdentityMetadata, SchemaStateMetadata, error) {
	db, err := openSQLDB(path, cfg.withDefaults())
	if err != nil {
		return IdentityMetadata{}, SchemaStateMetadata{}, err
	}
	conn, err := db.Conn(contextOrBackground(ctx))
	if err != nil {
		_ = db.Close()
		return IdentityMetadata{}, SchemaStateMetadata{}, classifyDriverError("sqlite.metadata-file.conn", err)
	}
	identity, identityErr := ReadIdentityMetadata(ctx, conn)
	schemaState, schemaErr := ReadSchemaStateMetadata(ctx, conn)
	closeErr := conn.Close()
	dbErr := db.Close()
	if err := errors.Join(identityErr, schemaErr, closeErr, dbErr); err != nil {
		return IdentityMetadata{}, SchemaStateMetadata{}, err
	}
	return identity, schemaState, nil
}

// RewriteIdentityMetadata transactionally rewrites restore-copy identity in a
// staging image before publication. The source artifact remains immutable; the
// lineage is carried by the control-plane operation and artifact catalog.
func RewriteIdentityMetadata(ctx context.Context, path string, cfg Config, identity IdentityMetadata, schemaUnitID core.SchemaUnitId) error {
	ctx = contextOrBackground(ctx)
	if err := validateIdentityMetadata(identity); err != nil {
		return err
	}
	db, err := openSQLDB(path, cfg.withDefaults())
	if err != nil {
		return err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return classifyDriverError("sqlite.restore.rewrite.conn", err)
	}
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		_ = conn.Close()
		_ = db.Close()
		return classifyDriverError("sqlite.restore.rewrite.begin", err)
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
		}
	}()
	var tenantKey any
	if identity.TenantKey != nil {
		tenantKey = string(*identity.TenantKey)
	}
	var physical any
	if identity.PhysicalShardIndex != nil {
		physical = int64(*identity.PhysicalShardIndex)
	}
	result, err := conn.ExecContext(ctx, `UPDATE _tenant_db_identity SET
 namespace_id=?, shard_id=?, database_id=?, tenant_key=?, isolation=?, physical_shard_index=?,
 lifecycle_generation=?, metadata_version=? WHERE singleton=1`,
		identity.NamespaceID, int64(identity.ShardID), string(identity.DatabaseID), tenantKey,
		string(identity.Isolation), physical, identity.LifecycleGeneration, identity.MetadataVersion)
	if err != nil {
		_ = conn.Close()
		_ = db.Close()
		return classifyDriverError("sqlite.restore.rewrite.identity", err)
	}
	rows, _ := result.RowsAffected()
	if rows != 1 {
		_ = conn.Close()
		_ = db.Close()
		return fmt.Errorf("restore identity rewrite affected %d rows", rows)
	}
	if schemaUnitID != "" {
		if _, err := conn.ExecContext(ctx, `UPDATE _tenant_db_schema_state SET schema_unit_id=?, updated_at_unix_ms=? WHERE singleton=1`, string(schemaUnitID), time.Now().UnixMilli()); err != nil {
			_ = conn.Close()
			_ = db.Close()
			return classifyDriverError("sqlite.restore.rewrite.schema", err)
		}
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		_ = conn.Close()
		_ = db.Close()
		return classifyDriverError("sqlite.restore.rewrite.commit", err)
	}
	committed = true
	if err := ValidateMetadata(ctx, conn, &identity); err != nil {
		_ = conn.Close()
		_ = db.Close()
		return err
	}
	if err := conn.Close(); err != nil {
		_ = db.Close()
		return err
	}
	return db.Close()
}

// PublishStagedDatabase atomically publishes a validated self-contained staged
// main database file with hard-link no-overwrite semantics. Existing final bytes
// are never overwritten; callers must explicitly quarantine/move the old file
// set before publication when replacement is intended.
func PublishStagedDatabase(ctx context.Context, stagedPath, finalPath string) error {
	if err := core.ContextError("sqlite.restore.publish", contextOrBackground(ctx).Err()); err != nil {
		return err
	}
	if err := prepareDatabaseDirectories(finalPath); err != nil {
		return err
	}
	if err := fsyncFile(stagedPath); err != nil {
		return err
	}
	if err := os.Link(stagedPath, finalPath); err != nil {
		if os.IsExist(err) {
			return core.NewError(core.ErrorCodeRestoreFailed, "sqlite.restore.publish", "restore destination already exists", false)
		}
		return err
	}
	var cleanupErr error
	for _, path := range []string{stagedPath, stagedPath + "-wal", stagedPath + "-shm"} {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			cleanupErr = errors.Join(cleanupErr, err)
		}
	}
	if err := fsyncDir(filepath.Dir(finalPath)); err != nil {
		return errors.Join(cleanupErr, err)
	}
	if err := fsyncDir(filepath.Dir(stagedPath)); err != nil && !os.IsNotExist(err) {
		cleanupErr = errors.Join(cleanupErr, err)
	}
	return cleanupErr
}

// PurgeClosedFileSet permanently removes a verified-closed .db/-wal/-shm file
// set as one logical operation and fsyncs the containing directory. It must only
// be called after lifecycle fencing and verified close/quiescence evidence.
func PurgeClosedFileSet(storageRoot string, shardID uint32, databaseID core.DatabaseId) ([]string, int64, error) {
	main, err := CanonicalDatabasePath(storageRoot, shardID, databaseID)
	if err != nil {
		return nil, 0, err
	}
	removed := make([]string, 0, 3)
	var bytesRemoved int64
	for _, path := range sidecarPaths(main) {
		st, err := os.Lstat(path)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return removed, bytesRemoved, err
		}
		if st.IsDir() {
			return removed, bytesRemoved, fmt.Errorf("sqlite file-set member %q is a directory", path)
		}
		bytesRemoved += st.Size()
		if err := os.Remove(path); err != nil {
			return removed, bytesRemoved, err
		}
		removed = append(removed, path)
	}
	if err := fsyncDir(filepath.Dir(main)); err != nil && !os.IsNotExist(err) {
		return removed, bytesRemoved, err
	}
	return removed, bytesRemoved, nil
}
