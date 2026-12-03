package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	moderncsqlite "modernc.org/sqlite"
)

// DriverName is the database/sql driver registered by modernc.org/sqlite.
const DriverName = "sqlite"

func sqliteURI(path string) string {
	return (&url.URL{Scheme: "file", Path: path}).String()
}

func openSQLDB(path string, cfg Config) (*sql.DB, error) {
	db, err := sql.Open(DriverName, sqliteURI(path))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)
	db.SetConnMaxIdleTime(0)
	return db, nil
}

func queryInt64(ctx context.Context, conn *sql.Conn, query string) (int64, error) {
	var value int64
	err := conn.QueryRowContext(ctx, query).Scan(&value)
	return value, err
}

func execPragma(ctx context.Context, conn *sql.Conn, pragma string) error {
	_, err := conn.ExecContext(ctx, pragma)
	return err
}

// applyRequiredPragmas applies and verifies the pinned per-connection profile.
// initialize permits assignment of application_id/user_version on a newly
// created tenant-db file; serving opens only verify them.
func applyRequiredPragmas(ctx context.Context, conn *sql.Conn, cfg Config, initialize bool) error {
	// page_size and encoding are effective only before the first database write;
	// applying them here is required for new files and harmless for existing ones.
	if err := execPragma(ctx, conn, "PRAGMA page_size = 4096"); err != nil {
		return err
	}
	if err := execPragma(ctx, conn, "PRAGMA encoding = 'UTF-8'"); err != nil {
		return err
	}
	var journalMode string
	if err := conn.QueryRowContext(ctx, "PRAGMA journal_mode = WAL").Scan(&journalMode); err != nil {
		return err
	}
	if !strings.EqualFold(journalMode, "wal") {
		return fmt.Errorf("journal_mode verification failed: got %q", journalMode)
	}
	if err := execPragma(ctx, conn, "PRAGMA synchronous = FULL"); err != nil {
		return err
	}
	synchronous, err := queryInt64(ctx, conn, "PRAGMA synchronous")
	if err != nil {
		return err
	}
	if synchronous != 2 {
		return fmt.Errorf("synchronous verification failed: got %d", synchronous)
	}
	if err := execPragma(ctx, conn, "PRAGMA foreign_keys = ON"); err != nil {
		return err
	}
	foreignKeys, err := queryInt64(ctx, conn, "PRAGMA foreign_keys")
	if err != nil {
		return err
	}
	if foreignKeys != 1 {
		return fmt.Errorf("foreign_keys verification failed: got %d", foreignKeys)
	}
	busyMS := cfg.BusyTimeout.Milliseconds()
	if busyMS < 0 {
		busyMS = 0
	}
	if busyMS > 2147483647 {
		busyMS = 2147483647
	}
	if err := execPragma(ctx, conn, fmt.Sprintf("PRAGMA busy_timeout = %d", busyMS)); err != nil {
		return err
	}
	if err := execPragma(ctx, conn, fmt.Sprintf("PRAGMA journal_size_limit = %d", cfg.JournalSizeLimit)); err != nil {
		return err
	}
	if err := execPragma(ctx, conn, fmt.Sprintf("PRAGMA cache_size = %d", cfg.CacheSize)); err != nil {
		return err
	}
	if err := execPragma(ctx, conn, "PRAGMA mmap_size = 0"); err != nil {
		return err
	}
	if err := execPragma(ctx, conn, fmt.Sprintf("PRAGMA wal_autocheckpoint = %d", cfg.WALAutoCheckpoint)); err != nil {
		return err
	}
	applicationID, err := queryInt64(ctx, conn, "PRAGMA application_id")
	if err != nil {
		return err
	}
	userVersion, err := queryInt64(ctx, conn, "PRAGMA user_version")
	if err != nil {
		return err
	}
	if initialize {
		if applicationID != 0 && applicationID != TenantDBApplicationID {
			return fmt.Errorf("foreign sqlite application_id %d", applicationID)
		}
		if userVersion != 0 && userVersion != TenantDBMetadataVersion {
			return fmt.Errorf("unsupported tenant-db metadata user_version %d", userVersion)
		}
		if applicationID == 0 {
			if err := execPragma(ctx, conn, fmt.Sprintf("PRAGMA application_id = %d", TenantDBApplicationID)); err != nil {
				return err
			}
		}
		if userVersion == 0 {
			if err := execPragma(ctx, conn, fmt.Sprintf("PRAGMA user_version = %d", TenantDBMetadataVersion)); err != nil {
				return err
			}
		}
		applicationID, err = queryInt64(ctx, conn, "PRAGMA application_id")
		if err != nil {
			return err
		}
		userVersion, err = queryInt64(ctx, conn, "PRAGMA user_version")
		if err != nil {
			return err
		}
	}
	if applicationID != TenantDBApplicationID {
		return fmt.Errorf("foreign sqlite application_id %d", applicationID)
	}
	if userVersion != TenantDBMetadataVersion {
		return fmt.Errorf("unsupported tenant-db metadata user_version %d", userVersion)
	}
	return nil
}

func sqliteErrCode(err error) (int, bool) {
	var sqliteErr *moderncsqlite.Error
	if errors.As(err, &sqliteErr) {
		return sqliteErr.Code(), true
	}
	return 0, false
}

// classifyDriverError maps the small stable backend-error set required by the
// tenant-db contract. Unknown SQL constraint/application errors deliberately
// retain their original cause rather than being relabelled as corruption.
func classifyDriverError(op string, err error) error {
	if err == nil {
		return nil
	}
	if mapped := core.ContextError(op, err); mapped != err {
		return mapped
	}
	if code, ok := sqliteErrCode(err); ok {
		primary := code & 0xff
		backend := core.ErrorBackendSQLite
		switch primary {
		case 5, 6: // SQLITE_BUSY, SQLITE_LOCKED
			return core.WrapError(core.ErrorCodeDatabaseBusy, op, "sqlite database is busy or locked", true, err).WithBackend(backend)
		case 9: // SQLITE_INTERRUPT
			return core.WrapError(core.ErrorCodeCancelled, op, "sqlite operation interrupted", false, err).WithBackend(backend)
		case 11, 26: // SQLITE_CORRUPT, SQLITE_NOTADB
			return core.WrapError(core.ErrorCodeDatabaseCorrupt, op, "sqlite database image is corrupt or foreign", false, err).WithBackend(backend)
		case 13, 7: // SQLITE_FULL, SQLITE_NOMEM
			return core.WrapError(core.ErrorCodeResourceExhausted, op, "sqlite storage or memory resource is exhausted", false, err).WithBackend(backend)
		default:
			return core.WrapError(core.ErrorCodeMigrationFailed, op, "sqlite operation failed", false, err).WithBackend(backend)
		}
	}
	return err
}

func contextOrBackground(ctx context.Context) context.Context {
	if ctx != nil {
		return ctx
	}
	return context.Background()
}

func unixMillisNow() int64 { return time.Now().UnixMilli() }
