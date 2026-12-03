package postgres

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PoolMetrics are process-local, privacy-safe counters. They deliberately use
// no tenant identity labels; tenant correlation belongs in pseudonymous audit
// events, never metrics dimensions.
type PoolMetrics struct {
	ResetCount              atomic.Int64
	ResetErrorCount         atomic.Int64
	ResetDurationNanos      atomic.Int64
	DirtyDestroyedCount     atomic.Int64
	ControlledFailureCount  atomic.Int64
	TenantContextFailures   atomic.Int64
	LifecycleGuardFailures  atomic.Int64
	RLSVerificationFailures atomic.Int64
	SearchPathFailures      atomic.Int64
	AdvisoryLockTimeouts    atomic.Int64
}

type PoolMetricsSnapshot struct {
	ResetCount              int64 `json:"resetCount"`
	ResetErrorCount         int64 `json:"resetErrorCount"`
	ResetDurationNanos      int64 `json:"resetDurationNanos"`
	DirtyDestroyedCount     int64 `json:"dirtyDestroyedCount"`
	ControlledFailureCount  int64 `json:"controlledFailureCount"`
	TenantContextFailures   int64 `json:"tenantContextFailures"`
	LifecycleGuardFailures  int64 `json:"lifecycleGuardFailures"`
	RLSVerificationFailures int64 `json:"rlsVerificationFailures"`
	SearchPathFailures      int64 `json:"searchPathFailures"`
	AdvisoryLockTimeouts    int64 `json:"advisoryLockTimeouts"`
}

func (m *PoolMetrics) Snapshot() PoolMetricsSnapshot {
	if m == nil {
		return PoolMetricsSnapshot{}
	}
	return PoolMetricsSnapshot{
		ResetCount: m.ResetCount.Load(), ResetErrorCount: m.ResetErrorCount.Load(), ResetDurationNanos: m.ResetDurationNanos.Load(),
		DirtyDestroyedCount: m.DirtyDestroyedCount.Load(), ControlledFailureCount: m.ControlledFailureCount.Load(),
		TenantContextFailures: m.TenantContextFailures.Load(), LifecycleGuardFailures: m.LifecycleGuardFailures.Load(),
		RLSVerificationFailures: m.RLSVerificationFailures.Load(), SearchPathFailures: m.SearchPathFailures.Load(),
		AdvisoryLockTimeouts: m.AdvisoryLockTimeouts.Load(),
	}
}

type rolePool struct {
	pool               *pgxpool.Pool
	metrics            *PoolMetrics
	releaseMode        ReleaseMode
	expectedSearchPath string
	role               string
}

func (p *rolePool) Close() {
	if p != nil && p.pool != nil {
		p.pool.Close()
	}
}

func (p *rolePool) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return p.pool.QueryRow(ctx, sql, args...)
}

func (p *rolePool) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	return p.pool.Query(ctx, sql, args...)
}

func (p *rolePool) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	return p.pool.Exec(ctx, sql, args...)
}

func (p *rolePool) Acquire(ctx context.Context) (*pgxpool.Conn, error) {
	return p.pool.Acquire(ctx)
}

func (p *rolePool) Ping(ctx context.Context) error {
	return p.pool.Ping(ctx)
}

func (p *rolePool) Stat() *pgxpool.Stat {
	return p.pool.Stat()
}

func millisecondsPostgresSetting(d time.Duration) string {
	return strconv.FormatInt(d.Milliseconds(), 10)
}

func configurePoolRuntime(cfg *pgxpool.Config, c Config, role string, maxConns int32) {
	cfg.MaxConns = maxConns
	cfg.ConnConfig.ConnectTimeout = c.ConnectTimeout
	runtimeConfig := cfg.ConnConfig.RuntimeParams
	if runtimeConfig == nil {
		runtimeConfig = map[string]string{}
		cfg.ConnConfig.RuntimeParams = runtimeConfig
	}
	runtimeConfig["application_name"] = c.ApplicationName + "-" + role
	runtimeConfig["statement_timeout"] = millisecondsPostgresSetting(c.StatementTimeout)
	runtimeConfig["lock_timeout"] = millisecondsPostgresSetting(c.LockTimeout)
	runtimeConfig["idle_in_transaction_session_timeout"] = millisecondsPostgresSetting(c.IdleInTransactionSessionTimeout)
	runtimeConfig["TimeZone"] = "UTC"
	searchPath := "pg_catalog, public"
	if role == "runtime" && c.Isolation == core.IsolationPostgresSchema {
		searchPath = "pg_catalog"
	}
	runtimeConfig["search_path"] = searchPath
}

func validateControlledConnection(ctx context.Context, conn *pgx.Conn, expectedSearchPath string) error {
	var tenantSetting *string
	var searchPath, currentUser, sessionUser string
	var tempSchema int64
	var prepared, cursors, listening, sessionAdvisory int64
	err := conn.QueryRow(ctx, `SELECT
		current_setting('tenantdb.tenant_key', true),
		current_setting('search_path'),
		current_user,
		session_user,
		pg_my_temp_schema(),
		(SELECT count(*) FROM pg_prepared_statements),
		(SELECT count(*) FROM pg_cursors),
		(SELECT count(*) FROM pg_listening_channels()),
		(SELECT count(*) FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'advisory' AND granted)
	`).Scan(&tenantSetting, &searchPath, &currentUser, &sessionUser, &tempSchema, &prepared, &cursors, &listening, &sessionAdvisory)
	if err != nil {
		return err
	}
	if tenantSetting != nil && *tenantSetting != "" {
		return fmt.Errorf("tenant context survived transaction release")
	}
	if searchPath != expectedSearchPath {
		return fmt.Errorf("search_path invariant mismatch")
	}
	if currentUser != sessionUser {
		return fmt.Errorf("role/session authorization contamination")
	}
	if tempSchema != 0 {
		return fmt.Errorf("temporary schema contains session objects")
	}
	if prepared != 0 || cursors != 0 || listening != 0 || sessionAdvisory != 0 {
		return fmt.Errorf("prepared/cursor/listen/advisory session contamination")
	}
	return nil
}

func newRolePool(ctx context.Context, c Config, role, connURL string, release ReleaseMode) (*rolePool, error) {
	poolConfig, err := pgxpool.ParseConfig(connURL)
	if err != nil {
		return nil, fmt.Errorf("parse %s PostgreSQL URL: %w", role, err)
	}
	configurePoolRuntime(poolConfig, c, role, c.MaxConns)
	// Persistent client-side prepared statement reuse is disabled by default.
	// This is mandatory for postgres-schema because identical SQL can resolve to
	// different objects after a transaction-local search_path switch.
	poolConfig.ConnConfig.StatementCacheCapacity = 0
	poolConfig.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeExec
	metrics := &PoolMetrics{}
	expectedSearchPath := poolConfig.ConnConfig.RuntimeParams["search_path"]
	poolConfig.AfterRelease = func(conn *pgx.Conn) bool {
		started := time.Now()
		resetCtx, cancel := context.WithTimeout(context.Background(), c.PoolResetTimeout)
		defer cancel()
		switch release {
		case ReleaseUnsafeNoReset:
			return true
		case ReleaseControlled:
			if err := validateControlledConnection(resetCtx, conn, expectedSearchPath); err != nil {
				metrics.ControlledFailureCount.Add(1)
				metrics.DirtyDestroyedCount.Add(1)
				return false
			}
			metrics.ResetCount.Add(1)
			metrics.ResetDurationNanos.Add(time.Since(started).Nanoseconds())
			return true
		default:
			if _, err := conn.Exec(resetCtx, "DISCARD ALL"); err != nil {
				metrics.ResetErrorCount.Add(1)
				metrics.DirtyDestroyedCount.Add(1)
				return false
			}
			metrics.ResetCount.Add(1)
			metrics.ResetDurationNanos.Add(time.Since(started).Nanoseconds())
			return true
		}
	}
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return nil, fmt.Errorf("create %s PostgreSQL pool: %w", role, err)
	}
	return &rolePool{pool: pool, metrics: metrics, releaseMode: release, expectedSearchPath: expectedSearchPath, role: role}, nil
}

func validateStartupParameters(ctx context.Context, p *rolePool, c Config) error {
	settings := []string{"statement_timeout", "lock_timeout", "idle_in_transaction_session_timeout", "application_name", "search_path"}
	for _, setting := range settings {
		var value string
		if err := p.pool.QueryRow(ctx, "SELECT current_setting($1, true)", setting).Scan(&value); err != nil {
			return classifyPGError("postgres.startup.parameters", err)
		}
		if value == "" || (setting != "application_name" && setting != "search_path" && value == "0") {
			return core.NewError(core.ErrorCodeProvisioningFailed, "postgres.startup.parameters", "required PostgreSQL startup parameter is absent or zero", false)
		}
	}
	var appName string
	if err := p.pool.QueryRow(ctx, "SELECT current_setting('application_name', true)").Scan(&appName); err != nil {
		return classifyPGError("postgres.startup.parameters", err)
	}
	expected := c.ApplicationName + "-" + p.role
	if appName != expected {
		return core.NewError(core.ErrorCodeProvisioningFailed, "postgres.startup.parameters", "PostgreSQL application_name startup validation failed", false)
	}
	return nil
}

func validateServerVersion(ctx context.Context, p *rolePool, allowUnsupported bool) error {
	var versionText string
	if err := p.pool.QueryRow(ctx, "SELECT version()").Scan(&versionText); err != nil {
		return classifyPGError("postgres.startup.version", err)
	}
	var major int
	if _, err := fmt.Sscanf(versionText, "PostgreSQL %d.", &major); err != nil {
		return core.NewError(core.ErrorCodeProvisioningFailed, "postgres.startup.version", "server is not PostgreSQL", false)
	}
	if major != 18 && !allowUnsupported {
		return core.NewError(core.ErrorCodeProvisioningFailed, "postgres.startup.version", "PostgreSQL 18 is the certified Phase 3 conformance target", false)
	}
	return nil
}

func sqlState(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

func classifyPGError(op string, err error) error {
	if err == nil {
		return nil
	}
	var typed *core.Error
	if errors.As(err, &typed) {
		return err
	}
	if ctxErr := core.ContextError(op, err); ctxErr != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		return ctxErr
	}
	state := sqlState(err)
	details := core.JSONObject{}
	if state != "" {
		details["sqlState"] = state
	}
	switch state {
	case "55P03":
		return core.NewError(core.ErrorCodeDatabaseBusy, op, "PostgreSQL lock wait timed out", true).WithDetails(details)
	case "40001", "40P01":
		return core.NewError(core.ErrorCodeDatabaseBusy, op, "PostgreSQL transaction serialization conflict", true).WithDetails(details)
	case "42501":
		return core.NewError(core.ErrorCodeTenantUnauthorized, op, "PostgreSQL privilege check failed", false).WithDetails(details)
	case "25006":
		return core.NewError(core.ErrorCodeTenantUnauthorized, op, "PostgreSQL read-only transaction rejected a write", false).WithDetails(details)
	default:
		return core.WrapError(core.ErrorCodeDatabaseBusy, op, "PostgreSQL operation failed", true, err)
	}
}
