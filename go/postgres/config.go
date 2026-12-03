package postgres

import (
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// ReleaseMode is the PostgreSQL pooled-connection release discipline.
type ReleaseMode string

const (
	ReleaseStrict        ReleaseMode = "strict"
	ReleaseControlled    ReleaseMode = "controlled"
	ReleaseUnsafeNoReset ReleaseMode = "unsafe-no-reset"
)

func (v ReleaseMode) Validate() error {
	switch v {
	case ReleaseStrict, ReleaseControlled, ReleaseUnsafeNoReset:
		return nil
	default:
		return fmt.Errorf("unknown PostgreSQL release mode %q", string(v))
	}
}

// PoolerMode identifies the server-connection multiplexing posture. PgBouncer
// transaction pooling is deliberately explicit because it is valid only for a
// narrow, proven closed tenant API and is never valid for schema reconciliation.
type PoolerMode string

const (
	PoolerDirect      PoolerMode = "direct"
	PoolerSession     PoolerMode = "session"
	PoolerTransaction PoolerMode = "transaction"
)

func (v PoolerMode) Validate() error {
	switch v {
	case PoolerDirect, PoolerSession, PoolerTransaction:
		return nil
	default:
		return fmt.Errorf("unknown PostgreSQL pooler mode %q", string(v))
	}
}

const (
	DefaultMaxConns                        int32 = 4
	DefaultStatementTimeout                      = 15 * time.Second
	DefaultLockTimeout                           = 2 * time.Second
	DefaultIdleInTransactionSessionTimeout       = 10 * time.Second
	DefaultPoolResetTimeout                      = 2 * time.Second
	DefaultConnectTimeout                        = 5 * time.Second
)

// Config is the startup-validated PostgreSQL runtime configuration. URLs are
// role-specific; an empty AdminURL disables optional superuser-only diagnostics
// but never weakens runtime/control/migrator requirements.
type Config struct {
	RuntimeURL                      string
	ControlURL                      string
	MigratorURL                     string
	AdminURL                        string
	Isolation                       core.IsolationMode
	ReleaseMode                     ReleaseMode
	PoolerMode                      PoolerMode
	MigratorPoolerMode              PoolerMode
	RawSQL                          bool
	ClosedProfileProof              bool
	Production                      bool
	ApplicationName                 string
	MaxConns                        int32
	StatementTimeout                time.Duration
	LockTimeout                     time.Duration
	IdleInTransactionSessionTimeout time.Duration
	PoolResetTimeout                time.Duration
	ConnectTimeout                  time.Duration
	Budget                          *ConnectionBudget
	AllowUnsupportedServerVersion   bool
	ApprovedExtensions              []string
	// ControlPlaneBackupRetention is the finite configured retention window for
	// shared control-plane backups/PITR generations. Zero means the deployment
	// has no such tenant-data-bearing backup copy class; a positive value is
	// represented as a time-bound erasure retention exception.
	ControlPlaneBackupRetention time.Duration
	// LogTraceRetention is the finite configured retention window for historical
	// tenant-data-bearing logs/traces. Zero means the runtime is privacy-minimized
	// and has no such copy class; a positive value is represented explicitly.
	LogTraceRetention time.Duration
}

func (c Config) withDefaults() Config {
	if c.Isolation == "" {
		c.Isolation = core.IsolationPostgresQuery
	}
	if c.ReleaseMode == "" {
		c.ReleaseMode = ReleaseStrict
	}
	if c.PoolerMode == "" {
		c.PoolerMode = PoolerDirect
	}
	if c.MigratorPoolerMode == "" {
		c.MigratorPoolerMode = c.PoolerMode
	}
	if c.ApplicationName == "" {
		c.ApplicationName = "tenantdb-go"
	}
	if c.MaxConns == 0 {
		c.MaxConns = DefaultMaxConns
	}
	if c.StatementTimeout == 0 {
		c.StatementTimeout = DefaultStatementTimeout
	}
	if c.LockTimeout == 0 {
		c.LockTimeout = DefaultLockTimeout
	}
	if c.IdleInTransactionSessionTimeout == 0 {
		c.IdleInTransactionSessionTimeout = DefaultIdleInTransactionSessionTimeout
	}
	if c.PoolResetTimeout == 0 {
		c.PoolResetTimeout = DefaultPoolResetTimeout
	}
	if c.ConnectTimeout == 0 {
		c.ConnectTimeout = DefaultConnectTimeout
	}
	return c
}

func validatePostgresURL(name, value string) error {
	if strings.TrimSpace(value) == "" {
		return fmt.Errorf("%s must not be empty", name)
	}
	u, err := url.Parse(value)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		return fmt.Errorf("%s must be a postgres connection URL", name)
	}
	if u.User == nil || u.User.Username() == "" {
		return fmt.Errorf("%s must include a role user", name)
	}
	return nil
}

// Validate implements the fail-closed configuration and pooler compatibility
// matrix. It intentionally returns ordinary validation errors for malformed
// input; startup privilege/server failures are typed engine errors.
func (c Config) Validate() error {
	c = c.withDefaults()
	if c.Isolation != core.IsolationPostgresQuery && c.Isolation != core.IsolationPostgresSchema {
		return fmt.Errorf("isolation must be postgres-query or postgres-schema")
	}
	for name, value := range map[string]string{
		"runtimeURL": c.RuntimeURL, "controlURL": c.ControlURL, "migratorURL": c.MigratorURL,
	} {
		if err := validatePostgresURL(name, value); err != nil {
			return err
		}
	}
	if c.AdminURL != "" {
		if err := validatePostgresURL("adminURL", c.AdminURL); err != nil {
			return err
		}
	}
	if err := c.ReleaseMode.Validate(); err != nil {
		return err
	}
	if err := c.PoolerMode.Validate(); err != nil {
		return err
	}
	if c.MaxConns < 1 || c.MaxConns > 1024 {
		return fmt.Errorf("maxConns must be in [1,1024]")
	}
	for name, value := range map[string]time.Duration{
		"statementTimeout":                c.StatementTimeout,
		"lockTimeout":                     c.LockTimeout,
		"idleInTransactionSessionTimeout": c.IdleInTransactionSessionTimeout,
		"poolResetTimeout":                c.PoolResetTimeout,
		"connectTimeout":                  c.ConnectTimeout,
	} {
		if value <= 0 {
			return fmt.Errorf("%s must be positive", name)
		}
	}
	if c.ControlPlaneBackupRetention < 0 || c.LogTraceRetention < 0 {
		return fmt.Errorf("privacy retention durations must not be negative")
	}
	if c.Production {
		if strings.TrimSpace(c.ApplicationName) == "" {
			return fmt.Errorf("applicationName is required in production profiles")
		}
		if c.Budget == nil {
			return fmt.Errorf("connection budget is required in production profiles")
		}
		if c.ReleaseMode == ReleaseUnsafeNoReset {
			return fmt.Errorf("unsafe-no-reset is forbidden in production profiles")
		}
	}
	if c.ReleaseMode == ReleaseControlled && !c.ClosedProfileProof {
		return fmt.Errorf("controlled release mode requires closed-profile proof")
	}
	// schema-reconciler holds a session-level advisory lock across a run. A
	// transaction pooler may move the next statement to another backend, so this
	// combination is invalid independent of workload closure.
	if err := ValidateMigratorPooler(c.MigratorPoolerMode); err != nil {
		return err
	}
	if c.PoolerMode == PoolerTransaction {
		if c.MigratorPoolerMode == "" {
			return fmt.Errorf("transaction pooling requires an explicit non-transaction migrator pooler mode")
		}
		if c.RawSQL {
			return fmt.Errorf("PgBouncer transaction pooling is unsupported for arbitrary raw SQL")
		}
		if c.ReleaseMode != ReleaseControlled || !c.ClosedProfileProof {
			return fmt.Errorf("PgBouncer transaction pooling requires controlled mode with closed-profile proof")
		}
	}
	return nil
}

// ValidateMigratorPooler is the explicit startup gate required for every
// tenantdb_migrator connection. It is separate because migrations may be run
// in a deployment that otherwise uses a transaction pooler for runtime traffic.
func ValidateMigratorPooler(mode PoolerMode) error {
	if mode == PoolerTransaction {
		return core.NewError(core.ErrorCodeMigrationFailed, "postgres.migrator.config", "tenantdb_migrator must use direct PostgreSQL or session pooling; transaction pooling is forbidden", false)
	}
	return mode.Validate()
}

// PoolerCompatibility describes the required compatibility matrix row.
type PoolerCompatibility struct {
	Mode                  PoolerMode `json:"mode"`
	ArbitrarySQLSupported bool       `json:"arbitrarySqlSupported"`
	TenantAPIAllowed      bool       `json:"tenantApiAllowed"`
	MigratorAllowed       bool       `json:"migratorAllowed"`
	Reason                string     `json:"reason"`
}

// PoolerCompatibilityMatrix is deliberately data, not folklore. Transaction
// pooling is unsupported for arbitrary SQL because transaction-local RLS
// context, search_path, advisory locks and prepared/session state do not follow
// client transactions across backend switching. It is forbidden for migrator at
// every profile because schema-reconciler uses session-level advisory locks.
func PoolerCompatibilityMatrix() map[PoolerMode]PoolerCompatibility {
	return map[PoolerMode]PoolerCompatibility{
		PoolerDirect:      {Mode: PoolerDirect, ArbitrarySQLSupported: true, TenantAPIAllowed: true, MigratorAllowed: true, Reason: "direct server connection preserves all session and transaction semantics"},
		PoolerSession:     {Mode: PoolerSession, ArbitrarySQLSupported: true, TenantAPIAllowed: true, MigratorAllowed: true, Reason: "one server session per client session preserves advisory locks and state"},
		PoolerTransaction: {Mode: PoolerTransaction, ArbitrarySQLSupported: false, TenantAPIAllowed: true, MigratorAllowed: false, Reason: "tenant API only behind controlled closed-profile proof; migrator forbidden because reconciliation uses session advisory locks"},
	}
}
