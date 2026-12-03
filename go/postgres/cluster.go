package postgres

import (
	"context"
	"fmt"
	"strconv"
	"sync/atomic"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// Cluster owns the role-separated pgxpool instances used by the PostgreSQL
// engine. Raw pools are intentionally unexported; public operations are scoped
// tenant/control APIs rather than driver handles.
type Cluster struct {
	config                  Config
	runtime                 *rolePool
	control                 *rolePool
	migrator                *rolePool
	admin                   *rolePool
	closed                  atomic.Bool
	migrationWorkerMeasured atomic.Int64
}

// OpenCluster validates configuration, opens role-separated pools, validates
// server version/startup parameters, and enforces the declared connection budget.
func OpenCluster(ctx context.Context, config Config) (*Cluster, error) {
	config = config.withDefaults()
	if err := config.Validate(); err != nil {
		return nil, err
	}
	if err := ValidateMigratorPooler(config.MigratorPoolerMode); err != nil {
		return nil, err
	}
	cluster := &Cluster{config: config}
	closeOnError := func(err error) (*Cluster, error) {
		cluster.Close()
		return nil, err
	}
	var err error
	if cluster.runtime, err = newRolePool(ctx, config, "runtime", config.RuntimeURL, config.ReleaseMode); err != nil {
		return nil, err
	}
	if cluster.control, err = newRolePool(ctx, config, "control", config.ControlURL, ReleaseStrict); err != nil {
		return closeOnError(err)
	}
	if cluster.migrator, err = newRolePool(ctx, config, "migrator", config.MigratorURL, ReleaseStrict); err != nil {
		return closeOnError(err)
	}
	if config.AdminURL != "" {
		if cluster.admin, err = newRolePool(ctx, config, "admin", config.AdminURL, ReleaseStrict); err != nil {
			return closeOnError(err)
		}
	}
	for _, pool := range []*rolePool{cluster.runtime, cluster.control, cluster.migrator, cluster.admin} {
		if pool == nil {
			continue
		}
		if err := pool.Ping(ctx); err != nil {
			return closeOnError(classifyPGError("postgres.startup.ping", err))
		}
		if err := validateServerVersion(ctx, pool, config.AllowUnsupportedServerVersion); err != nil {
			return closeOnError(err)
		}
		if err := validateStartupParameters(ctx, pool, config); err != nil {
			return closeOnError(err)
		}
	}
	if config.Budget != nil {
		var maxConnectionsText, reservedText string
		if err := cluster.runtime.pool.QueryRow(ctx, "SHOW max_connections").Scan(&maxConnectionsText); err != nil {
			return closeOnError(classifyPGError("postgres.startup.budget", err))
		}
		if err := cluster.runtime.pool.QueryRow(ctx, "SHOW superuser_reserved_connections").Scan(&reservedText); err != nil {
			return closeOnError(classifyPGError("postgres.startup.budget", err))
		}
		maxConnections, err := strconv.Atoi(maxConnectionsText)
		if err != nil {
			return closeOnError(fmt.Errorf("max_connections is not a strict integer: %w", err))
		}
		reserved, err := strconv.Atoi(reservedText)
		if err != nil {
			return closeOnError(fmt.Errorf("superuser_reserved_connections is not a strict integer: %w", err))
		}
		if err := config.Budget.ValidateAgainstServer(maxConnections, reserved); err != nil {
			return closeOnError(err)
		}
	}
	return cluster, nil
}

func (c *Cluster) observeMigrationWorkerConnections() {
	if c == nil || c.control == nil || c.migrator == nil {
		return
	}
	n := int64(c.control.pool.Stat().AcquiredConns() + c.migrator.pool.Stat().AcquiredConns())
	for {
		old := c.migrationWorkerMeasured.Load()
		if n <= old || c.migrationWorkerMeasured.CompareAndSwap(old, n) {
			return
		}
	}
}

// Close is idempotent and closes all role-separated pools. PostgreSQL server
// backends owned by this process are therefore closed without touching any
// other database cluster/container.
func (c *Cluster) Close() error {
	if c == nil || c.closed.Swap(true) {
		return nil
	}
	for _, pool := range []*rolePool{c.runtime, c.control, c.migrator, c.admin} {
		if pool != nil {
			pool.Close()
		}
	}
	return nil
}

func (c *Cluster) validateOpen(op string) error {
	if c == nil || c.closed.Load() {
		return core.NewError(core.ErrorCodeDatabaseClosed, op, "PostgreSQL cluster is closed", false)
	}
	return nil
}

func (c *Cluster) MetricsSnapshot() map[string]PoolMetricsSnapshot {
	out := map[string]PoolMetricsSnapshot{}
	for name, pool := range map[string]*rolePool{"runtime": c.runtime, "control": c.control, "migrator": c.migrator, "admin": c.admin} {
		if pool != nil {
			out[name] = pool.metrics.Snapshot()
		}
	}
	return out
}
