package postgres

import (
	"context"
	"fmt"
	"math"
	"strconv"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// PoolConnectionDeclaration uses deployment maximums, including autoscaling
// maxima, rather than currently running replicas or averages.
type PoolConnectionDeclaration struct {
	Application          string `json:"application"`
	Pool                 string `json:"pool"`
	Instances            int    `json:"instances"`
	MaxServerConnections int    `json:"maxServerConnections"`
	AutoscalingMaximum   int    `json:"autoscalingMaximum,omitempty"`
	ReserveServerPool    bool   `json:"reserveServerPool,omitempty"`
}

// ConnectionBudget is the versioned fleet arithmetic required by SPEC.md §18.7.
// Every field is a maximum count of PostgreSQL server connections, not client
// pooler connections.
type ConnectionBudget struct {
	Version                   int                         `json:"version"`
	Pools                     []PoolConnectionDeclaration `json:"pools"`
	ReconciliationWorkers     int                         `json:"reconciliationWorkers"`
	ConnectionsPerReconcile   int                         `json:"connectionsPerReconcile"`
	BackgroundJobs            int                         `json:"backgroundJobs"`
	Migrations                int                         `json:"migrations"`
	BackupOperatorConnections int                         `json:"backupOperatorConnections"`
	OtherApplications         int                         `json:"otherApplications"`
	Headroom                  int                         `json:"headroom"`
}

func positiveOrZero(name string, value int) error {
	if value < 0 {
		return fmt.Errorf("%s must not be negative", name)
	}
	return nil
}

func (p PoolConnectionDeclaration) effectiveInstances() int {
	if p.AutoscalingMaximum > p.Instances {
		return p.AutoscalingMaximum
	}
	return p.Instances
}

func (p PoolConnectionDeclaration) serverConnections() (int64, error) {
	if p.Application == "" || p.Pool == "" {
		return 0, fmt.Errorf("pool declaration application and pool must not be empty")
	}
	if p.Instances < 1 || p.AutoscalingMaximum < 0 || p.MaxServerConnections < 1 {
		return 0, fmt.Errorf("pool declaration instances/autoscaling maximum/max connections are invalid")
	}
	product := int64(p.effectiveInstances()) * int64(p.MaxServerConnections)
	if product > math.MaxInt32 {
		return 0, fmt.Errorf("pool declaration %s/%s overflows supported connection arithmetic", p.Application, p.Pool)
	}
	return product, nil
}

// RequiredServerConnections computes the exact left-hand side of the required
// budget inequality, excluding server max_connections/reserved settings.
func (b ConnectionBudget) RequiredServerConnections() (int64, error) {
	if b.Version != 1 {
		return 0, fmt.Errorf("connection budget version must be 1")
	}
	for name, value := range map[string]int{
		"reconciliationWorkers":     b.ReconciliationWorkers,
		"connectionsPerReconcile":   b.ConnectionsPerReconcile,
		"backgroundJobs":            b.BackgroundJobs,
		"migrations":                b.Migrations,
		"backupOperatorConnections": b.BackupOperatorConnections,
		"otherApplications":         b.OtherApplications,
		"headroom":                  b.Headroom,
	} {
		if err := positiveOrZero(name, value); err != nil {
			return 0, err
		}
	}
	if b.ReconciliationWorkers > 0 && b.ConnectionsPerReconcile == 0 {
		return 0, fmt.Errorf("connectionsPerReconcile is required when reconciliation workers are declared")
	}
	total := int64(b.BackgroundJobs + b.Migrations + b.BackupOperatorConnections + b.OtherApplications)
	total += int64(b.ReconciliationWorkers) * int64(b.ConnectionsPerReconcile)
	if len(b.Pools) == 0 {
		return 0, fmt.Errorf("connection budget requires at least one pool declaration")
	}
	for _, pool := range b.Pools {
		part, err := pool.serverConnections()
		if err != nil {
			return 0, err
		}
		total += part
		if total > math.MaxInt32 {
			return 0, fmt.Errorf("connection budget overflows supported connection arithmetic")
		}
	}
	return total, nil
}

// ValidateAgainstServer enforces the SPEC.md §18.7 strict inequality
// required < max_connections-superuser_reserved_connections-headroom.
// Headroom is a reserve on the right-hand side, not a required workload
// connection count on the left-hand side.
func (b ConnectionBudget) ValidateAgainstServer(maxConnections, superuserReserved int) error {
	required, err := b.RequiredServerConnections()
	if err != nil {
		return err
	}
	if maxConnections < 1 || superuserReserved < 0 || superuserReserved >= maxConnections {
		return core.NewError(core.ErrorCodeResourceExhausted, "postgres.budget.validate", "server connection configuration is invalid", false)
	}
	available := int64(maxConnections - superuserReserved - b.Headroom)
	if required >= available {
		return core.NewError(core.ErrorCodeResourceExhausted, "postgres.budget.validate", "declared PostgreSQL topology exceeds the server connection budget", false)
	}
	return nil
}

// ObservedConnectionUtilization is the privacy-safe server-side utilization
// projection exposed through the pinned security-definer control function.
type ObservedConnectionUtilization struct {
	Total         int
	ByUser        map[string]int
	ByApplication map[string]int
	ByState       map[string]int
}

func observePostgresConnectionUtilization(ctx context.Context, pool *rolePool) (ObservedConnectionUtilization, error) {
	out := ObservedConnectionUtilization{ByUser: map[string]int{}, ByApplication: map[string]int{}, ByState: map[string]int{}}
	rows, err := pool.Query(ctx, `SELECT user_name, application_name, state, connection_count FROM tenantdb_control.observed_connection_utilization()`)
	if err != nil {
		return out, classifyPGError("postgres.budget.observe", err)
	}
	defer rows.Close()
	for rows.Next() {
		var user, application, state string
		var count int
		if err := rows.Scan(&user, &application, &state, &count); err != nil {
			return out, err
		}
		out.Total += count
		out.ByUser[user] += count
		out.ByApplication[application] += count
		out.ByState[state] += count
	}
	return out, rows.Err()
}

// ValidateAgainstObserved enforces the declared topology together with measured
// pg_stat_activity utilization. Migration workers are especially important:
// their live server connections must fit inside the reconciliation budget even
// when a deployment under-declares static worker counts.
func (b ConnectionBudget) ValidateAgainstObserved(maxConnections, superuserReserved int, observed ObservedConnectionUtilization) error {
	declaredRequired, err := b.RequiredServerConnections()
	if err != nil {
		return err
	}
	if maxConnections < 1 || superuserReserved < 0 || superuserReserved >= maxConnections {
		return core.NewError(core.ErrorCodeResourceExhausted, "postgres.budget.validate", "server connection configuration is invalid", false)
	}
	declaredReconciliation := int64(b.ReconciliationWorkers) * int64(b.ConnectionsPerReconcile)
	measuredMigration := int64(observed.ByUser["tenantdb_migrator"])
	reconciliation := declaredReconciliation
	if measuredMigration > reconciliation {
		reconciliation = measuredMigration
	}
	required := declaredRequired - declaredReconciliation + reconciliation
	effectiveLimit := int64(maxConnections - superuserReserved - b.Headroom)
	invalid := required >= effectiveLimit ||
		measuredMigration > declaredReconciliation ||
		int64(observed.Total) >= effectiveLimit ||
		int64(observed.Total) > required+int64(b.Headroom)
	if invalid {
		return core.NewError(core.ErrorCodeResourceExhausted, "postgres.budget.validate", "declared or observed PostgreSQL topology exceeds the connection budget", false)
	}
	return nil
}

func postgresServerConnectionLimits(ctx context.Context, pool *rolePool) (int, int, error) {
	var maxText, reservedText string
	if err := pool.QueryRow(ctx, "SHOW max_connections").Scan(&maxText); err != nil {
		return 0, 0, classifyPGError("postgres.budget.limits", err)
	}
	if err := pool.QueryRow(ctx, "SHOW superuser_reserved_connections").Scan(&reservedText); err != nil {
		return 0, 0, classifyPGError("postgres.budget.limits", err)
	}
	maxConnections, err := strconv.Atoi(maxText)
	if err != nil {
		return 0, 0, fmt.Errorf("max_connections is not a strict integer: %w", err)
	}
	reserved, err := strconv.Atoi(reservedText)
	if err != nil {
		return 0, 0, fmt.Errorf("superuser_reserved_connections is not a strict integer: %w", err)
	}
	return maxConnections, reserved, nil
}

func (c *Cluster) validateObservedConnectionBudget(ctx context.Context, pool *rolePool) error {
	if c == nil || c.config.Budget == nil {
		return nil
	}
	maxConnections, reserved, err := postgresServerConnectionLimits(ctx, pool)
	if err != nil {
		return err
	}
	observed, err := observePostgresConnectionUtilization(ctx, pool)
	if err != nil {
		return err
	}
	return c.config.Budget.ValidateAgainstObserved(maxConnections, reserved, observed)
}

// ConnectionBudgetTelemetry is privacy-safe configured/observed utilization.
type ConnectionBudgetTelemetry struct {
	RequiredServerConnections  int64 `json:"requiredServerConnections"`
	MaxConnections             int   `json:"maxConnections"`
	SuperuserReserved          int   `json:"superuserReserved"`
	ObservedServerConnections  int   `json:"observedServerConnections"`
	RuntimePoolMax             int32 `json:"runtimePoolMax"`
	RuntimePoolInUse           int32 `json:"runtimePoolInUse"`
	RuntimePoolIdle            int32 `json:"runtimePoolIdle"`
	MigrationWorkerMeasuredMax int   `json:"migrationWorkerMeasuredMax"`
}

func (c *Cluster) ConnectionBudgetTelemetry(ctx context.Context) (*ConnectionBudgetTelemetry, error) {
	if c == nil || c.runtime == nil {
		return nil, core.NewError(core.ErrorCodeDatabaseClosed, "postgres.budget.telemetry", "PostgreSQL cluster is closed", false)
	}
	var maxText, reservedText string
	var observed int
	if err := c.runtime.pool.QueryRow(ctx, "SHOW max_connections").Scan(&maxText); err != nil {
		return nil, classifyPGError("postgres.budget.telemetry", err)
	}
	if err := c.runtime.pool.QueryRow(ctx, "SHOW superuser_reserved_connections").Scan(&reservedText); err != nil {
		return nil, classifyPGError("postgres.budget.telemetry", err)
	}
	maxConnections, err := strconv.Atoi(maxText)
	if err != nil {
		return nil, err
	}
	reserved, err := strconv.Atoi(reservedText)
	if err != nil {
		return nil, err
	}
	if err := c.runtime.pool.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()").Scan(&observed); err != nil {
		return nil, classifyPGError("postgres.budget.telemetry", err)
	}
	stat := c.runtime.pool.Stat()
	out := &ConnectionBudgetTelemetry{
		MaxConnections: maxConnections, SuperuserReserved: reserved, ObservedServerConnections: observed,
		RuntimePoolMax: stat.MaxConns(), RuntimePoolInUse: stat.AcquiredConns(), RuntimePoolIdle: stat.IdleConns(),
		MigrationWorkerMeasuredMax: int(c.migrationWorkerMeasured.Load()),
	}
	if c.config.Budget != nil {
		required, err := c.config.Budget.RequiredServerConnections()
		if err != nil {
			return nil, err
		}
		out.RequiredServerConnections = required
	}
	return out, nil
}
