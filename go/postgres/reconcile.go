package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	sr "github.com/EpicQuest-Studios/schema-reconciler/go/core"
	"github.com/EpicQuest-Studios/schema-reconciler/go/core/spi"
	srpostgres "github.com/EpicQuest-Studios/schema-reconciler/go/postgresql"
	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/jackc/pgx/v5/stdlib"
)

// SchemaReconcileRequest is one versioned desired-state convergence request.
type SchemaReconcileRequest struct {
	SchemaUnitID                  core.SchemaUnitId
	Scope                         core.SchemaUnitScope
	SchemaName                    string
	DesiredSQL                    string
	TargetSchemaVersion           int64
	MinimumToleratedSchemaVersion int64
	Inventory                     *core.TenantDataInventory
	LockTimeout                   time.Duration
	StatementTimeout              time.Duration
}

type schemaUnitRow struct {
	SchemaUnitID            string
	Scope                   string
	SchemaName              string
	TargetVersion           int64
	AppliedVersion          *int64
	MinimumToleratedVersion int64
	Status                  string
	SchemaFingerprint       *string
	ClaimedBy               *string
	ClaimToken              *string
	ClaimExpiresAt          *time.Time
	LeaseRenewedAt          *time.Time
	Attempts                int
	LastError               *string
	UpdatedAt               time.Time
}

type SchemaReconcileResult struct {
	Outcome           string                 `json:"outcome"`
	Skipped           bool                   `json:"skipped"`
	AppliedChanges    int                    `json:"appliedChanges"`
	ReportedChanges   int                    `json:"reportedChanges"`
	DifferenceCount   int                    `json:"differenceCount"`
	SchemaFingerprint core.SchemaFingerprint `json:"schemaFingerprint"`
}

func desiredSQLFingerprint(desiredSQL string) core.SchemaFingerprint {
	sum := sha256.Sum256([]byte(strings.TrimSpace(desiredSQL)))
	return core.SchemaFingerprint(hex.EncodeToString(sum[:]))
}

func validateSchemaReconcileRequest(req SchemaReconcileRequest) error {
	if req.SchemaUnitID == "" || strings.TrimSpace(req.DesiredSQL) == "" {
		return fmt.Errorf("schema unit and desired SQL must not be empty")
	}
	if req.Scope != core.SchemaUnitScopePostgresQueryShared && req.Scope != core.SchemaUnitScopePostgresSchema {
		return fmt.Errorf("scope must be postgres-query-shared or postgres-schema")
	}
	if req.SchemaName == "" {
		return fmt.Errorf("schema name must not be empty")
	}
	if req.Scope == core.SchemaUnitScopePostgresSchema {
		if err := ValidateSchemaName(req.SchemaName); err != nil {
			return err
		}
		expected := core.SchemaUnitId("postgres-schema/" + req.SchemaName)
		if req.SchemaUnitID != expected {
			return fmt.Errorf("postgres-schema schema unit must be %q", expected)
		}
	} else if !strings.HasPrefix(string(req.SchemaUnitID), "postgres-query/") {
		return fmt.Errorf("postgres-query schema unit must be postgres-query/<clusterDatabaseRef>")
	}
	if req.TargetSchemaVersion < 1 || req.MinimumToleratedSchemaVersion < 0 || req.MinimumToleratedSchemaVersion > req.TargetSchemaVersion {
		return fmt.Errorf("invalid schema version bounds")
	}
	return nil
}

type nonClosingPostgresReconcileConn struct{ spi.Conn }

func (c nonClosingPostgresReconcileConn) Close() error {
	return c.Conn.Rollback(context.Background())
}

type pinnedPostgresReconcileDB struct {
	conn spi.Conn
	used atomic.Bool
}

func (d *pinnedPostgresReconcileDB) Conn(ctx context.Context) (spi.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !d.used.CompareAndSwap(false, true) {
		return nil, errors.New("schema reconciliation requested more than one pinned connection")
	}
	return d.conn, nil
}

type postgresReconcilerExecution struct {
	Outcome           string
	AppliedChanges    int
	ReportedChanges   int
	DifferenceCount   int
	SchemaFingerprint core.SchemaFingerprint
}

// executePostgresReconciler bridges exactly one pinned migrator connection to
// schema-reconciler through database/sql only at this certified SPI boundary.
// SET ROLE is migration-controlled owner DDL; strict pool reset destroys any
// residual session state before reuse.
func executePostgresReconciler(ctx context.Context, cluster *Cluster, namespace, desiredSQL string, lockTimeout, statementTimeout time.Duration) (*postgresReconcilerExecution, error) {
	op := "postgres.schema.reconciler"
	if lockTimeout <= 0 {
		lockTimeout = cluster.config.LockTimeout
	}
	if statementTimeout <= 0 {
		statementTimeout = cluster.config.StatementTimeout
	}
	db := stdlib.OpenDBFromPool(cluster.migrator.pool)
	db.SetMaxOpenConns(1)
	defer db.Close()
	sqlConn, err := db.Conn(ctx)
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	defer sqlConn.Close()
	if _, err := sqlConn.ExecContext(ctx, "SET ROLE tenantdb_owner"); err != nil {
		return nil, classifyPGError(op, err)
	}
	quotedNamespace, err := QuoteIdentifier(namespace)
	if err != nil {
		return nil, err
	}
	if _, err := sqlConn.ExecContext(ctx, "SET search_path = pg_catalog, "+quotedNamespace); err != nil {
		return nil, classifyPGError(op, err)
	}
	resetRole := true
	defer func() {
		if resetRole {
			resetCtx, cancel := context.WithTimeout(context.Background(), time.Second)
			_, _ = sqlConn.ExecContext(resetCtx, "RESET ROLE")
			cancel()
		}
	}()
	pinnedConn := nonClosingPostgresReconcileConn{Conn: spi.NewConn(sqlConn, srpostgres.MetadataProbe)}
	builder := sr.NewBuilder().
		DataSource(&pinnedPostgresReconcileDB{conn: pinnedConn}).
		Namespace(namespace).
		DesiredState(sr.DesiredStateOfScript(desiredSQL)).
		Dialect(srpostgres.Dialect{}).
		Policy(sr.DefaultPolicy()).
		LockTimeout(lockTimeout).
		StatementTimeout(statementTimeout)
	reconciler, err := builder.Build()
	if err != nil {
		return nil, core.WrapError(core.ErrorCodeMigrationFailed, op, "schema reconciler configuration failed", false, err)
	}
	report, err := reconciler.Reconcile(ctx)
	if err != nil {
		return nil, core.WrapError(core.ErrorCodeMigrationFailed, op, "schema reconciliation failed", true, err)
	}
	fingerprint := desiredSQLFingerprint(desiredSQL)
	differences := 0
	if report.Plan != nil {
		differences = len(report.Plan.Differences)
		if report.Plan.DesiredFingerprint != "" {
			candidate := core.SchemaFingerprint(report.Plan.DesiredFingerprint)
			if candidate.Validate() == nil {
				fingerprint = candidate
			}
		}
	}
	return &postgresReconcilerExecution{
		Outcome: report.Outcome.String(), AppliedChanges: len(report.Applied), ReportedChanges: len(report.Reported),
		DifferenceCount: differences, SchemaFingerprint: fingerprint,
	}, nil
}

// UpsertSchemaUnit registers desired state independently of execution. The
// unified state row is keyed only by schema_unit_id for both QUERY singleton
// and per-tenant SCHEMA units.
func (cp *ControlPlane) UpsertSchemaUnit(ctx context.Context, req SchemaReconcileRequest) error {
	op := "postgres.schema-unit.upsert"
	if err := cp.cluster.validateOpen(op); err != nil {
		return err
	}
	if err := validateSchemaReconcileRequest(req); err != nil {
		return err
	}
	tx, err := cp.cluster.control.pool.Begin(ctx)
	if err != nil {
		return classifyPGError(op, err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(context.Background())
		}
	}()
	if _, err := tx.Exec(ctx, `INSERT INTO tenantdb_control.tenant_schema_state(
		schema_unit_id, scope, schema_name, target_version, minimum_tolerated_version, status)
		VALUES($1,$2,$3,$4,$5,'pending')
		ON CONFLICT (schema_unit_id) DO UPDATE SET
			scope = EXCLUDED.scope,
			schema_name = EXCLUDED.schema_name,
			target_version = EXCLUDED.target_version,
			minimum_tolerated_version = EXCLUDED.minimum_tolerated_version,
			status = CASE WHEN tenantdb_control.tenant_schema_state.applied_version IS NOT NULL
				AND tenantdb_control.tenant_schema_state.applied_version >= EXCLUDED.target_version
				THEN 'current' ELSE 'pending' END,
			updated_at = now()`,
		string(req.SchemaUnitID), string(req.Scope), req.SchemaName, req.TargetSchemaVersion, req.MinimumToleratedSchemaVersion); err != nil {
		return classifyPGError(op, err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO tenantdb_control.schema_migration_catalog(schema_unit_id, desired_sql)
		VALUES($1,$2)
		ON CONFLICT (schema_unit_id) DO UPDATE SET desired_sql = EXCLUDED.desired_sql, updated_at = now()`,
		string(req.SchemaUnitID), req.DesiredSQL); err != nil {
		return classifyPGError(op, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return classifyPGError(op, err)
	}
	committed = true
	return nil
}

func (cp *ControlPlane) schemaUnitRow(ctx context.Context, unit core.SchemaUnitId) (*schemaUnitRow, error) {
	row := &schemaUnitRow{}
	err := cp.cluster.control.pool.QueryRow(ctx, `SELECT schema_unit_id, scope, schema_name, target_version, applied_version,
		minimum_tolerated_version, status, schema_fingerprint, claimed_by, claim_token, claim_expires_at, lease_renewed_at,
		attempts, last_error, updated_at
		FROM tenantdb_control.tenant_schema_state WHERE schema_unit_id = $1`, string(unit)).Scan(
		&row.SchemaUnitID, &row.Scope, &row.SchemaName, &row.TargetVersion, &row.AppliedVersion, &row.MinimumToleratedVersion,
		&row.Status, &row.SchemaFingerprint, &row.ClaimedBy, &row.ClaimToken, &row.ClaimExpiresAt, &row.LeaseRenewedAt,
		&row.Attempts, &row.LastError, &row.UpdatedAt)
	if err != nil {
		return nil, err
	}
	return row, nil
}

// ReconcileSchemaUnit synchronously converges one registered unit. This is the
// initial-provisioning path; routine fleet convergence uses the claiming
// scheduler so application instances do not stampede DDL at boot.
func (cp *ControlPlane) ReconcileSchemaUnit(ctx context.Context, req SchemaReconcileRequest) (*SchemaReconcileResult, error) {
	op := "postgres.schema-unit.reconcile"
	if err := cp.cluster.validateOpen(op); err != nil {
		return nil, err
	}
	if err := ValidateMigratorPooler(cp.cluster.config.MigratorPoolerMode); err != nil {
		return nil, err
	}
	if err := validateSchemaReconcileRequest(req); err != nil {
		return nil, err
	}
	if err := cp.UpsertSchemaUnit(ctx, req); err != nil {
		return nil, err
	}
	prior, err := cp.schemaUnitRow(ctx, req.SchemaUnitID)
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	fingerprint := desiredSQLFingerprint(req.DesiredSQL)
	if prior.AppliedVersion != nil && *prior.AppliedVersion >= req.TargetSchemaVersion && prior.Status == "current" {
		return &SchemaReconcileResult{Outcome: "SKIPPED", Skipped: true, SchemaFingerprint: fingerprint}, nil
	}
	if _, err := cp.cluster.control.pool.Exec(ctx, `UPDATE tenantdb_control.tenant_schema_state
		SET status = 'reconciling', updated_at = now(), last_error = NULL WHERE schema_unit_id = $1`, string(req.SchemaUnitID)); err != nil {
		return nil, classifyPGError(op, err)
	}
	execution, reconcileErr := executePostgresReconciler(ctx, cp.cluster, req.SchemaName, req.DesiredSQL, req.LockTimeout, req.StatementTimeout)
	if reconcileErr == nil && req.Inventory != nil && req.Scope == core.SchemaUnitScopePostgresQueryShared {
		if err := cp.enforceQueryTableSecurity(ctx, *req.Inventory); err != nil {
			reconcileErr = err
		} else if _, err := cp.VerifyRLS(ctx, *req.Inventory); err != nil {
			reconcileErr = err
		}
	}
	if reconcileErr != nil {
		_, _ = cp.cluster.control.pool.Exec(context.Background(), `UPDATE tenantdb_control.tenant_schema_state
			SET status = 'failed-retryable', attempts = attempts + 1, last_error = 'MIGRATION_FAILED', claim_expires_at = now() + interval '1 second', updated_at = now()
			WHERE schema_unit_id = $1`, string(req.SchemaUnitID))
		return nil, core.WrapError(core.ErrorCodeMigrationFailed, op, "schema unit reconciliation failed", true, reconcileErr)
	}
	if execution.SchemaFingerprint != "" {
		fingerprint = execution.SchemaFingerprint
	}
	if _, err := cp.cluster.control.pool.Exec(ctx, `UPDATE tenantdb_control.tenant_schema_state
		SET status = 'current', applied_version = $2, schema_fingerprint = $3, claimed_by = NULL, claim_token = NULL,
			claim_expires_at = NULL, lease_renewed_at = NULL, last_error = NULL, updated_at = now()
		WHERE schema_unit_id = $1`, string(req.SchemaUnitID), req.TargetSchemaVersion, string(fingerprint)); err != nil {
		return nil, classifyPGError(op, err)
	}
	return &SchemaReconcileResult{
		Outcome: execution.Outcome, AppliedChanges: execution.AppliedChanges, ReportedChanges: execution.ReportedChanges,
		DifferenceCount: execution.DifferenceCount, SchemaFingerprint: fingerprint,
	}, nil
}
