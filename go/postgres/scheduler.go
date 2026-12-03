package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

type SchemaSchedulerConfig struct {
	WorkerID              string
	LeaseDuration         time.Duration
	MaximumRunTime        time.Duration
	RetryBackoff          time.Duration
	PermitCount           int
	InventoryBySchemaUnit map[core.SchemaUnitId]core.TenantDataInventory
	MaxAttempts           int
}

type SchemaScheduler struct {
	control *ControlPlane
	cfg     SchemaSchedulerConfig
}

func (cp *ControlPlane) NewSchemaScheduler(cfg SchemaSchedulerConfig) (*SchemaScheduler, error) {
	if cfg.WorkerID == "" {
		return nil, fmt.Errorf("schema scheduler worker ID must not be empty")
	}
	if cfg.LeaseDuration <= 0 {
		cfg.LeaseDuration = 10 * time.Second
	}
	if cfg.MaximumRunTime <= 0 {
		cfg.MaximumRunTime = time.Minute
	}
	if cfg.RetryBackoff <= 0 {
		cfg.RetryBackoff = time.Second
	}
	if cfg.PermitCount == 0 {
		cfg.PermitCount = 2
	}
	if cfg.PermitCount < 1 || cfg.PermitCount > 8 {
		return nil, fmt.Errorf("schema scheduler permit count must be in [1,8]")
	}
	if cfg.MaxAttempts == 0 {
		cfg.MaxAttempts = 5
	}
	if cfg.MaxAttempts < 1 || cfg.MaxAttempts > 100 {
		return nil, fmt.Errorf("schema scheduler max attempts must be in [1,100]")
	}
	return &SchemaScheduler{control: cp, cfg: cfg}, nil
}

func (s *SchemaScheduler) acquirePermit(ctx context.Context) (string, int, error) {
	op := "postgres.scheduler.permit"
	token, err := core.NewUUIDv7()
	if err != nil {
		return "", 0, err
	}
	tx, err := s.control.cluster.control.pool.Begin(ctx)
	if err != nil {
		return "", 0, classifyPGError(op, err)
	}
	defer tx.Rollback(context.Background())
	rows, err := tx.Query(ctx, `SELECT permit_id FROM tenantdb_control.migration_permit
		WHERE permit_id <= $1 AND (lease_expires_at IS NULL OR lease_expires_at < now())
		ORDER BY permit_id LIMIT 1 FOR UPDATE SKIP LOCKED`, s.cfg.PermitCount)
	if err != nil {
		return "", 0, classifyPGError(op, err)
	}
	ids := []int{}
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return "", 0, err
		}
		ids = append(ids, id)
	}
	rows.Close()
	if len(ids) == 0 {
		return "", 0, core.NewError(core.ErrorCodeResourceExhausted, op, "cluster-wide migration permit is unavailable", true)
	}
	tag, err := tx.Exec(ctx, `UPDATE tenantdb_control.migration_permit
		SET leased_by = $2, lease_token = $3::uuid, lease_expires_at = now() + ($4::bigint * interval '1 millisecond'), updated_at = now()
		WHERE permit_id = $1 AND (lease_expires_at IS NULL OR lease_expires_at < now())`,
		ids[0], s.cfg.WorkerID, token, s.cfg.LeaseDuration.Milliseconds())
	if err != nil {
		return "", 0, classifyPGError(op, err)
	}
	if tag.RowsAffected() != 1 {
		return "", 0, core.NewError(core.ErrorCodeResourceExhausted, op, "cluster-wide migration permit claim was lost", true)
	}
	if err := tx.Commit(ctx); err != nil {
		return "", 0, classifyPGError(op, err)
	}
	return token, ids[0], nil
}

func (s *SchemaScheduler) releasePermit(ctx context.Context, permitID int, token string) error {
	_, err := s.control.cluster.control.pool.Exec(ctx, `UPDATE tenantdb_control.migration_permit
		SET leased_by = NULL, lease_token = NULL, lease_expires_at = NULL, updated_at = now()
		WHERE permit_id = $1 AND lease_token = $2::uuid`, permitID, token)
	return classifyPGError("postgres.scheduler.permit.release", err)
}

// ClaimedSchemaUnit is a mutually exclusive fleet work claim.
type ClaimedSchemaUnit struct {
	Row   schemaUnitRow
	Token string
}

func (s *SchemaScheduler) claimOne(ctx context.Context) (*ClaimedSchemaUnit, error) {
	op := "postgres.scheduler.claim"
	token, err := core.NewUUIDv7()
	if err != nil {
		return nil, err
	}
	tx, err := s.control.cluster.control.pool.Begin(ctx)
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(context.Background())
		}
	}()
	rows, err := tx.Query(ctx, `SELECT schema_unit_id FROM tenantdb_control.tenant_schema_state
		WHERE status = 'pending'
		   OR (status = 'failed-retryable' AND (claim_expires_at IS NULL OR claim_expires_at <= now()))
		   OR (status IN ('claimed','reconciling','verifying') AND claim_expires_at IS NOT NULL AND claim_expires_at < now())
		ORDER BY schema_unit_id LIMIT 1 FOR UPDATE SKIP LOCKED`)
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	ids := []string{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		ids = append(ids, id)
	}
	rows.Close()
	if len(ids) == 0 {
		return nil, nil
	}
	// failed-retryable uses claim_expires_at as its not-before backoff marker.
	tag, err := tx.Exec(ctx, `UPDATE tenantdb_control.tenant_schema_state
		SET status = 'claimed', claimed_by = $2, claim_token = $3::uuid,
			claim_expires_at = now() + ($4::bigint * interval '1 millisecond'), lease_renewed_at = now(),
			attempts = attempts + 1, updated_at = now()
		WHERE schema_unit_id = $1 AND (
			(status IN ('pending') OR (status = 'failed-retryable' AND (claim_expires_at IS NULL OR claim_expires_at <= now())))
			OR (status IN ('claimed','reconciling','verifying') AND claim_expires_at < now())
		)`, ids[0], s.cfg.WorkerID, token, s.cfg.LeaseDuration.Milliseconds())
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	if tag.RowsAffected() != 1 {
		return nil, nil
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, classifyPGError(op, err)
	}
	committed = true
	row, err := s.control.schemaUnitRow(ctx, core.SchemaUnitId(ids[0]))
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	return &ClaimedSchemaUnit{Row: *row, Token: token}, nil
}

// ClaimOne exposes the scheduler's mutually exclusive unit-claim primitive for
// conformance harnesses and operators that need claim evidence without running
// reconciliation. Routine fleet workers should use RunOnce.
func (s *SchemaScheduler) ClaimOne(ctx context.Context) (*ClaimedSchemaUnit, error) {
	return s.claimOne(ctx)
}

// RenewPermit performs the global permit lease CAS.
func (s *SchemaScheduler) RenewPermit(ctx context.Context, permitID int, token string) (bool, error) {
	tag, err := s.control.cluster.control.pool.Exec(ctx, `UPDATE tenantdb_control.migration_permit
		SET lease_expires_at = now() + ($3::bigint * interval '1 millisecond'), updated_at = now()
		WHERE permit_id = $1 AND lease_token = $2::uuid AND leased_by = $4`, permitID, token, s.cfg.LeaseDuration.Milliseconds(), s.cfg.WorkerID)
	if err != nil {
		return false, classifyPGError("postgres.scheduler.permit.renew", err)
	}
	return tag.RowsAffected() == 1, nil
}

// RenewClaim performs the lease CAS. A false result means recovery ownership
// has moved and the worker must stop safely.
func (s *SchemaScheduler) RenewClaim(ctx context.Context, unit core.SchemaUnitId, token string) (bool, error) {
	tag, err := s.control.cluster.control.pool.Exec(ctx, `UPDATE tenantdb_control.tenant_schema_state
		SET lease_renewed_at = now(), claim_expires_at = now() + ($3::bigint * interval '1 millisecond'), updated_at = now()
		WHERE schema_unit_id = $1 AND claim_token = $2::uuid AND claimed_by = $4`,
		string(unit), token, s.cfg.LeaseDuration.Milliseconds(), s.cfg.WorkerID)
	if err != nil {
		return false, classifyPGError("postgres.scheduler.renew", err)
	}
	return tag.RowsAffected() == 1, nil
}

func (s *SchemaScheduler) transitionClaimStatus(ctx context.Context, unit core.SchemaUnitId, token, status string) error {
	op := "postgres.scheduler.transition"
	tag, err := s.control.cluster.control.pool.Exec(ctx, `UPDATE tenantdb_control.tenant_schema_state SET status=$3,updated_at=now() WHERE schema_unit_id=$1 AND claim_token=$2::uuid AND claimed_by=$4`, string(unit), token, status, s.cfg.WorkerID)
	if err != nil {
		return classifyPGError(op, err)
	}
	if tag.RowsAffected() != 1 {
		return core.NewError(core.ErrorCodeLifecycleOperationConflict, op, "schema scheduler claim CAS was lost before durable phase transition", true)
	}
	eventID := token + ":" + status
	if _, err := s.control.cluster.control.pool.Exec(ctx, `INSERT INTO tenantdb_control.control_audit_event(event_id,event_type,actor_ref,operation_id,outcome,created_at,privacy_class) VALUES($1,$2,$3,$4,'success',now(),'operational') ON CONFLICT(event_id) DO NOTHING`, eventID, "postgres.scheduler."+status, s.cfg.WorkerID, string(unit)); err != nil {
		return classifyPGError(op, err)
	}
	return nil
}

func (s *SchemaScheduler) finishClaim(ctx context.Context, unit core.SchemaUnitId, token string, success bool, appliedVersion int64, fingerprint core.SchemaFingerprint, runErr error) error {
	status := "failed-retryable"
	lastError := any(nil)
	if success {
		status = "current"
	} else {
		message := "MIGRATION_FAILED"
		if runErr != nil {
			var typed *core.Error
			if errors.As(runErr, &typed) {
				message = string(typed.Code)
			}
		}
		lastError = message
	}
	var tag interface{ RowsAffected() int64 }
	var err error
	if success {
		tag, err = s.control.cluster.control.pool.Exec(ctx, `UPDATE tenantdb_control.tenant_schema_state
			SET status=$2, applied_version=$3, schema_fingerprint=$4, claimed_by=NULL, claim_token=NULL, claim_expires_at=NULL,
				lease_renewed_at=NULL, last_error=NULL, updated_at=now()
			WHERE schema_unit_id=$1 AND claim_token=$5::uuid AND claimed_by=$6`, string(unit), status, appliedVersion, string(fingerprint), token, s.cfg.WorkerID)
	} else {
		tag, err = s.control.cluster.control.pool.Exec(ctx, `UPDATE tenantdb_control.tenant_schema_state
			SET status=CASE WHEN attempts >= $7 THEN 'failed-final' ELSE $2 END,
				claimed_by=NULL, claim_token=NULL,
				claim_expires_at=CASE WHEN attempts >= $7 THEN NULL ELSE now()+($3::bigint*interval '1 millisecond') END,
				lease_renewed_at=NULL, last_error=$4, updated_at=now()
			WHERE schema_unit_id=$1 AND claim_token=$5::uuid AND claimed_by=$6`, string(unit), status, s.cfg.RetryBackoff.Milliseconds(), lastError, token, s.cfg.WorkerID, s.cfg.MaxAttempts)
	}
	if err != nil {
		return classifyPGError("postgres.scheduler.finish", err)
	}
	if tag.RowsAffected() != 1 {
		return core.NewError(core.ErrorCodeLifecycleOperationConflict, "postgres.scheduler.finish", "schema scheduler claim CAS was lost", true)
	}
	return nil
}

// CompleteClaim finishes a previously claimed unit and reports CAS loss as a
// boolean rather than an error. A false result means the worker no longer owns
// the claim (including a different worker or fencing-token mismatch); non-CAS
// database failures are still returned as errors.
func (s *SchemaScheduler) CompleteClaim(ctx context.Context, unit core.SchemaUnitId, token string, success bool, appliedVersion int64, fingerprint core.SchemaFingerprint, runErr error) (bool, error) {
	err := s.finishClaim(ctx, unit, token, success, appliedVersion, fingerprint, runErr)
	if err == nil {
		return true, nil
	}
	if core.IsCode(err, core.ErrorCodeLifecycleOperationConflict) {
		return false, nil
	}
	return false, err
}

// RunOnce executes at most one claimed reconciliation. It enforces the required
// lock ordering exactly: database permit/row claim first, schema-reconciler
// namespace advisory lock second (inside executePostgresReconciler).
func (s *SchemaScheduler) RunOnce(ctx context.Context) (bool, error) {
	op := "postgres.scheduler.run"
	if err := ValidateMigratorPooler(s.control.cluster.config.MigratorPoolerMode); err != nil {
		return false, err
	}
	if err := s.control.cluster.validateObservedConnectionBudget(ctx, s.control.cluster.control); err != nil {
		return false, err
	}
	permitToken, permitID, err := s.acquirePermit(ctx)
	if err != nil {
		if core.IsCode(err, core.ErrorCodeResourceExhausted) {
			return false, nil
		}
		return false, err
	}
	defer s.releasePermit(context.Background(), permitID, permitToken)
	claimed, err := s.claimOne(ctx)
	if err != nil || claimed == nil {
		return false, err
	}
	unit := core.SchemaUnitId(claimed.Row.SchemaUnitID)
	timeoutCtx, stopTimeout := context.WithTimeout(ctx, s.cfg.MaximumRunTime)
	defer stopTimeout()
	runCtx, cancel := context.WithCancel(timeoutCtx)
	defer cancel()
	stopRenew := make(chan struct{})
	renewLost := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(s.cfg.LeaseDuration / 3)
		defer ticker.Stop()
		for {
			select {
			case <-stopRenew:
				return
			case <-ticker.C:
				s.control.cluster.observeMigrationWorkerConnections()
				rowOK, rowErr := s.RenewClaim(runCtx, unit, claimed.Token)
				permitOK, permitErr := s.RenewPermit(runCtx, permitID, permitToken)
				var err error
				if rowErr != nil {
					err = rowErr
				}
				if permitErr != nil && err == nil {
					err = permitErr
				}
				if err == nil && (!rowOK || !permitOK) {
					err = core.NewError(core.ErrorCodeLifecycleOperationConflict, "postgres.scheduler.renew", "schema scheduler lease or permit was lost", true)
				}
				if err != nil {
					cancel() // fence immediately; in-flight DDL observes context cancellation
					select {
					case renewLost <- err:
					default:
					}
					return
				}
			}
		}
	}()
	defer close(stopRenew)
	var desired string
	if err := s.control.cluster.control.pool.QueryRow(runCtx, `SELECT desired_sql FROM tenantdb_control.schema_migration_catalog WHERE schema_unit_id=$1`, claimed.Row.SchemaUnitID).Scan(&desired); err != nil {
		return true, core.WrapError(core.ErrorCodeMigrationFailed, op, "schema migration catalog row is missing", false, err)
	}
	var result *postgresReconcilerExecution
	skipped := claimed.Row.AppliedVersion != nil && *claimed.Row.AppliedVersion >= claimed.Row.TargetVersion
	fingerprint := desiredSQLFingerprint(desired)
	if err == nil {
		err = s.transitionClaimStatus(runCtx, unit, claimed.Token, "reconciling")
	}
	if err == nil && !skipped {
		s.control.cluster.observeMigrationWorkerConnections()
		result, err = executePostgresReconciler(runCtx, s.control.cluster, claimed.Row.SchemaName, desired, s.control.cluster.config.LockTimeout, s.control.cluster.config.StatementTimeout)
		if err == nil {
			fingerprint = result.SchemaFingerprint
		}
	}
	if err == nil {
		err = s.transitionClaimStatus(runCtx, unit, claimed.Token, "verifying")
	}
	if err == nil && !skipped {
		if result != nil {
			if claimed.Row.Scope == string(core.SchemaUnitScopePostgresQueryShared) {
				inventory, ok := s.cfg.InventoryBySchemaUnit[unit]
				if !ok {
					err = core.NewError(core.ErrorCodePrivacyInventoryMissing, op, "QUERY RLS verification requires tenant data inventory before activation", false)
				} else if err = s.control.enforceQueryTableSecurity(runCtx, inventory); err == nil {
					_, err = s.control.VerifyRLS(runCtx, inventory)
				}
			}
		}
	}
	select {
	case renewalErr := <-renewLost:
		if err == nil {
			err = renewalErr
		}
	default:
	}
	finishErr := s.finishClaim(ctx, unit, claimed.Token, err == nil, claimed.Row.TargetVersion, fingerprint, err)
	if err != nil {
		return true, err
	}
	return true, finishErr
}
