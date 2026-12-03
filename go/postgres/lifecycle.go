package postgres

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/jackc/pgx/v5"
)

type LifecycleTransitionOptions struct {
	DrainDeadline    time.Duration
	CancelRunaway    bool
	TerminateRunaway bool
}

// BackendsHoldingLifecycleLock identifies backends holding the tenant's
// advisory lifecycle lock. It reports only numeric backend IDs, never tenant IDs.
func (cp *ControlPlane) BackendsHoldingLifecycleLock(ctx context.Context, key core.TenantKey) ([]int, error) {
	op := "postgres.control.lifecycle.backends"
	lockKey, err := LifecycleAdvisoryLockKey(key)
	if err != nil {
		return nil, err
	}
	bits := uint64(lockKey)
	high := int64(uint32(bits >> 32))
	low := int64(uint32(bits))
	rows, err := cp.cluster.control.pool.Query(ctx, `SELECT pid FROM pg_locks
		WHERE locktype = 'advisory' AND granted AND classid = $1::oid AND objid = $2::oid AND pid <> pg_backend_pid()`, high, low)
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	defer rows.Close()
	pids := []int{}
	for rows.Next() {
		var pid int
		if err := rows.Scan(&pid); err != nil {
			return nil, classifyPGError(op, err)
		}
		pids = append(pids, pid)
	}
	return pids, rows.Err()
}

// CancelLifecycleLockHolders cancels or terminates remaining strict tenant
// transactions using the audited control role's pg_signal_backend membership.
func (cp *ControlPlane) CancelLifecycleLockHolders(ctx context.Context, key core.TenantKey, terminate bool) ([]int, error) {
	op := "postgres.control.lifecycle.cancel"
	pids, err := cp.BackendsHoldingLifecycleLock(ctx, key)
	if err != nil {
		return nil, err
	}
	for _, pid := range pids {
		function := "pg_cancel_backend"
		if terminate {
			function = "pg_terminate_backend"
		}
		var signaled bool
		if err := cp.cluster.control.pool.QueryRow(ctx, "SELECT "+function+"($1)", pid).Scan(&signaled); err != nil {
			return pids, classifyPGError(op, err)
		}
	}
	return pids, nil
}

func lockTimeoutMilliseconds(deadline time.Duration) string {
	if deadline <= 0 {
		deadline = 750 * time.Millisecond
	}
	return strconv.FormatInt(deadline.Milliseconds(), 10) + "ms"
}

func lifecycleTransitionAllowed(current, target core.TenantLifecycleState) bool {
	if current == target {
		return true
	} // idempotent completion of the same operation
	allowed := map[core.TenantLifecycleState][]core.TenantLifecycleState{
		core.TenantProvisioning: {core.TenantActive, core.TenantRestoring, core.TenantDeleting},
		core.TenantActive:       {core.TenantSuspended, core.TenantArchiving, core.TenantRestoring, core.TenantDeleting, core.TenantErasing},
		core.TenantSuspended:    {core.TenantActive, core.TenantArchiving, core.TenantRestoring, core.TenantDeleting, core.TenantErasing},
		core.TenantArchiving:    {core.TenantArchived, core.TenantActive, core.TenantSuspended},
		core.TenantArchived:     {core.TenantArchiving, core.TenantRestoring, core.TenantDeleting, core.TenantErasing, core.TenantPurging},
		core.TenantRestoring:    {core.TenantActive, core.TenantSuspended, core.TenantArchived},
		core.TenantDeleting:     {core.TenantDeleted},
		core.TenantDeleted:      {core.TenantRestoring, core.TenantErasing, core.TenantPurging},
		core.TenantPurging:      {core.TenantPurged},
		core.TenantPurged:       {core.TenantErasing, core.TenantPurging},
		core.TenantErasing:      {core.TenantErased},
		core.TenantErased:       {},
	}
	for _, next := range allowed[current] {
		if next == target {
			return true
		}
	}
	return false
}

// TransitionTenant performs write quiescence and the atomic lifecycle CAS. The
// exclusive transaction advisory lock waits behind every strict READ WRITE and
// READ ONLY transaction; after lock acquisition the state transition and commit
// are atomic, so subsequent admissions observe the non-active state fail-closed.
func (cp *ControlPlane) TransitionTenant(ctx context.Context, key core.TenantKey, target core.TenantLifecycleState, options LifecycleTransitionOptions) (*Tenant, error) {
	op := "postgres.control.lifecycle.transition"
	if err := cp.cluster.validateOpen(op); err != nil {
		return nil, err
	}
	if err := key.Validate(); err != nil {
		return nil, err
	}
	if err := target.Validate(); err != nil {
		return nil, err
	}
	lockKey, err := LifecycleAdvisoryLockKey(key)
	if err != nil {
		return nil, err
	}
	if options.DrainDeadline <= 0 {
		options.DrainDeadline = 750 * time.Millisecond
	}
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, core.ContextError(op, err)
		}
		tx, err := cp.cluster.control.pool.Begin(ctx)
		if err != nil {
			return nil, classifyPGError(op, err)
		}
		committed := false
		rollback := func() {
			if !committed {
				_ = tx.Rollback(context.Background())
			}
		}
		if _, err = tx.Exec(ctx, "SELECT set_config('lock_timeout', $1, true)", lockTimeoutMilliseconds(options.DrainDeadline)); err == nil {
			_, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1::bigint)", lockKey)
		}
		if err != nil {
			rollback()
			lastErr = classifyPGError(op, err)
			if sqlState(err) == "55P03" && attempt < 2 {
				cp.cluster.control.metrics.AdvisoryLockTimeouts.Add(1)
				if options.CancelRunaway || options.TerminateRunaway {
					_, _ = cp.CancelLifecycleLockHolders(ctx, key, options.TerminateRunaway && attempt == 1)
					continue
				}
			}
			return nil, lastErr
		}
		var currentVersion int64
		var currentState string
		err = tx.QueryRow(ctx, `SELECT state, record_version FROM tenantdb_control.tenant_lifecycle WHERE tenant_key = $1::uuid`, string(key)).Scan(&currentState, &currentVersion)
		if err != nil {
			rollback()
			if err == pgx.ErrNoRows {
				return nil, core.NewError(core.ErrorCodeTenantNotFound, op, "tenant lifecycle row does not exist", false)
			}
			return nil, classifyPGError(op, err)
		}
		if !lifecycleTransitionAllowed(core.TenantLifecycleState(currentState), target) {
			rollback()
			return nil, core.NewError(core.ErrorCodeLifecycleOperationConflict, op, fmt.Sprintf("tenant lifecycle transition %s -> %s is forbidden", currentState, target), false)
		}
		tag, err := tx.Exec(ctx, `UPDATE tenantdb_control.tenant_lifecycle
			SET state = $3, record_version = record_version + 1, updated_at = now()
			WHERE tenant_key = $1::uuid AND record_version = $2`, string(key), currentVersion, string(target))
		if err != nil {
			rollback()
			return nil, classifyPGError(op, err)
		}
		if tag.RowsAffected() != 1 {
			rollback()
			return nil, core.NewError(core.ErrorCodeLifecycleOperationConflict, op, "tenant lifecycle CAS conflict", true)
		}
		if err := tx.Commit(ctx); err != nil {
			rollback()
			return nil, classifyPGError(op, err)
		}
		committed = true
		return cp.GetTenantByKey(ctx, key)
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, core.NewError(core.ErrorCodeDatabaseBusy, op, "tenant lifecycle drain did not complete", true)
}

// RecreateTenantAfterErasure creates a new incarnation with a new TenantKey
// only when the operator explicitly acknowledges the existing erasure tombstone.
// The external identity is atomically remapped; the old lifecycle row remains a
// terminal erased historical incarnation.
func (cp *ControlPlane) RecreateTenantAfterErasure(ctx context.Context, tenantID core.TenantId, isolation core.IsolationMode, approvalRef string) (*Tenant, error) {
	op := "postgres.control.tenant.recreate"
	if approvalRef == "" {
		return nil, core.NewError(core.ErrorCodeProvisioningBlocked, op, "explicit erasure recreation approval is required", false)
	}
	if err := tenantID.Validate(); err != nil {
		return nil, err
	}
	oldKey, err := cp.ResolveTenantKey(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	old, err := cp.GetTenantByKey(ctx, oldKey)
	if err != nil {
		return nil, err
	}
	if old.State != core.TenantErased {
		return nil, core.NewError(core.ErrorCodeProvisioningBlocked, op, "tenant recreation requires an erased prior incarnation", false)
	}
	var tombstones int
	if err := cp.cluster.control.pool.QueryRow(ctx, `SELECT count(*) FROM tenantdb_control.privacy_tombstone
		WHERE tenant_key = $1::uuid AND suppression_required_until > now()`, string(oldKey)).Scan(&tombstones); err != nil {
		return nil, classifyPGError(op, err)
	}
	if tombstones == 0 {
		return nil, core.NewError(core.ErrorCodeRestoreAfterErasure, op, "erasure tombstone evidence is missing", false)
	}
	newKey, err := core.NewTenantKey()
	if err != nil {
		return nil, err
	}
	schemaName := ""
	if isolation == core.IsolationPostgresSchema {
		schemaName, err = SchemaNameForTenantKey(newKey)
		if err != nil {
			return nil, err
		}
	}
	tx, err := cp.cluster.control.pool.Begin(ctx)
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(context.Background())
		}
	}()
	if _, err := tx.Exec(ctx, `UPDATE tenantdb_control.tenant_identity SET tenant_key = $2::uuid, isolation = $3 WHERE tenant_key = $1::uuid`,
		string(oldKey), string(newKey), string(isolation)); err != nil {
		return nil, classifyPGError(op, err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO tenantdb_control.tenant_lifecycle(tenant_key, state, lifecycle_generation, schema_name, record_version)
		VALUES($1::uuid, 'provisioning', $2, $3, 1)`, string(newKey), old.LifecycleGeneration+1, nullableString(schemaName)); err != nil {
		return nil, classifyPGError(op, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, classifyPGError(op, err)
	}
	committed = true
	if isolation == core.IsolationPostgresSchema {
		if err := cp.EnsureSchemaNamespace(ctx, schemaName); err != nil {
			return nil, err
		}
	}
	return cp.activateProvisionedTenant(ctx, newKey, ProvisionRequest{TenantID: tenantID, Isolation: isolation})
}

// ValidateLifecycleSQLAdvisoryKeyText is diagnostic evidence that the key has
// the canonical signed decimal bigint representation used in SQL binds.
func ValidateLifecycleSQLAdvisoryKeyText(key core.TenantKey) string {
	lock, err := LifecycleAdvisoryLockKey(key)
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%d", lock)
}

func validLifecycleTargetList() string {
	parts := make([]string, 0, 12)
	for _, state := range []core.TenantLifecycleState{core.TenantProvisioning, core.TenantActive, core.TenantSuspended, core.TenantArchiving, core.TenantArchived, core.TenantRestoring, core.TenantDeleting, core.TenantDeleted, core.TenantPurging, core.TenantPurged, core.TenantErasing, core.TenantErased} {
		parts = append(parts, string(state))
	}
	return strings.Join(parts, ",")
}
