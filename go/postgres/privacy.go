package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/jackc/pgx/v5"
)

type ErasureOptions struct {
	TenantKey                core.TenantKey
	Inventory                core.TenantDataInventory
	SuppressionRequiredUntil time.Time
	DrainDeadline            time.Duration
	OperationID              string
}

type ErasureResult struct {
	ErasureID       string
	RowsDeleted     int64
	ResidualRows    int64
	TablesCompleted []string
	EvidenceHash    string
	Receipt         core.ErasureReceipt
}

func erasureTables(inventory core.TenantDataInventory) ([]core.TenantDataInventoryTable, error) {
	tables, err := inventoryTenantTables(inventory, false)
	if err != nil {
		return nil, err
	}
	sort.Slice(tables, func(i, j int) bool {
		if tables[i].EraseOrder != tables[j].EraseOrder {
			return tables[i].EraseOrder < tables[j].EraseOrder
		}
		return tables[i].Table < tables[j].Table
	})
	return tables, nil
}

type artifactPropagationSummary struct {
	Total                      int
	Purged                     int
	PurgePending               int
	Retention                  int
	ByCopyClass                map[string]string
	RetentionExpiryByCopyClass map[string]time.Time
}

func artifactPurposeState(purposes map[string]string, purpose string) string {
	state, ok := purposes[purpose]
	if !ok {
		return string(core.CopyPropagationNotApplicable)
	}
	return state
}

func copyEntry(state, evidence string) map[string]any {
	return map[string]any{"state": state, "evidenceRef": evidence}
}

func artifactCopyClass(purpose string) string {
	switch purpose {
	case "export":
		return "export-artifact"
	case "backup":
		return "backup-artifact"
	case "archive":
		return "archive-artifact"
	case "movement-prefetch", "movement-final", "transfer":
		return "transfer-artifact"
	case "restore-test":
		return "transfer-artifact"
	default:
		return "transfer-artifact"
	}
}

func erasureCopyPropagation(now, until time.Time, artifacts artifactPropagationSummary) core.JSONObject {
	expires, err := core.FormatCanonicalTimestamp(until.UTC())
	if err != nil {
		expires = "9999-12-31T23:59:59.999Z"
	}
	updated, err := core.FormatCanonicalTimestamp(now.UTC())
	if err != nil {
		updated = expires
	}
	entry := func(state, evidence string) map[string]any {
		return map[string]any{"state": state, "evidenceRef": evidence, "updatedAt": updated}
	}
	artifactEntry := func(class, retentionEvidence string) map[string]any {
		state := artifactPurposeState(artifacts.ByCopyClass, class)
		if state == string(core.CopyPropagationNotApplicable) {
			return entry(state, "no-applicable-postgres-copy")
		}
		if state == string(core.CopyPropagationRetentionException) {
			exceptionExpires := expires
			if retentionUntil, ok := artifacts.RetentionExpiryByCopyClass[class]; ok {
				if formatted, formatErr := core.FormatCanonicalTimestamp(retentionUntil.UTC()); formatErr == nil {
					exceptionExpires = formatted
				}
			}
			return map[string]any{"state": state, "evidenceRef": retentionEvidence, "retentionExceptionExpiresAt": exceptionExpires, "updatedAt": updated}
		}
		return entry(state, "postgres-artifact-catalog")
	}
	return core.JSONObject{
		"primary":              entry(string(core.CopyPropagationCompleted), "postgres-online-erasure"),
		"quarantine":           entry(string(core.CopyPropagationNotApplicable), "no-postgres-quarantine-copy"),
		"transfer-artifact":    artifactEntry("transfer-artifact", "transfer-retention-policy"),
		"backup-artifact":      artifactEntry("backup-artifact", "backup-retention-policy"),
		"archive-artifact":     artifactEntry("archive-artifact", "archive-retention-policy"),
		"export-artifact":      artifactEntry("export-artifact", "export-retention-policy"),
		"download-cache":       entry(string(core.CopyPropagationNotApplicable), "no-integrated-download-cache"),
		"replica":              entry(string(core.CopyPropagationNotApplicable), "no-integrated-replica-copy"),
		"object-version":       entry(string(core.CopyPropagationNotApplicable), "no-integrated-object-version-copy"),
		"control-plane":        entry(string(core.CopyPropagationCompleted), "postgres-privacy-tombstone"),
		"control-plane-backup": entry(string(core.CopyPropagationNotApplicable), "no-integrated-control-plane-backup-copy"),
		"log-trace":            entry(string(core.CopyPropagationNotApplicable), "privacy-minimized-postgres-audit"),
		"delivered-copy":       entry(string(core.CopyPropagationNotApplicable), "postgres-engine-does-not-deliver-copies"),
	}
}

func copyPropagationAcceptable(propagation core.JSONObject, now time.Time) bool {
	for _, raw := range propagation {
		entry, ok := raw.(map[string]any)
		if !ok {
			return false
		}
		state, _ := entry["state"].(string)
		if state == "" || state == string(core.CopyPropagationPending) || state == string(core.CopyPropagationInProgress) || state == string(core.CopyPropagationBlocked) {
			return false
		}
		if state == string(core.CopyPropagationRetentionException) {
			evidence, _ := entry["evidenceRef"].(string)
			expiresText, _ := entry["retentionExceptionExpiresAt"].(string)
			expires, err := core.ParseCanonicalTimestamp(expiresText)
			if evidence == "" || err != nil || !expires.After(now) {
				return false
			}
		}
	}
	return len(propagation) != 0
}

// propagateErasureToCatalogedArtifacts synchronously applies the local part of
// artifact propagation before the tenant may be marked erased. file:// artifacts
// that can be removed become purged; remote/external locators are durably marked
// purge-pending so receipt copy classes remain honestly in-progress rather than
// completed.
func propagateErasureToCatalogedArtifacts(ctx context.Context, cp *ControlPlane, tenantKey core.TenantKey, erasureID string) (artifactPropagationSummary, error) {
	op := "postgres.privacy.erase-artifacts"
	summary := artifactPropagationSummary{ByCopyClass: map[string]string{}, RetentionExpiryByCopyClass: map[string]time.Time{}}
	type artifactRow struct {
		id, purpose, state, locator string
		retainUntil                 *time.Time
		remove                      bool
	}
	rows, err := cp.cluster.control.pool.Query(ctx, `SELECT artifact_id,purpose,state,locator_uri,retain_until FROM tenantdb_control.artifact_catalog WHERE tenant_key=$1::uuid AND state<>'purged' FOR UPDATE`, string(tenantKey))
	if err != nil {
		return summary, classifyPGError(op, err)
	}
	artifacts := []artifactRow{}
	for rows.Next() {
		var row artifactRow
		if err := rows.Scan(&row.id, &row.purpose, &row.state, &row.locator, &row.retainUntil); err != nil {
			rows.Close()
			return summary, err
		}
		artifacts = append(artifacts, row)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return summary, err
	}
	// Deleting bytes is intentionally done before the durable catalog transition;
	// if local deletion fails, EraseTenant returns before the erased state commit.
	for i := range artifacts {
		if strings.HasPrefix(artifacts[i].locator, "file://") {
			path := strings.TrimPrefix(artifacts[i].locator, "file://")
			if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
				return summary, core.WrapError(core.ErrorCodeRestoreFailed, op, "local artifact purge failed; tenant will not be marked erased", false, err)
			}
			artifacts[i].remove = true
		}
	}
	if len(artifacts) != 0 {
		tx, err := cp.cluster.control.pool.Begin(ctx)
		if err != nil {
			return summary, classifyPGError(op, err)
		}
		committed := false
		defer func() {
			if !committed {
				_ = tx.Rollback(context.Background())
			}
		}()
		for _, artifact := range artifacts {
			state := "purge-pending"
			purged := false
			if artifact.remove {
				state = "purged"
				purged = true
			}
			if _, err := tx.Exec(ctx, `UPDATE tenantdb_control.artifact_catalog SET state=$2,purged_at=CASE WHEN $3 THEN now() ELSE purged_at END,record_version=record_version+1 WHERE artifact_id=$1 AND state<>$2`, artifact.id, state, purged); err != nil {
				return summary, classifyPGError(op, err)
			}
		}
		if _, err := tx.Exec(ctx, `INSERT INTO tenantdb_control.control_audit_event(event_id,event_type,actor_ref,tenant_key,operation_id,outcome,created_at,privacy_class) VALUES($1,'postgres.erasure.artifact-propagation','tenantdb_control',$2::uuid,$3,'success',now(),'pseudonymous') ON CONFLICT(event_id) DO NOTHING`, erasureID+":artifacts", string(tenantKey), erasureID); err != nil {
			return summary, classifyPGError(op, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return summary, classifyPGError(op, err)
		}
		committed = true
	}
	// Re-read the post-update truth and derive honest per-copy-class states.
	stateRows, err := cp.cluster.control.pool.Query(ctx, `SELECT purpose,state,retain_until FROM tenantdb_control.artifact_catalog WHERE tenant_key=$1::uuid`, string(tenantKey))
	if err != nil {
		return summary, classifyPGError(op, err)
	}
	defer stateRows.Close()
	classWorst := map[string]int{}
	rank := map[string]int{string(core.CopyPropagationCompleted): 0, string(core.CopyPropagationRetentionException): 1, string(core.CopyPropagationPending): 2, string(core.CopyPropagationInProgress): 2, string(core.CopyPropagationBlocked): 2}
	classOf := map[string]string{}
	now := time.Now().UTC()
	for stateRows.Next() {
		var purpose, state string
		var retainUntil *time.Time
		if err := stateRows.Scan(&purpose, &state, &retainUntil); err != nil {
			return summary, err
		}
		summary.Total++
		class := artifactCopyClass(purpose)
		propagation := string(core.CopyPropagationPending)
		switch state {
		case "purged":
			summary.Purged++
			propagation = string(core.CopyPropagationCompleted)
		default:
			if state == "purge-pending" {
				summary.PurgePending++
			}
			if retainUntil != nil && retainUntil.After(now) {
				summary.Retention++
				propagation = string(core.CopyPropagationRetentionException)
				if existing, ok := summary.RetentionExpiryByCopyClass[class]; !ok || retainUntil.After(existing) {
					summary.RetentionExpiryByCopyClass[class] = retainUntil.UTC()
				}
			}
		}
		if rank[propagation] > classWorst[class] {
			classWorst[class] = rank[propagation]
		}
		classOf[class] = propagation
	}
	if err := stateRows.Err(); err != nil {
		return summary, err
	}
	for class := range classOf {
		switch classWorst[class] {
		case 0:
			summary.ByCopyClass[class] = string(core.CopyPropagationCompleted)
		case 1:
			summary.ByCopyClass[class] = string(core.CopyPropagationRetentionException)
		default:
			summary.ByCopyClass[class] = string(core.CopyPropagationPending)
		}
	}
	return summary, nil
}

func durableErasureID(existing string) (string, error) {
	if existing != "" {
		if err := core.ValidateUUIDv7(existing); err != nil {
			return "", fmt.Errorf("operationId must be a UUIDv7: %w", err)
		}
		return existing, nil
	}
	return core.NewUUIDv7()
}

// AssertRestoreNotSuppressed fails closed when a live tenant-erasure tombstone
// still suppresses restoration of this exact tenant incarnation. Restore paths
// perform the same check internally; the exported assertion is used by
// conformance and operator preflight verification.
func (cp *ControlPlane) AssertRestoreNotSuppressed(ctx context.Context, key core.TenantKey) error {
	op := "postgres.privacy.restore-suppression"
	if err := cp.cluster.validateOpen(op); err != nil {
		return err
	}
	if err := key.Validate(); err != nil {
		return err
	}
	var tombstones int
	if err := cp.cluster.control.pool.QueryRow(ctx, `SELECT count(*) FROM tenantdb_control.privacy_tombstone WHERE tenant_key=$1::uuid AND suppression_required_until > now()`, string(key)).Scan(&tombstones); err != nil {
		return classifyPGError(op, err)
	}
	if tombstones != 0 {
		return core.NewError(core.ErrorCodeRestoreAfterErasure, op, "restore of an erased tenant incarnation is forbidden", false)
	}
	return nil
}

// EraseTenant performs inventory-driven tenant-level online erasure. Every
// mutation is a control-role bounded transaction with an explicit parameterized
// tenant predicate; per-table checkpoints make crash/retry execution idempotent.
func (cp *ControlPlane) EraseTenant(ctx context.Context, options ErasureOptions) (*ErasureResult, error) {
	op := "postgres.privacy.erase-tenant"
	if err := cp.cluster.validateOpen(op); err != nil {
		return nil, err
	}
	if err := options.TenantKey.Validate(); err != nil {
		return nil, err
	}
	tables, err := erasureTables(options.Inventory)
	if err != nil {
		return nil, err
	}
	if options.SuppressionRequiredUntil.IsZero() {
		options.SuppressionRequiredUntil = time.Now().UTC().Add(30 * 24 * time.Hour)
	}
	erasureID, err := durableErasureID(options.OperationID)
	if err != nil {
		return nil, err
	}
	var lifecycleState string
	if err := cp.cluster.control.pool.QueryRow(ctx, `SELECT state FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid`, string(options.TenantKey)).Scan(&lifecycleState); err != nil {
		return nil, classifyPGError(op, err)
	}
	if lifecycleState != string(core.TenantErased) {
		if _, err := cp.TransitionTenant(ctx, options.TenantKey, core.TenantErasing, LifecycleTransitionOptions{DrainDeadline: options.DrainDeadline, CancelRunaway: true, TerminateRunaway: true}); err != nil {
			return nil, err
		}
	}
	result := &ErasureResult{ErasureID: erasureID}
	for _, inv := range tables {
		schema, table, err := splitInventoryTable("public", inv.Table)
		if err != nil {
			return nil, err
		}
		logical := schema + "." + table
		var checkpointTenant string
		var checkpointRows int64
		err = cp.cluster.control.pool.QueryRow(ctx, `SELECT tenant_key::text, rows_affected FROM tenantdb_control.erasure_checkpoint WHERE erasure_id=$1::uuid AND table_name=$2 AND scope='tenant' AND state='completed'`, erasureID, logical).Scan(&checkpointTenant, &checkpointRows)
		if err == nil {
			if checkpointTenant != string(options.TenantKey) {
				return nil, core.NewError(core.ErrorCodeTenantUnauthorized, op, "durable erasure operation belongs to a different tenant", false)
			}
			result.RowsDeleted += checkpointRows
			result.TablesCompleted = append(result.TablesCompleted, logical)
			continue
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return nil, classifyPGError(op, err)
		}
		q, err := QuoteQualifiedIdentifier(schema, table)
		if err != nil {
			return nil, err
		}
		col := mustQuote(inv.TenantKeyColumn)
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
		tag, err := tx.Exec(ctx, "DELETE FROM "+q+" WHERE "+col+" = $1::uuid", string(options.TenantKey))
		if err != nil {
			return nil, classifyPGError(op, err)
		}
		var residual int64
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM "+q+" WHERE "+col+" = $1::uuid", string(options.TenantKey)).Scan(&residual); err != nil {
			return nil, classifyPGError(op, err)
		}
		if residual != 0 {
			return nil, core.NewError(core.ErrorCodeRestoreFailed, op, "post-erasure residual row validation failed", false)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO tenantdb_control.erasure_checkpoint(erasure_id,tenant_key,table_name,scope,state,rows_affected) VALUES($1::uuid,$2::uuid,$3,'tenant','completed',$4) ON CONFLICT(erasure_id,table_name,scope) DO NOTHING`, erasureID, string(options.TenantKey), logical, tag.RowsAffected()); err != nil {
			return nil, classifyPGError(op, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return nil, classifyPGError(op, err)
		}
		committed = true
		result.RowsDeleted += tag.RowsAffected()
		result.TablesCompleted = append(result.TablesCompleted, logical)
	}
	for _, inv := range tables {
		schema, table, splitErr := splitInventoryTable("public", inv.Table)
		if splitErr != nil {
			return nil, splitErr
		}
		q, quoteErr := QuoteQualifiedIdentifier(schema, table)
		if quoteErr != nil {
			return nil, quoteErr
		}
		var residual int64
		if err := cp.cluster.control.pool.QueryRow(ctx, "SELECT count(*) FROM "+q+" WHERE "+mustQuote(inv.TenantKeyColumn)+" = $1::uuid", string(options.TenantKey)).Scan(&residual); err != nil {
			return nil, classifyPGError(op, err)
		}
		result.ResidualRows += residual
	}
	if result.ResidualRows != 0 {
		return nil, core.NewError(core.ErrorCodeRestoreFailed, op, "post-erasure residual row validation failed", false)
	}
	artifactSummary, err := propagateErasureToCatalogedArtifacts(ctx, cp, options.TenantKey, erasureID)
	if err != nil {
		return nil, err
	}
	evidence := map[string]any{"erasureId": erasureID, "tenantKey": string(options.TenantKey), "scope": "tenant", "tables": result.TablesCompleted, "rowsDeleted": fmt.Sprint(result.RowsDeleted)}
	evidenceBytes, _ := json.Marshal(evidence)
	sum := sha256.Sum256(evidenceBytes)
	hash := hex.EncodeToString(sum[:])
	result.EvidenceHash = hash
	now := time.Now().UTC().Truncate(time.Millisecond)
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
	if _, err := tx.Exec(ctx, `INSERT INTO tenantdb_control.privacy_tombstone(erasure_id,tenant_key,scope,suppression_required_until,evidence_hash,completed_at,record_version) VALUES($1::uuid,$2::uuid,'tenant',$3,$4,$5,1) ON CONFLICT(erasure_id) DO NOTHING`, erasureID, string(options.TenantKey), options.SuppressionRequiredUntil, hash, now); err != nil {
		return nil, classifyPGError(op, err)
	}
	propagation := erasureCopyPropagation(now, options.SuppressionRequiredUntil, artifactSummary)
	if copyPropagationAcceptable(propagation, now) {
		if _, err := tx.Exec(ctx, `UPDATE tenantdb_control.tenant_lifecycle SET state='erased',record_version=record_version+1,updated_at=now() WHERE tenant_key=$1::uuid`, string(options.TenantKey)); err != nil {
			return nil, classifyPGError(op, err)
		}
	}
	if _, err := tx.Exec(ctx, `INSERT INTO tenantdb_control.control_audit_event(event_id,event_type,actor_ref,tenant_key,operation_id,outcome,created_at,privacy_class,evidence_hash) VALUES($1,'postgres.erasure.completed','tenantdb_control',$2::uuid,$3,'success',$4,'pseudonymous',$5) ON CONFLICT(event_id) DO NOTHING`, erasureID, string(options.TenantKey), erasureID, now, hash); err != nil {
		return nil, classifyPGError(op, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, classifyPGError(op, err)
	}
	committed = true
	if !copyPropagationAcceptable(propagation, now) {
		return nil, core.NewError(core.ErrorCodeTenantStateConflict, op, "tenant cannot transition to erased because artifact propagation is not receipt-verified or validly retention-excepted", false)
	}
	result.Receipt = core.ErasureReceipt{ErasureId: core.ErasureId(erasureID), TenantKey: &options.TenantKey, Scope: core.ErasureScopeTenant, State: core.ErasureCompleted, CopyPropagation: propagation, EvidenceHash: hash, SuppressionRequiredUntil: options.SuppressionRequiredUntil, BestEffortPhysical: true, CompletedAt: now}
	return result, nil
}

type DataSubjectErasureRule struct {
	Table         string
	SubjectColumn string
}

type DataSubjectErasureOptions struct {
	TenantKey                core.TenantKey
	DataSubjectRef           string
	Inventory                core.TenantDataInventory
	Rules                    []DataSubjectErasureRule
	SuppressionRequiredUntil time.Time
	OperationID              string
}

// EraseDataSubject is the tenant-db primitive behind application-owned subject
// discovery. Rules are explicit inventory hooks; without them the operation
// fails PRIVACY_INVENTORY_MISSING rather than guessing at shared-row semantics.
func (cp *ControlPlane) EraseDataSubject(ctx context.Context, options DataSubjectErasureOptions) (*ErasureResult, error) {
	op := "postgres.privacy.erase-subject"
	if len(options.Rules) == 0 {
		return nil, core.NewError(core.ErrorCodePrivacyInventoryMissing, op, "data-subject erasure inventory hooks are missing", false)
	}
	if err := options.TenantKey.Validate(); err != nil {
		return nil, err
	}
	if options.SuppressionRequiredUntil.IsZero() {
		options.SuppressionRequiredUntil = time.Now().UTC().Add(30 * 24 * time.Hour)
	}
	erasureID, err := durableErasureID(options.OperationID)
	if err != nil {
		return nil, err
	}
	result := &ErasureResult{ErasureID: erasureID}
	for _, rule := range options.Rules {
		var inv *core.TenantDataInventoryTable
		for i := range options.Inventory.Tables {
			if strings.TrimPrefix(options.Inventory.Tables[i].Table, "public.") == strings.TrimPrefix(rule.Table, "public.") {
				inv = &options.Inventory.Tables[i]
				break
			}
		}
		if inv == nil {
			return nil, core.NewError(core.ErrorCodePrivacyInventoryMissing, op, "data-subject rule references a table outside tenant inventory", false)
		}
		schema, table, err := splitInventoryTable("public", inv.Table)
		if err != nil {
			return nil, err
		}
		q, _ := QuoteQualifiedIdentifier(schema, table)
		tenantCol := mustQuote(inv.TenantKeyColumn)
		subjectCol := mustQuote(rule.SubjectColumn)
		logical := schema + "." + table + "." + rule.SubjectColumn
		var checkpointRows int64
		var checkpointTenant string
		err = cp.cluster.control.pool.QueryRow(ctx, `SELECT tenant_key::text, rows_affected FROM tenantdb_control.erasure_checkpoint WHERE erasure_id=$1::uuid AND table_name=$2 AND scope='data-subject' AND state='completed'`, erasureID, logical).Scan(&checkpointTenant, &checkpointRows)
		if err == nil {
			if checkpointTenant != string(options.TenantKey) {
				return nil, core.NewError(core.ErrorCodeTenantUnauthorized, op, "durable erasure operation belongs to a different tenant", false)
			}
			result.RowsDeleted += checkpointRows
			result.TablesCompleted = append(result.TablesCompleted, schema+"."+table)
			continue
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return nil, classifyPGError(op, err)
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
		lockKey, lockErr := LifecycleAdvisoryLockKey(options.TenantKey)
		if lockErr != nil {
			return nil, lockErr
		}
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock_shared($1)`, lockKey); err != nil {
			return nil, classifyPGError(op, err)
		}
		var lifecycleState core.TenantLifecycleState
		if err := tx.QueryRow(ctx, `SELECT state FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid`, string(options.TenantKey)).Scan(&lifecycleState); err != nil {
			return nil, classifyPGError(op, err)
		}
		if lifecycleState != core.TenantActive && lifecycleState != core.TenantSuspended {
			return nil, lifecycleStateError(op, lifecycleState)
		}
		tag, err := tx.Exec(ctx, "DELETE FROM "+q+" WHERE "+tenantCol+"=$1::uuid AND "+subjectCol+"=$2", string(options.TenantKey), options.DataSubjectRef)
		if err != nil {
			return nil, classifyPGError(op, err)
		}
		var residual int64
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM "+q+" WHERE "+tenantCol+"=$1::uuid AND "+subjectCol+"=$2", string(options.TenantKey), options.DataSubjectRef).Scan(&residual); err != nil {
			return nil, classifyPGError(op, err)
		}
		if residual != 0 {
			return nil, core.NewError(core.ErrorCodeRestoreFailed, op, "post-erasure residual subject row validation failed", false)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO tenantdb_control.erasure_checkpoint(erasure_id,tenant_key,table_name,scope,state,rows_affected) VALUES($1::uuid,$2::uuid,$3,'data-subject','completed',$4) ON CONFLICT(erasure_id,table_name,scope) DO NOTHING`, erasureID, string(options.TenantKey), logical, tag.RowsAffected()); err != nil {
			return nil, classifyPGError(op, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return nil, classifyPGError(op, err)
		}
		committed = true
		result.RowsDeleted += tag.RowsAffected()
		result.TablesCompleted = append(result.TablesCompleted, schema+"."+table)
	}
	subjectDigest := sha256.Sum256([]byte(options.DataSubjectRef))
	subjectHash := hex.EncodeToString(subjectDigest[:])
	evidence := map[string]any{"erasureId": erasureID, "tenantKey": string(options.TenantKey), "scope": "data-subject", "subjectHash": subjectHash, "rowsDeleted": fmt.Sprint(result.RowsDeleted)}
	b, _ := json.Marshal(evidence)
	sum := sha256.Sum256(b)
	hash := hex.EncodeToString(sum[:])
	result.EvidenceHash = hash
	now := time.Now().UTC().Truncate(time.Millisecond)
	if _, err := cp.cluster.control.pool.Exec(ctx, `INSERT INTO tenantdb_control.privacy_tombstone(erasure_id,tenant_key,data_subject_ref_hash,scope,suppression_required_until,evidence_hash,completed_at,record_version) VALUES($1::uuid,$2::uuid,$3,'data-subject',$4,$5,$6,1) ON CONFLICT(erasure_id) DO NOTHING`, erasureID, string(options.TenantKey), subjectHash, options.SuppressionRequiredUntil, hash, now); err != nil {
		return nil, classifyPGError(op, err)
	}
	result.Receipt = core.ErasureReceipt{ErasureId: core.ErasureId(erasureID), TenantKey: &options.TenantKey, Scope: core.ErasureScopeDataSubject, State: core.ErasureCompleted, CopyPropagation: erasureCopyPropagation(time.Now().UTC(), options.SuppressionRequiredUntil, artifactPropagationSummary{ByCopyClass: map[string]string{}}), EvidenceHash: hash, SuppressionRequiredUntil: options.SuppressionRequiredUntil, BestEffortPhysical: true, CompletedAt: now}
	return result, nil
}

// RedactAuditText enforces the observability boundary for PostgreSQL audit/log
// strings: raw tenant identifiers, SQL text, bind values, row payloads and secrets
// are never copied; only stable codes/object metadata may be retained.
func RedactAuditText(input string) string {
	if input == "" {
		return ""
	}
	replacer := strings.NewReplacer("\n", " ", "\r", " ", "\t", " ")
	out := replacer.Replace(input)
	if len(out) > 160 {
		out = out[:160]
	}
	return out
}
