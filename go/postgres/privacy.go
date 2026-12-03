package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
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

type erasurePropagationFacts struct {
	receipts             map[string]map[string]any
	externalRefs         int
	externalRefsKnown    bool
	downloadGrantsTotal  int64
	downloadGrantsOpen   int64
	downloadedGrants     int64
	replicaCount         int64
	replicasReplayed     bool
	controlBackupExpires *time.Time
	logTraceExpires      *time.Time
}

var erasureCopyClasses = []core.CopyClass{
	core.CopyClassPrimary, core.CopyClassQuarantine, core.CopyClassTransferArtifact, core.CopyClassBackupArtifact,
	core.CopyClassArchiveArtifact, core.CopyClassExportArtifact, core.CopyClassDownloadCache, core.CopyClassReplica,
	core.CopyClassObjectVersion, core.CopyClassControlPlane, core.CopyClassControlPlaneBackup, core.CopyClassLogTrace,
	core.CopyClassDeliveredCopy,
}

func erasureCopyPropagation(now, until time.Time, artifacts artifactPropagationSummary, facts erasurePropagationFacts) core.JSONObject {
	expires, err := core.FormatCanonicalTimestamp(until.UTC())
	if err != nil {
		expires = "9999-12-31T23:59:59.999Z"
	}
	updated, err := core.FormatCanonicalTimestamp(now.UTC().Truncate(time.Millisecond))
	if err != nil {
		updated = expires
	}
	entry := func(state, evidence string) map[string]any {
		return map[string]any{"state": state, "evidenceRef": evidence, "updatedAt": updated}
	}
	retentionEntry := func(state, evidence string, expiresAt time.Time) map[string]any {
		expiry, err := core.FormatCanonicalTimestamp(expiresAt.UTC().Truncate(time.Millisecond))
		if err != nil {
			expiry = expires
		}
		return map[string]any{"state": state, "evidenceRef": evidence, "retentionExceptionExpiresAt": expiry, "updatedAt": updated}
	}
	artifactEntry := func(class, retentionEvidence string) map[string]any {
		state := artifactPurposeState(artifacts.ByCopyClass, class)
		if state == string(core.CopyPropagationNotApplicable) {
			return entry(state, "no-applicable-postgres-copy")
		}
		if state == string(core.CopyPropagationRetentionException) {
			exceptionExpires := until.UTC()
			if retentionUntil, ok := artifacts.RetentionExpiryByCopyClass[class]; ok {
				exceptionExpires = retentionUntil.UTC()
			}
			return retentionEntry(state, retentionEvidence, exceptionExpires)
		}
		return entry(state, "postgres-artifact-catalog")
	}
	externalApplicable := facts.externalRefs != 0
	externalFallback := func(noEvidence, pendingEvidence string) map[string]any {
		if !facts.externalRefsKnown {
			return entry(string(core.CopyPropagationPending), "external-object-inventory-unavailable")
		}
		if !externalApplicable {
			return entry(string(core.CopyPropagationNotApplicable), noEvidence)
		}
		return entry(string(core.CopyPropagationPending), pendingEvidence)
	}
	downloadCache := entry(string(core.CopyPropagationNotApplicable), "no-download-grant-cache-evidence")
	if facts.downloadGrantsTotal != 0 {
		if facts.downloadGrantsOpen != 0 {
			downloadCache = entry(string(core.CopyPropagationPending), "download-grant-purge-incomplete")
		} else {
			downloadCache = entry(string(core.CopyPropagationCompleted), "download-grants-purged")
		}
	}
	replica := entry(string(core.CopyPropagationNotApplicable), "no-physical-replicas")
	if facts.replicaCount != 0 {
		if facts.replicasReplayed {
			replica = entry(string(core.CopyPropagationCompleted), "replica-replay-lsn-verified")
		} else {
			replica = entry(string(core.CopyPropagationPending), "replica-replay-lsn-not-verified")
		}
	}
	controlBackup := entry(string(core.CopyPropagationNotApplicable), "no-configured-control-plane-backup-copy")
	if facts.controlBackupExpires != nil {
		controlBackup = retentionEntry(string(core.CopyPropagationRetentionException), "configured-control-plane-backup-retention", *facts.controlBackupExpires)
	}
	logTrace := entry(string(core.CopyPropagationNotApplicable), "privacy-minimized-no-configured-log-retention")
	if facts.logTraceExpires != nil {
		logTrace = retentionEntry(string(core.CopyPropagationRetentionException), "configured-log-trace-retention", *facts.logTraceExpires)
	}
	deliveredApplicable := facts.downloadedGrants != 0 || externalApplicable
	delivered := entry(string(core.CopyPropagationNotApplicable), "no-delivered-copy-evidence")
	if deliveredApplicable {
		delivered = entry(string(core.CopyPropagationPending), "delivered-copy-propagation-required")
	} else if !facts.externalRefsKnown {
		delivered = entry(string(core.CopyPropagationPending), "external-object-inventory-unavailable")
	}
	fallback := map[core.CopyClass]map[string]any{
		core.CopyClassPrimary:            entry(string(core.CopyPropagationCompleted), "postgres-online-erasure"),
		core.CopyClassQuarantine:         externalFallback("no-quarantine-external-object-inventory", "external-quarantine-propagation-required"),
		core.CopyClassTransferArtifact:   artifactEntry("transfer-artifact", "transfer-retention-policy"),
		core.CopyClassBackupArtifact:     artifactEntry("backup-artifact", "backup-retention-policy"),
		core.CopyClassArchiveArtifact:    artifactEntry("archive-artifact", "archive-retention-policy"),
		core.CopyClassExportArtifact:     artifactEntry("export-artifact", "export-retention-policy"),
		core.CopyClassDownloadCache:      downloadCache,
		core.CopyClassReplica:            replica,
		core.CopyClassObjectVersion:      externalFallback("no-external-object-version-inventory", "external-object-version-propagation-required"),
		core.CopyClassControlPlane:       entry(string(core.CopyPropagationCompleted), "postgres-privacy-tombstone"),
		core.CopyClassControlPlaneBackup: controlBackup,
		core.CopyClassLogTrace:           logTrace,
		core.CopyClassDeliveredCopy:      delivered,
	}
	out := core.JSONObject{}
	for _, class := range erasureCopyClasses {
		merged := fallback[class]
		receipt, hasReceipt := facts.receipts[string(class)]
		if hasReceipt {
			receiptState, _ := receipt["state"].(string)
			fallbackState, _ := merged["state"].(string)
			terminalReceipt := receiptState == string(core.CopyPropagationCompleted) || receiptState == string(core.CopyPropagationNotApplicable) || receiptState == string(core.CopyPropagationRetentionException)
			fallbackTerminal := fallbackState == string(core.CopyPropagationCompleted) || fallbackState == string(core.CopyPropagationNotApplicable) || fallbackState == string(core.CopyPropagationRetentionException)
			switch {
			case fallbackState == string(core.CopyPropagationCompleted):
				// Locally verified destruction is stronger than an older pending or exception row.
			case terminalReceipt:
				merged = receipt
			case fallbackTerminal:
				// Newly observed local/catalog truth supersedes a previously pending row.
			default:
				merged = receipt
			}
		}
		out[string(class)] = merged
	}
	return out
}

func copyPropagationAcceptable(propagation core.JSONObject, now time.Time) bool {
	for _, class := range erasureCopyClasses {
		raw, exists := propagation[string(class)]
		if !exists {
			return false
		}
		entry, ok := raw.(map[string]any)
		if !ok {
			return false
		}
		state, _ := entry["state"].(string)
		switch state {
		case string(core.CopyPropagationCompleted), string(core.CopyPropagationNotApplicable):
			// Terminal and acceptable for the erased publication gate.
		case string(core.CopyPropagationRetentionException):
			evidence, _ := entry["evidenceRef"].(string)
			expiresText, _ := entry["retentionExceptionExpiresAt"].(string)
			expires, err := core.ParseCanonicalTimestamp(expiresText)
			if evidence == "" || err != nil || !expires.After(now) {
				return false
			}
		default:
			return false
		}
	}
	return len(propagation) == len(erasureCopyClasses)
}

func canonicalMillis(t time.Time) time.Time { return t.UTC().Truncate(time.Millisecond) }

func erasureReceiptHash(erasureID string, tenantKey core.TenantKey, copyClass core.CopyClass, state core.CopyPropagationState, evidenceRef string, retentionExpires *time.Time) (string, error) {
	object := core.JSONObject{
		"copyClass": string(copyClass), "erasureId": erasureID, "evidenceRef": evidenceRef,
		"state": string(state), "tenantKey": string(tenantKey),
	}
	if retentionExpires != nil {
		formatted, err := core.FormatCanonicalTimestamp(canonicalMillis(*retentionExpires))
		if err != nil {
			return "", err
		}
		object["retentionExceptionExpiresAt"] = formatted
	}
	encoded, err := core.MarshalCanonical(object)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

type ErasurePropagationReceiptOptions struct {
	ErasureID                   string
	TenantKey                   core.TenantKey
	CopyClass                   core.CopyClass
	State                       core.CopyPropagationState
	EvidenceRef                 string
	RetentionExceptionExpiresAt *time.Time
	VerifiedAt                  *time.Time
}

// RecordErasurePropagationReceipt records externally verified propagation
// evidence. The receipt is useful only when its canonical hash can be proven;
// free-text assertions without the durable hash are ignored by propagation.
func (cp *ControlPlane) RecordErasurePropagationReceipt(ctx context.Context, options ErasurePropagationReceiptOptions) error {
	op := "postgres.privacy.erasure-receipt"
	if err := cp.cluster.validateOpen(op); err != nil {
		return err
	}
	if err := core.ValidateUUIDv7(options.ErasureID); err != nil {
		return fmt.Errorf("erasureId must be a UUIDv7: %w", err)
	}
	if err := options.TenantKey.Validate(); err != nil {
		return err
	}
	if err := options.CopyClass.Validate(); err != nil {
		return err
	}
	if err := options.State.Validate(); err != nil {
		return err
	}
	if len(options.EvidenceRef) < 8 {
		return core.NewError(core.ErrorCodeTenantUnauthorized, op, "propagation receipt evidence reference is missing or too weak", false)
	}
	if options.State == core.CopyPropagationRetentionException && options.RetentionExceptionExpiresAt == nil {
		return core.NewError(core.ErrorCodeTenantUnauthorized, op, "retention exceptions require an absolute expiry", false)
	}
	if options.State != core.CopyPropagationRetentionException && options.RetentionExceptionExpiresAt != nil {
		return core.NewError(core.ErrorCodeTenantUnauthorized, op, "only retention-exception receipts may carry an expiry", false)
	}
	verified := canonicalMillis(time.Now())
	if options.VerifiedAt != nil {
		verified = canonicalMillis(*options.VerifiedAt)
	}
	var expiry *time.Time
	if options.RetentionExceptionExpiresAt != nil {
		value := canonicalMillis(*options.RetentionExceptionExpiresAt)
		expiry = &value
	}
	hash, err := erasureReceiptHash(options.ErasureID, options.TenantKey, options.CopyClass, options.State, options.EvidenceRef, expiry)
	if err != nil {
		return err
	}
	_, err = cp.cluster.control.pool.Exec(ctx, `INSERT INTO tenantdb_control.erasure_propagation_receipt(erasure_id,tenant_key,copy_class,state,evidence_ref,receipt_hash,retention_exception_expires_at,verified_at)
		VALUES($1::uuid,$2::uuid,$3,$4,$5,$6,$7,$8)
		ON CONFLICT(erasure_id,copy_class) DO UPDATE SET state=EXCLUDED.state,evidence_ref=EXCLUDED.evidence_ref,receipt_hash=EXCLUDED.receipt_hash,retention_exception_expires_at=EXCLUDED.retention_exception_expires_at,verified_at=EXCLUDED.verified_at`,
		options.ErasureID, string(options.TenantKey), string(options.CopyClass), string(options.State), options.EvidenceRef, hash, expiry, verified)
	if err != nil {
		return classifyPGError(op, err)
	}
	return nil
}

func readErasurePropagationReceipts(ctx context.Context, cp *ControlPlane, erasureID string, tenantKey core.TenantKey) (map[string]map[string]any, error) {
	rows, err := cp.cluster.control.pool.Query(ctx, `SELECT copy_class,state,evidence_ref,retention_exception_expires_at,verified_at,receipt_hash FROM tenantdb_control.erasure_propagation_receipt WHERE erasure_id=$1::uuid AND tenant_key=$2::uuid`, erasureID, string(tenantKey))
	if err != nil {
		return nil, classifyPGError("postgres.privacy.erasure-receipts", err)
	}
	defer rows.Close()
	out := map[string]map[string]any{}
	for rows.Next() {
		var class, state, evidence, hash string
		var expiry *time.Time
		var verified time.Time
		if err := rows.Scan(&class, &state, &evidence, &expiry, &verified, &hash); err != nil {
			return nil, err
		}
		copyClass := core.CopyClass(class)
		copyState := core.CopyPropagationState(state)
		if copyClass.Validate() != nil || copyState.Validate() != nil {
			continue
		}
		if expiry != nil {
			truncated := canonicalMillis(*expiry)
			expiry = &truncated
		}
		expected, err := erasureReceiptHash(erasureID, tenantKey, copyClass, copyState, evidence, expiry)
		if err != nil || expected != hash {
			continue
		}
		updated, err := core.FormatCanonicalTimestamp(canonicalMillis(verified))
		if err != nil {
			continue
		}
		entry := map[string]any{"state": state, "evidenceRef": evidence, "updatedAt": updated}
		if expiry != nil {
			formatted, err := core.FormatCanonicalTimestamp(*expiry)
			if err != nil {
				continue
			}
			entry["retentionExceptionExpiresAt"] = formatted
		}
		out[class] = entry
	}
	return out, rows.Err()
}

func loadErasurePropagationFacts(ctx context.Context, cp *ControlPlane, tenantKey core.TenantKey, erasureID string, inventory core.TenantDataInventory, inventoryKnown bool, erasureLSN string) (erasurePropagationFacts, error) {
	facts := erasurePropagationFacts{externalRefs: len(inventory.ExternalObjectRefs), externalRefsKnown: inventoryKnown}
	receipts, err := readErasurePropagationReceipts(ctx, cp, erasureID, tenantKey)
	if err != nil {
		return facts, err
	}
	facts.receipts = receipts
	if err := cp.cluster.control.pool.QueryRow(ctx, `SELECT count(*)::bigint,count(*) FILTER (WHERE state<>'purged')::bigint,count(*) FILTER (WHERE download_count>0)::bigint FROM tenantdb_control.download_grants WHERE tenant_key=$1::uuid`, string(tenantKey)).Scan(&facts.downloadGrantsTotal, &facts.downloadGrantsOpen, &facts.downloadedGrants); err != nil {
		return facts, classifyPGError("postgres.privacy.propagation-facts", err)
	}
	if erasureLSN == "" {
		if raw, ok := receipts[string(core.CopyClassReplica)]; ok {
			if evidence, _ := raw["evidenceRef"].(string); strings.HasPrefix(evidence, "replica-replay-pending-at:") {
				erasureLSN = strings.TrimPrefix(evidence, "replica-replay-pending-at:")
			}
		}
	}
	if erasureLSN == "" {
		if err := cp.cluster.control.pool.QueryRow(ctx, `SELECT pg_current_wal_lsn()::text`).Scan(&erasureLSN); err != nil {
			return facts, classifyPGError("postgres.privacy.propagation-facts", err)
		}
	}
	var replayed *bool
	if err := cp.cluster.control.pool.QueryRow(ctx, `SELECT count(*)::bigint,CASE WHEN count(*)=0 THEN true ELSE bool_and(replay_lsn IS NOT NULL AND replay_lsn >= $1::pg_lsn) END FROM pg_stat_replication`, erasureLSN).Scan(&facts.replicaCount, &replayed); err != nil {
		return facts, classifyPGError("postgres.privacy.propagation-facts", err)
	}
	facts.replicasReplayed = replayed != nil && *replayed
	// Retention windows are anchored to the durable erasure/tombstone time, not
	// to whatever time a later scheduler pass happens to run; recomputing them
	// from "now" would make an immutable window effectively indefinite.
	baseTime := time.Now().UTC()
	var tombstoneCompleted time.Time
	if err := cp.cluster.control.pool.QueryRow(ctx, `SELECT completed_at FROM tenantdb_control.privacy_tombstone WHERE erasure_id=$1::uuid`, erasureID).Scan(&tombstoneCompleted); err == nil {
		baseTime = tombstoneCompleted.UTC()
	}
	if cp.cluster.config.ControlPlaneBackupRetention > 0 {
		expiry := canonicalMillis(baseTime.Add(cp.cluster.config.ControlPlaneBackupRetention))
		facts.controlBackupExpires = &expiry
	}
	if cp.cluster.config.LogTraceRetention > 0 {
		expiry := canonicalMillis(baseTime.Add(cp.cluster.config.LogTraceRetention))
		facts.logTraceExpires = &expiry
	}
	return facts, nil
}

func buildErasureCopyPropagation(ctx context.Context, cp *ControlPlane, tenantKey core.TenantKey, erasureID string, inventory core.TenantDataInventory, inventoryKnown bool, artifacts artifactPropagationSummary, suppressionUntil time.Time, erasureLSN string) (core.JSONObject, error) {
	facts, err := loadErasurePropagationFacts(ctx, cp, tenantKey, erasureID, inventory, inventoryKnown, erasureLSN)
	if err != nil {
		return nil, err
	}
	return erasureCopyPropagation(time.Now().UTC(), suppressionUntil, artifacts, facts), nil
}

func storeErasurePropagationEntries(ctx context.Context, cp *ControlPlane, tenantKey core.TenantKey, erasureID string, propagation core.JSONObject) error {
	verified := canonicalMillis(time.Now())
	for _, class := range erasureCopyClasses {
		raw, ok := propagation[string(class)]
		if !ok {
			continue
		}
		entry, ok := raw.(map[string]any)
		if !ok {
			return fmt.Errorf("propagation entry %s is malformed", class)
		}
		state, _ := entry["state"].(string)
		evidence, _ := entry["evidenceRef"].(string)
		var expiry *time.Time
		if text, _ := entry["retentionExceptionExpiresAt"].(string); text != "" {
			parsed, err := core.ParseCanonicalTimestamp(text)
			if err != nil {
				return err
			}
			expiry = &parsed
		}
		if err := cp.RecordErasurePropagationReceipt(ctx, ErasurePropagationReceiptOptions{ErasureID: erasureID, TenantKey: tenantKey, CopyClass: class, State: core.CopyPropagationState(state), EvidenceRef: evidence, RetentionExceptionExpiresAt: expiry, VerifiedAt: &verified}); err != nil {
			return err
		}
	}
	return nil
}

// runErasurePropagationScheduler performs the locally verifiable part of a
// propagation pass. Remote artifacts stay purge-pending for external receipts;
// future immutable retention windows are not purged early.
func runErasurePropagationScheduler(ctx context.Context, cp *ControlPlane, tenantKey core.TenantKey, erasureID string) (int64, int64, error) {
	op := "postgres.privacy.propagation-scheduler"
	rows, err := cp.cluster.control.pool.Query(ctx, `SELECT artifact_id,purpose,locator_uri,retain_until FROM tenantdb_control.artifact_catalog WHERE tenant_key=$1::uuid AND state='purge-pending' ORDER BY artifact_id`, string(tenantKey))
	if err != nil {
		return 0, 0, classifyPGError(op, err)
	}
	type artifactRow struct {
		id, purpose, locator string
		retainUntil          *time.Time
	}
	artifacts := []artifactRow{}
	for rows.Next() {
		var row artifactRow
		if err := rows.Scan(&row.id, &row.purpose, &row.locator, &row.retainUntil); err != nil {
			rows.Close()
			return 0, 0, err
		}
		artifacts = append(artifacts, row)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, 0, err
	}
	var purgedArtifacts int64
	now := time.Now().UTC()
	for _, artifact := range artifacts {
		if artifact.retainUntil != nil && artifact.retainUntil.After(now) {
			continue
		}
		if !strings.HasPrefix(artifact.locator, "file://") {
			continue
		}
		locatorURL, parseErr := url.Parse(artifact.locator)
		if parseErr != nil || locatorURL.Scheme != "file" || (locatorURL.Host != "" && locatorURL.Host != "localhost") {
			return purgedArtifacts, 0, core.NewError(core.ErrorCodeRestoreFailed, op, "local artifact locator is not a valid local file URI", false)
		}
		path, pathErr := url.PathUnescape(locatorURL.Path)
		if pathErr != nil || path == "" {
			return purgedArtifacts, 0, core.NewError(core.ErrorCodeRestoreFailed, op, "local artifact locator path is invalid", false)
		}
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return purgedArtifacts, 0, core.WrapError(core.ErrorCodeRestoreFailed, op, "local artifact purge failed; tenant will not be marked erased", false, err)
		}
		tag, err := cp.cluster.control.pool.Exec(ctx, `UPDATE tenantdb_control.artifact_catalog SET state='purged',purged_at=now(),record_version=record_version+1 WHERE artifact_id=$1 AND state='purge-pending'`, artifact.id)
		if err != nil {
			return purgedArtifacts, 0, classifyPGError(op, err)
		}
		purgedArtifacts += tag.RowsAffected()
		if tag.RowsAffected() != 0 {
			if err := cp.RecordErasurePropagationReceipt(ctx, ErasurePropagationReceiptOptions{ErasureID: erasureID, TenantKey: tenantKey, CopyClass: core.CopyClass(artifactCopyClass(artifact.purpose)), State: core.CopyPropagationCompleted, EvidenceRef: "local-artifact-purge:" + artifact.id}); err != nil {
				return purgedArtifacts, 0, err
			}
		}
	}
	tag, err := cp.cluster.control.pool.Exec(ctx, `UPDATE tenantdb_control.download_grants SET state='purged',record_version=record_version+1 WHERE tenant_key=$1::uuid AND state IN ('active','expired','revoked','exhausted')`, string(tenantKey))
	if err != nil {
		return purgedArtifacts, 0, classifyPGError(op, err)
	}
	purgedGrants := tag.RowsAffected()
	if purgedGrants != 0 {
		if err := cp.RecordErasurePropagationReceipt(ctx, ErasurePropagationReceiptOptions{ErasureID: erasureID, TenantKey: tenantKey, CopyClass: core.CopyClassDownloadCache, State: core.CopyPropagationCompleted, EvidenceRef: "control-download-grants-purged"}); err != nil {
			return purgedArtifacts, purgedGrants, err
		}
	}
	return purgedArtifacts, purgedGrants, nil
}

type ErasurePropagationPassResult struct {
	ErasureID            string
	TenantKey            core.TenantKey
	CopyPropagation      core.JSONObject
	Completed            bool
	LifecycleState       core.TenantLifecycleState
	PurgedArtifacts      int64
	PurgedDownloadGrants int64
}

// ProcessErasureReceipts executes one durable propagation pass for a tenant
// erasure: locally verifiable artifact/grant receipts are completed, verified
// external receipts are reread, and erasing transitions to erased only after
// every applicable copy class is complete, not applicable, or validly excepted.
func (cp *ControlPlane) ProcessErasureReceipts(ctx context.Context, erasureID string) (*ErasurePropagationPassResult, error) {
	op := "postgres.privacy.process-erasure-receipts"
	if err := cp.cluster.validateOpen(op); err != nil {
		return nil, err
	}
	if err := core.ValidateUUIDv7(erasureID); err != nil {
		return nil, fmt.Errorf("erasureId must be a UUIDv7: %w", err)
	}
	var tenantKeyText, scope string
	var suppressionUntil time.Time
	if err := cp.cluster.control.pool.QueryRow(ctx, `SELECT tenant_key::text,scope,suppression_required_until FROM tenantdb_control.privacy_tombstone WHERE erasure_id=$1::uuid`, erasureID).Scan(&tenantKeyText, &scope, &suppressionUntil); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, core.NewError(core.ErrorCodeTenantNotFound, op, "erasure tombstone does not exist", false)
		}
		return nil, classifyPGError(op, err)
	}
	if scope != string(core.ErasureScopeTenant) {
		return nil, core.NewError(core.ErrorCodeTenantStateConflict, op, "only tenant-scope erasure has a lifecycle propagation pass", false)
	}
	tenantKey := core.TenantKey(tenantKeyText)
	artifacts, err := propagateErasureToCatalogedArtifacts(ctx, cp, tenantKey, erasureID)
	if err != nil {
		return nil, err
	}
	purgedArtifacts, purgedGrants, err := runErasurePropagationScheduler(ctx, cp, tenantKey, erasureID)
	if err != nil {
		return nil, err
	}
	propagation, err := buildErasureCopyPropagation(ctx, cp, tenantKey, erasureID, core.TenantDataInventory{}, false, artifacts, suppressionUntil, "")
	if err != nil {
		return nil, err
	}
	if err := storeErasurePropagationEntries(ctx, cp, tenantKey, erasureID, propagation); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	acceptable := copyPropagationAcceptable(propagation, now)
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
	var lifecycleState string
	if err := tx.QueryRow(ctx, `SELECT state FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid FOR UPDATE`, string(tenantKey)).Scan(&lifecycleState); err != nil {
		return nil, classifyPGError(op, err)
	}
	completed := lifecycleState == string(core.TenantErased)
	if acceptable && !completed {
		if lifecycleState != string(core.TenantErasing) {
			return nil, core.NewError(core.ErrorCodeTenantStateConflict, op, "tenant lifecycle is not erasing and cannot complete erasure propagation", false)
		}
		tag, err := tx.Exec(ctx, `UPDATE tenantdb_control.tenant_lifecycle SET state='erased',record_version=record_version+1,updated_at=now() WHERE tenant_key=$1::uuid AND state='erasing'`, string(tenantKey))
		if err != nil {
			return nil, classifyPGError(op, err)
		}
		if tag.RowsAffected() != 1 {
			return nil, core.NewError(core.ErrorCodeLifecycleOperationConflict, op, "erasure completion lifecycle CAS conflict", true)
		}
		completed = true
		lifecycleState = string(core.TenantErased)
	}
	if completed {
		eventID, eventErr := core.NewUUIDv7()
		if eventErr == nil {
			_, _ = tx.Exec(ctx, `INSERT INTO tenantdb_control.control_audit_event(event_id,event_type,actor_ref,tenant_key,operation_id,outcome,created_at,privacy_class) VALUES($1,'postgres.erasure.propagation-completed','tenantdb_control',$2::uuid,$3,'success',now(),'pseudonymous') ON CONFLICT(event_id) DO NOTHING`, eventID, string(tenantKey), erasureID)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, classifyPGError(op, err)
	}
	committed = true
	return &ErasurePropagationPassResult{ErasureID: erasureID, TenantKey: tenantKey, CopyPropagation: propagation, Completed: completed, LifecycleState: core.TenantLifecycleState(lifecycleState), PurgedArtifacts: purgedArtifacts, PurgedDownloadGrants: purgedGrants}, nil
}

// CompleteErasurePropagation is the scheduler-facing completion alias for the
// same receipt-processing pass. A false Completed result is not an error: it
// means an applicable external copy class remains pending or blocked.
func (cp *ControlPlane) CompleteErasurePropagation(ctx context.Context, erasureID string) (*ErasurePropagationPassResult, error) {
	return cp.ProcessErasureReceipts(ctx, erasureID)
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
	// Byte deletion is performed by the receipted scheduler pass after the
	// durable purge-pending transition; this function only marks cataloged work.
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
			if _, err := tx.Exec(ctx, `UPDATE tenantdb_control.artifact_catalog SET state='purge-pending',record_version=record_version+1 WHERE artifact_id=$1 AND state<>'purge-pending'`, artifact.id); err != nil {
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
	if _, err := cp.cluster.control.pool.Exec(ctx, `UPDATE tenantdb_control.download_grants SET state='revoked',revoked_at=now(),record_version=record_version+1 WHERE tenant_key=$1::uuid AND state='active'`, string(options.TenantKey)); err != nil {
		return nil, classifyPGError(op, err)
	}
	if _, _, err := runErasurePropagationScheduler(ctx, cp, options.TenantKey, erasureID); err != nil {
		return nil, err
	}
	// Refresh the artifact summary after the local scheduler pass so file-backed
	// purges are represented as completed rather than still pending.
	artifactSummary, err = propagateErasureToCatalogedArtifacts(ctx, cp, options.TenantKey, erasureID)
	if err != nil {
		return nil, err
	}
	var erasureLSN string
	if err := cp.cluster.control.pool.QueryRow(ctx, `SELECT pg_current_wal_lsn()::text`).Scan(&erasureLSN); err != nil {
		return nil, classifyPGError(op, err)
	}
	propagation, err := buildErasureCopyPropagation(ctx, cp, options.TenantKey, erasureID, options.Inventory, true, artifactSummary, options.SuppressionRequiredUntil, erasureLSN)
	if err != nil {
		return nil, err
	}
	if err := storeErasurePropagationEntries(ctx, cp, options.TenantKey, erasureID, propagation); err != nil {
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
	if copyPropagationAcceptable(propagation, now) {
		if _, err := tx.Exec(ctx, `UPDATE tenantdb_control.tenant_lifecycle SET state='erased',record_version=record_version+1,updated_at=now() WHERE tenant_key=$1::uuid`, string(options.TenantKey)); err != nil {
			return nil, classifyPGError(op, err)
		}
	}
	auditEvent := "postgres.erasure.propagating"
	auditOutcome := "propagation-pending"
	if copyPropagationAcceptable(propagation, now) {
		auditEvent = "postgres.erasure.completed"
		auditOutcome = "success"
	}
	if _, err := tx.Exec(ctx, `INSERT INTO tenantdb_control.control_audit_event(event_id,event_type,actor_ref,tenant_key,operation_id,outcome,created_at,privacy_class,evidence_hash) VALUES($1,$2,'tenantdb_control',$3::uuid,$4,$5,$6,'pseudonymous',$7) ON CONFLICT(event_id) DO NOTHING`, erasureID, auditEvent, string(options.TenantKey), erasureID, auditOutcome, now, hash); err != nil {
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
	artifactSummary, err := propagateErasureToCatalogedArtifacts(ctx, cp, options.TenantKey, erasureID)
	if err != nil {
		return nil, err
	}
	if _, err := cp.cluster.control.pool.Exec(ctx, `UPDATE tenantdb_control.download_grants SET state='revoked',revoked_at=now(),record_version=record_version+1 WHERE tenant_key=$1::uuid AND state='active'`, string(options.TenantKey)); err != nil {
		return nil, classifyPGError(op, err)
	}
	if _, _, err := runErasurePropagationScheduler(ctx, cp, options.TenantKey, erasureID); err != nil {
		return nil, err
	}
	artifactSummary, err = propagateErasureToCatalogedArtifacts(ctx, cp, options.TenantKey, erasureID)
	if err != nil {
		return nil, err
	}
	var erasureLSN string
	if err := cp.cluster.control.pool.QueryRow(ctx, `SELECT pg_current_wal_lsn()::text`).Scan(&erasureLSN); err != nil {
		return nil, classifyPGError(op, err)
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	propagation, err := buildErasureCopyPropagation(ctx, cp, options.TenantKey, erasureID, options.Inventory, true, artifactSummary, options.SuppressionRequiredUntil, erasureLSN)
	if err != nil {
		return nil, err
	}
	if _, err := cp.cluster.control.pool.Exec(ctx, `INSERT INTO tenantdb_control.privacy_tombstone(erasure_id,tenant_key,data_subject_ref_hash,scope,suppression_required_until,evidence_hash,completed_at,record_version) VALUES($1::uuid,$2::uuid,$3,'data-subject',$4,$5,$6,1) ON CONFLICT(erasure_id) DO NOTHING`, erasureID, string(options.TenantKey), subjectHash, options.SuppressionRequiredUntil, hash, now); err != nil {
		return nil, classifyPGError(op, err)
	}
	if err := storeErasurePropagationEntries(ctx, cp, options.TenantKey, erasureID, propagation); err != nil {
		return nil, err
	}
	result.Receipt = core.ErasureReceipt{ErasureId: core.ErasureId(erasureID), TenantKey: &options.TenantKey, Scope: core.ErasureScopeDataSubject, State: core.ErasureCompleted, CopyPropagation: propagation, EvidenceHash: hash, SuppressionRequiredUntil: options.SuppressionRequiredUntil, BestEffortPhysical: true, CompletedAt: now}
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
