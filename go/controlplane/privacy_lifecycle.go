package controlplane

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
)

func canonicalTimestamp(t time.Time) string {
	return t.UTC().Truncate(time.Millisecond).Format("2006-01-02T15:04:05.000Z")
}

func propagationEntry(state core.CopyPropagationState, evidenceRef string, now time.Time) map[string]any {
	entry := map[string]any{"state": string(state), "updatedAt": canonicalTimestamp(now)}
	if evidenceRef != "" {
		entry["evidenceRef"] = evidenceRef
	}
	return entry
}

func initialCopyPropagation(now time.Time) core.JSONObject {
	return core.JSONObject{
		string(core.CopyClassPrimary):            propagationEntry(core.CopyPropagationPending, "", now),
		string(core.CopyClassQuarantine):         propagationEntry(core.CopyPropagationPending, "", now),
		string(core.CopyClassTransferArtifact):   propagationEntry(core.CopyPropagationPending, "", now),
		string(core.CopyClassBackupArtifact):     propagationEntry(core.CopyPropagationPending, "", now),
		string(core.CopyClassArchiveArtifact):    propagationEntry(core.CopyPropagationPending, "", now),
		string(core.CopyClassExportArtifact):     propagationEntry(core.CopyPropagationPending, "", now),
		string(core.CopyClassDownloadCache):      propagationEntry(core.CopyPropagationNotApplicable, "standalone-no-download-cache", now),
		string(core.CopyClassReplica):            propagationEntry(core.CopyPropagationNotApplicable, "standalone-no-replicas", now),
		string(core.CopyClassObjectVersion):      propagationEntry(core.CopyPropagationNotApplicable, "localfs-no-object-versions", now),
		string(core.CopyClassControlPlane):       propagationEntry(core.CopyPropagationNotApplicable, "registry-minimized-no-tenant-rows", now),
		string(core.CopyClassControlPlaneBackup): propagationEntry(core.CopyPropagationNotApplicable, "standalone-no-control-plane-backup", now),
		string(core.CopyClassLogTrace):           propagationEntry(core.CopyPropagationNotApplicable, "redacted-observability", now),
		string(core.CopyClassDeliveredCopy):      propagationEntry(core.CopyPropagationNotApplicable, "application-delivery-duty", now),
	}
}

type artifactLegalException struct {
	legalHoldID string
	expiresAt   *time.Time
}

func unresolvedLegalHoldExpiry() time.Time {
	return time.Date(9999, 12, 31, 23, 59, 59, 999000000, time.UTC)
}

func legalHoldRecordUnreadable(hold *core.LegalHold, expectedID string) bool {
	if hold == nil || hold.LegalHoldId != expectedID || hold.ExpiresAt.IsZero() {
		return true
	}
	if err := hold.Validate(); err != nil {
		return true
	}
	return hold.State.Validate() != nil
}

func (s *Standalone) artifactLegalHoldException(ctx context.Context, artifact core.ArtifactRecord, now time.Time) *artifactLegalException {
	if artifact.LegalHoldId == nil || *artifact.LegalHoldId == "" {
		return nil
	}
	legalHoldID := *artifact.LegalHoldId
	hold, holdErr := s.Store.GetLegalHold(ctx, legalHoldID)
	if holdErr != nil || legalHoldRecordUnreadable(hold, legalHoldID) {
		expiresAt := unresolvedLegalHoldExpiry()
		return &artifactLegalException{legalHoldID: legalHoldID, expiresAt: &expiresAt}
	}
	if hold.State != core.LegalHoldActive || !now.Before(hold.ExpiresAt) {
		return nil
	}
	expiresAt := hold.ExpiresAt.UTC().Truncate(time.Millisecond)
	return &artifactLegalException{legalHoldID: legalHoldID, expiresAt: &expiresAt}
}

func copyPropagationEntryCopy(value any, now time.Time) map[string]any {
	entry, _ := value.(map[string]any)
	if entry == nil {
		if object, ok := value.(core.JSONObject); ok {
			entry = map[string]any(object)
		}
	}
	copyEntry := make(map[string]any, len(entry)+1)
	for key, item := range entry {
		copyEntry[key] = item
	}
	copyEntry["updatedAt"] = canonicalTimestamp(now)
	return copyEntry
}

// finalCopyPropagation records only work this implementation actually proved.
// In particular, shared-file QUERY primary storage is never marked bit-erased:
// freelist/WAL/shared-file remnants can remain after inventory row deletion.
// Artifact classes are completed only when tenant-scoped artifacts of that
// class existed and were purged; active legal holds become explicit retention
// exceptions with evidence and expiry rather than silent retention.
func finalCopyPropagation(input core.JSONObject, isolation core.IsolationMode, scope core.ErasureScope, now time.Time, artifacts []core.ArtifactRecord, quarantineEvidence bool, legalExceptions map[core.ArtifactId]artifactLegalException) core.JSONObject {
	artifactState := func(purposes ...core.ArtifactPurpose) map[string]any {
		relevant := make([]core.ArtifactRecord, 0)
		for _, artifact := range artifacts {
			for _, purpose := range purposes {
				if artifact.Purpose == purpose {
					relevant = append(relevant, artifact)
					break
				}
			}
		}
		entry := propagationEntry(core.CopyPropagationNotApplicable, "", now)
		if len(relevant) == 0 {
			return entry
		}
		for _, artifact := range relevant {
			if exception, held := legalExceptions[artifact.ArtifactId]; held {
				entry = propagationEntry(core.CopyPropagationRetentionException, "legal-hold:"+exception.legalHoldID, now)
				if exception.expiresAt != nil {
					entry["retentionExceptionExpiresAt"] = canonicalTimestamp(*exception.expiresAt)
				}
				return entry
			}
		}
		return propagationEntry(core.CopyPropagationCompleted, "artifact-bytes-and-catalog-purged", now)
	}
	out := make(core.JSONObject, len(input))
	for class, value := range input {
		entry := copyPropagationEntryCopy(value, now)
		switch core.CopyClass(class) {
		case core.CopyClassPrimary:
			if isolation == core.IsolationSQLiteQuery {
				entry["state"] = string(core.CopyPropagationBlocked)
				entry["evidenceRef"] = "shared-query-file-requires-physical-rebuild"
			} else {
				entry["state"] = string(core.CopyPropagationCompleted)
				entry["evidenceRef"] = "primary-file-rebuilt-or-removed"
			}
		case core.CopyClassQuarantine:
			if quarantineEvidence {
				entry["state"] = string(core.CopyPropagationRetentionException)
				entry["evidenceRef"] = "operator-requested-quarantine-evidence"
				entry["retentionExceptionExpiresAt"] = canonicalTimestamp(now.Add(30 * 24 * time.Hour))
			} else {
				entry["state"] = string(core.CopyPropagationCompleted)
			}
		case core.CopyClassTransferArtifact:
			entry = artifactState(core.ArtifactPurposeMovementPrefetch, core.ArtifactPurposeMovementFinal)
		case core.CopyClassBackupArtifact:
			entry = artifactState(core.ArtifactPurposeBackup)
		case core.CopyClassArchiveArtifact:
			entry = artifactState(core.ArtifactPurposeArchive)
		case core.CopyClassExportArtifact:
			entry = artifactState(core.ArtifactPurposeExport)
		case core.CopyClassDownloadCache:
			entry["state"] = string(core.CopyPropagationCompleted)
			entry["evidenceRef"] = "download-grants-purged"
		case core.CopyClassObjectVersion:
			entry = artifactState(core.ArtifactPurposeBackup, core.ArtifactPurposeArchive, core.ArtifactPurposeExport)
		case core.CopyClassControlPlane:
			if scope == core.ErasureScopeTenant {
				entry["state"] = string(core.CopyPropagationCompleted)
				entry["evidenceRef"] = "tenant-minimized-erasure-tombstone-retained"
			} else {
				entry["state"] = string(core.CopyPropagationNotApplicable)
				entry["evidenceRef"] = "tenant-control-plane-retained-for-remaining-subjects"
			}
		}
		out[class] = entry
	}
	return out
}

func copyPropagationHasBlockedOrException(propagation core.JSONObject) bool {
	for _, value := range propagation {
		entry, _ := value.(map[string]any)
		if entry == nil {
			if object, ok := value.(core.JSONObject); ok {
				entry = map[string]any(object)
			}
		}
		state, _ := entry["state"].(string)
		if state == string(core.CopyPropagationBlocked) {
			return true
		}
		if state == string(core.CopyPropagationRetentionException) && entry["evidenceRef"] != "operator-requested-quarantine-evidence" {
			return true
		}
	}
	return false
}

func propagationEvidenceHash(propagation core.JSONObject) (string, error) {
	data, err := json.Marshal(propagation)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

// PurgeTenantArtifacts durably purges artifact payloads and revokes download
// grants for one already-deleted tenant without purging the tenant metadata
// record itself. force=true overrides artifact retention windows after the
// tenant has reached a terminal deletion state; legal holds always fail closed.
func (s *Standalone) PurgeTenantArtifacts(ctx context.Context, tenantKey core.TenantKey, actorRef, reason, idempotencyKey string, force bool) (*core.LifecycleOperationRecord, error) {
	opName := "controlplane.artifacts.purge"
	tenant, err := s.Store.GetTenantByKey(ctx, tenantKey)
	if err != nil {
		return nil, err
	}
	if tenant.State != core.TenantDeleted && tenant.State != core.TenantErased && tenant.State != core.TenantPurged {
		return nil, lifecycleError(opName, tenant.State)
	}
	if !force {
		page, listErr := s.Store.ListArtifacts(ctx, core.ArtifactFilter{TenantKey: &tenantKey}, core.PageRequest{})
		if listErr != nil {
			return nil, listErr
		}
		for _, artifact := range page.Items {
			if artifact.State == core.ArtifactStateAvailable && artifact.RetainUntil != nil && time.Now().Before(*artifact.RetainUntil) {
				return nil, core.NewError(core.ErrorCodeRetentionNotExpired, opName, "artifact retention has not expired", true)
			}
		}
	}
	operation, err := s.beginLifecycleOperation(ctx, tenantKey, core.LifecycleOperationPurge, idempotencyKey, actorRef, reason, tenant.State, core.JSONObject{})
	if err != nil {
		return nil, err
	}
	return s.runLifecycleOperation(ctx, operation, func(opCtx context.Context, operation *core.LifecycleOperationRecord) ([]core.ArtifactId, core.JSONObject, error) {
		checkpoint := operation.Checkpoint
		if checkpoint == nil {
			checkpoint = core.JSONObject{}
		}
		if err := s.purgeTenantArtifacts(opCtx, tenantKey, map[string]any{"operationId": string(operation.OperationId)}); err != nil {
			return nil, checkpoint, err
		}
		_ = s.emitAudit(opCtx, "tenant.artifacts.purged", actorRef, core.AuditOutcomeSuccess, core.AuditPrivacyControlPlaneConfidential, map[string]any{"operationId": string(operation.OperationId), "tenantKey": string(tenantKey)})
		return nil, checkpoint, nil
	})
}

func (s *Standalone) purgeTenantArtifacts(ctx context.Context, tenantKey core.TenantKey, evidence map[string]any) error {
	cursor := ""
	for {
		page, err := s.Store.ListArtifacts(ctx, core.ArtifactFilter{TenantKey: &tenantKey}, core.PageRequest{Cursor: cursor})
		if err != nil {
			return err
		}
		for _, artifact := range page.Items {
			if artifact.State == core.ArtifactStatePurged {
				continue
			}
			if s.artifactLegalHoldException(ctx, artifact, time.Now().UTC()) != nil {
				return core.NewError(core.ErrorCodeLegalHoldActive, "controlplane.artifact.purge", "artifact purge is blocked by legal hold", false)
			}
			deletionRequest := core.ArtifactDeletionRequest{Reason: "tenant-erasure-propagation", Evidence: evidence, IncludeVersions: true}
			receipt, err := s.Artifacts.DeleteArtifact(ctx, artifact.Locator, deletionRequest)
			if err != nil {
				return err
			}
			if receipt != nil && receipt.Blocked {
				return core.NewError(core.ErrorCodeLegalHoldActive, "controlplane.artifact.purge", "artifact deletion was blocked", false)
			}
			now := time.Now().UTC().Truncate(time.Millisecond)
			if _, err := s.Store.CompareAndSwapArtifact(ctx, artifact.ArtifactId, artifact.RecordVersion, core.Transition{TargetState: string(core.ArtifactStatePurged), Evidence: map[string]any{"purgedAt": canonicalTimestamp(now)}}); err != nil {
				reloaded, loadErr := s.Store.GetArtifactRecord(ctx, artifact.ArtifactId)
				if loadErr != nil || reloaded.State != core.ArtifactStatePurged {
					return err
				}
			}
			grantCursor := ""
			for {
				grants, err := s.Store.ListDownloadGrants(ctx, core.DownloadGrantFilter{TenantKey: &tenantKey, ExportId: &artifact.ArtifactId}, core.PageRequest{Cursor: grantCursor})
				if err != nil {
					return err
				}
				for _, grant := range grants.Items {
					if grant.State != core.DownloadGrantPurged {
						if _, err := s.Store.CompareAndSwapDownloadGrant(ctx, grant.GrantId, grant.RecordVersion, core.Transition{TargetState: string(core.DownloadGrantPurged)}); err != nil {
							reloaded, loadErr := s.Store.GetDownloadGrant(ctx, grant.GrantId)
							if loadErr != nil || reloaded.State != core.DownloadGrantPurged {
								return err
							}
						}
					}
				}
				if grants.NextCursor == "" {
					break
				}
				grantCursor = grants.NextCursor
			}
		}
		if page.NextCursor == "" {
			return nil
		}
		cursor = page.NextCursor
	}
}

// deleteArtifactForErasure propagates erasure to one cataloged artifact while
// preserving active legal holds as explicit evidence. Expired holds do not
// block propagation. A missing object is idempotently treated as deleted; the
// catalog is still advanced to purged.
func (s *Standalone) deleteArtifactForErasure(ctx context.Context, artifact core.ArtifactRecord, evidence map[string]any) (*artifactLegalException, error) {
	if activeHold := s.artifactLegalHoldException(ctx, artifact, time.Now().UTC()); activeHold != nil {
		return activeHold, nil
	}
	request := core.ArtifactDeletionRequest{Reason: "tenant-erasure-propagation", Evidence: evidence, IncludeVersions: true}
	receipt, err := s.Artifacts.DeleteArtifact(ctx, artifact.Locator, request)
	if err != nil {
		if !core.IsCode(err, core.ErrorCodeArtifactNotFound) {
			return nil, err
		}
	}
	if receipt != nil && receipt.Blocked {
		return nil, core.NewError(core.ErrorCodeLegalHoldActive, "controlplane.artifact.erasure", "artifact deletion was blocked", false)
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	if _, err := s.Store.CompareAndSwapArtifact(ctx, artifact.ArtifactId, artifact.RecordVersion, core.Transition{TargetState: string(core.ArtifactStatePurged), Evidence: map[string]any{"purgedAt": canonicalTimestamp(now)}}); err != nil {
		reloaded, loadErr := s.Store.GetArtifactRecord(ctx, artifact.ArtifactId)
		if loadErr != nil || reloaded.State != core.ArtifactStatePurged {
			return nil, err
		}
	}
	return nil, nil
}

func (s *Standalone) purgeTenantDownloadGrants(ctx context.Context, tenantKey core.TenantKey) error {
	cursor := ""
	for {
		grants, err := s.Store.ListDownloadGrants(ctx, core.DownloadGrantFilter{TenantKey: &tenantKey}, core.PageRequest{Cursor: cursor, Limit: ptr(500)})
		if err != nil {
			return err
		}
		for _, grant := range grants.Items {
			if grant.State == core.DownloadGrantPurged {
				continue
			}
			if _, err := s.Store.CompareAndSwapDownloadGrant(ctx, grant.GrantId, grant.RecordVersion, core.Transition{TargetState: string(core.DownloadGrantPurged)}); err != nil {
				reloaded, loadErr := s.Store.GetDownloadGrant(ctx, grant.GrantId)
				if loadErr != nil || reloaded.State != core.DownloadGrantPurged {
					return err
				}
			}
		}
		if grants.NextCursor == "" {
			return nil
		}
		cursor = grants.NextCursor
	}
}

func (s *Standalone) purgeQuarantineCopies(ctx context.Context, databaseID core.DatabaseId) error {
	root := filepath.Join(s.cfg.StorageRoot, "sqlite", "quarantine", string(databaseID))
	entries, err := os.ReadDir(root)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		if err := os.RemoveAll(filepath.Join(root, entry.Name())); err != nil {
			return err
		}
	}
	_ = os.Remove(root)
	if err := core.ContextError("controlplane.quarantine.purge", ctx.Err()); err != nil {
		return err
	}
	return nil
}

// ErasureOptions controls tenant/data-subject privacy erasure.
type ErasureOptions struct {
	Scope              core.ErasureScope
	DataSubjectRef     string
	Inventory          *core.TenantDataInventory
	SubjectColumns     map[string]string
	DueIn              time.Duration
	SuppressionFor     time.Duration
	QuarantineEvidence bool
	ActorRef           string
	Reason             string
}

type ErasureResult struct {
	Operation core.LifecycleOperationRecord
	Erasure   core.ErasureRecord
	Receipt   core.ErasureReceipt
}

func (s *Standalone) listTenantArtifactRecords(ctx context.Context, tenantKey core.TenantKey) ([]core.ArtifactRecord, error) {
	artifacts := make([]core.ArtifactRecord, 0)
	cursor := ""
	for {
		page, err := s.Store.ListArtifacts(ctx, core.ArtifactFilter{TenantKey: &tenantKey}, core.PageRequest{Cursor: cursor, Limit: ptr(500)})
		if err != nil {
			return nil, err
		}
		artifacts = append(artifacts, page.Items...)
		if page.NextCursor == "" {
			return artifacts, nil
		}
		cursor = page.NextCursor
	}
}

// RequestErasure performs inventory/fencing/verified-close erasure. Tenant
// scope physically removes the tenant DATABASE file set and propagates purge to
// artifacts/quarantines. sqlite-query tenant erasure is inventory-driven row
// deletion only and honestly leaves shared-file bit erasure not-applicable.
func (s *Standalone) RequestErasure(ctx context.Context, tenantKey core.TenantKey, options ErasureOptions, idempotencyKey string) (*ErasureResult, error) {
	opName := "controlplane.erasure"
	if options.Scope == "" {
		options.Scope = core.ErasureScopeTenant
	}
	if err := options.Scope.Validate(); err != nil {
		return nil, err
	}
	if options.Scope == core.ErasureScopeDataSubject && (options.DataSubjectRef == "" || options.Inventory == nil || len(options.SubjectColumns) == 0) {
		return nil, core.NewError(core.ErrorCodePrivacyInventoryMissing, opName, "data-subject erasure requires inventory and subject-column mapping", false)
	}
	tenant, err := s.Store.GetTenantByKey(ctx, tenantKey)
	if err != nil {
		return nil, err
	}
	if tenant.Isolation == core.IsolationSQLiteQuery && options.Inventory == nil {
		return nil, core.NewError(core.ErrorCodePrivacyInventoryMissing, opName, "sqlite-query erasure requires a versioned tenant data inventory", false)
	}
	checkpoint := core.JSONObject{"scope": string(options.Scope)}
	operation, err := s.beginLifecycleOperation(ctx, tenantKey, core.LifecycleOperationErase, idempotencyKey, options.ActorRef, options.Reason, core.TenantErased, checkpoint)
	if err != nil {
		return nil, err
	}
	var erasureRecord *core.ErasureRecord
	var receipt core.ErasureReceipt
	finalOperation, runErr := s.runLifecycleOperation(ctx, operation, func(opCtx context.Context, operation *core.LifecycleOperationRecord) ([]core.ArtifactId, core.JSONObject, error) {
		checkpoint := operation.Checkpoint
		if checkpoint == nil {
			checkpoint = core.JSONObject{}
		}
		now := time.Now().UTC().Truncate(time.Millisecond)
		erasureIDText := checkpointString(checkpoint, "erasureId")
		var erasureID core.ErasureId
		if erasureIDText != "" {
			erasureID = core.ErasureId(erasureIDText)
		} else {
			erasureID, err = newUUIDType[core.ErasureId]()
			if err != nil {
				return nil, checkpoint, err
			}
			checkpoint = putCheckpointString(checkpoint, "erasureId", string(erasureID))
		}
		if options.DueIn == 0 {
			options.DueIn = 24 * time.Hour
		}
		if options.SuppressionFor == 0 {
			options.SuppressionFor = 365 * 24 * time.Hour
		}
		record, getErr := s.Store.GetErasureRecord(opCtx, erasureID)
		if getErr != nil {
			record = &core.ErasureRecord{
				ErasureId: erasureID, TenantKey: &tenantKey, Scope: options.Scope, State: core.ErasureApproved,
				RequestedAt: now, DueAt: now.Add(options.DueIn), CopyPropagation: initialCopyPropagation(now),
				SuppressionRequiredUntil: now.Add(options.SuppressionFor), RecordVersion: 1,
			}
			if options.Scope == core.ErasureScopeDataSubject {
				record.DataSubjectRef = ptr(options.DataSubjectRef)
			}
			record, err = s.Store.PutErasureRecord(opCtx, *record, "erasure:"+idempotencyKey)
			if err != nil {
				return nil, checkpoint, err
			}
		}
		// Idempotent replay must use the durable erasure identity returned by the
		// registry, not a freshly generated candidate that was never cataloged.
		erasureID = record.ErasureId
		checkpoint = putCheckpointString(checkpoint, "erasureId", string(erasureID))
		if err := s.updateLifecycleCheckpoint(opCtx, operation.OperationId, checkpoint); err != nil {
			return nil, checkpoint, err
		}
		if record.State == core.ErasureFailed || record.State == core.ErasureCancelled {
			record, err = s.Store.CompareAndSwapErasure(opCtx, record.ErasureId, record.RecordVersion, core.Transition{TargetState: string(core.ErasureApproved), Evidence: map[string]any{"retry": true}})
			if err != nil {
				return nil, checkpoint, err
			}
		}
		erasureRecord = record
		current, err := s.Store.GetTenantByKey(opCtx, tenantKey)
		if err != nil {
			return nil, checkpoint, err
		}
		deletedRows := int64(0)
		priorState := checkpointString(checkpoint, "priorTenantState")
		if priorState == "" {
			priorState = string(current.State)
			checkpoint = putCheckpointString(checkpoint, "priorTenantState", priorState)
			if err := s.updateLifecycleCheckpoint(opCtx, operation.OperationId, checkpoint); err != nil {
				return nil, checkpoint, err
			}
		}
		if current.State != core.TenantErasing && current.State != core.TenantErased {
			current, err = s.Store.CompareAndSwapTenant(opCtx, tenantKey, current.RecordVersion, core.Transition{TargetState: string(core.TenantErasing)})
			if err != nil {
				return nil, checkpoint, err
			}
		}
		if current.Isolation == core.IsolationSQLiteDatabase {
			if current.DatabaseId == nil || current.ShardId == nil {
				return nil, checkpoint, core.NewError(core.ErrorCodeTenantStateConflict, opName, "tenant database identity is incomplete", false)
			}
			databaseID := *current.DatabaseId
			shardID := *current.ShardId
			if options.Scope == core.ErasureScopeDataSubject {
				// Stop new tenant writes before any destructive row deletion. The
				// tenant is already durably erasing; fence/evict the current handle
				// generation before opening the controlled maintenance lane.
				s.Manager.MarkFenced(databaseID)
				_, initialClose, initialEvictErr := s.Manager.Evict(opCtx, databaseID, "data-subject-erasure-write-fence", time.Now().Add(30*time.Second))
				if initialEvictErr != nil && !core.IsCode(initialEvictErr, core.ErrorCodeOwnerNotFound) && !core.IsCode(initialEvictErr, core.ErrorCodeDatabaseClosed) {
					return nil, checkpoint, initialEvictErr
				}
				if initialClose.DatabaseID != "" && !initialClose.CloseVerified {
					return nil, checkpoint, core.NewError(core.ErrorCodeDatabaseClosed, opName, "data-subject erasure initial close was not verified", false)
				}
				db, _, _, err := s.openMaintenanceDatabase(opCtx, current, sqlite.LeaseMaintenance)
				if err != nil {
					return nil, checkpoint, err
				}
				deletedRows, err = db.EraseDataSubjectRows(opCtx, options.DataSubjectRef, *options.Inventory, options.SubjectColumns)
				if err != nil {
					_ = db.Close()
					return nil, checkpoint, err
				}
				staging, err := sqlite.CanonicalStagingDatabasePath(s.cfg.StorageRoot, "erasure", operation.OperationId, databaseID)
				if err == nil {
					_, err = db.BackupToStaging(opCtx, staging, sqlite.BackupOptions{Method: sqlite.BackupMethodVacuumInto, IntegrityLevel: sqlite.IntegrityQuick})
				}
				closeErr := db.Close()
				if err != nil {
					return nil, checkpoint, errors.Join(err, closeErr)
				}
				if closeErr != nil {
					return nil, checkpoint, closeErr
				}
				finalPath, err := sqlite.CanonicalDatabasePath(s.cfg.StorageRoot, shardID, databaseID)
				if err != nil {
					return nil, checkpoint, err
				}
				s.Manager.MarkFenced(databaseID)
				_, closeReport, evictErr := s.Manager.Evict(opCtx, databaseID, "data-subject-erasure-rebuild", time.Now().Add(30*time.Second))
				if evictErr != nil && !core.IsCode(evictErr, core.ErrorCodeOwnerNotFound) && !core.IsCode(evictErr, core.ErrorCodeDatabaseClosed) {
					return nil, checkpoint, evictErr
				}
				if closeReport.DatabaseID != "" && !closeReport.CloseVerified {
					return nil, checkpoint, core.NewError(core.ErrorCodeDatabaseClosed, opName, "data-subject erasure rebuild close was not verified", false)
				}
				if _, err := sqlite.DeletePublishedFileSet(s.cfg.StorageRoot, shardID, databaseID, &operation.OperationId); err != nil {
					return nil, checkpoint, err
				}
				if err := sqlite.PublishStagedDatabase(opCtx, staging, finalPath); err != nil {
					return nil, checkpoint, err
				}
				if err := s.purgeQuarantineCopies(opCtx, databaseID); err != nil {
					return nil, checkpoint, err
				}
			} else {
				s.Manager.MarkDeleting(databaseID)
				_, closeReport, evictErr := s.Manager.Evict(opCtx, databaseID, "tenant-erasure", time.Now().Add(30*time.Second))
				if evictErr != nil && !core.IsCode(evictErr, core.ErrorCodeOwnerNotFound) && !core.IsCode(evictErr, core.ErrorCodeDatabaseClosed) {
					return nil, checkpoint, evictErr
				}
				if closeReport.DatabaseID != "" && !closeReport.CloseVerified {
					return nil, checkpoint, core.NewError(core.ErrorCodeDatabaseClosed, opName, "erasure source database close was not verified", false)
				}
				if options.QuarantineEvidence {
					if _, err := sqlite.DeletePublishedFileSet(s.cfg.StorageRoot, shardID, databaseID, &operation.OperationId); err != nil {
						return nil, checkpoint, err
					}
				} else {
					if _, _, err := sqlite.PurgeClosedFileSet(s.cfg.StorageRoot, shardID, databaseID); err != nil {
						return nil, checkpoint, err
					}
					if err := s.purgeQuarantineCopies(opCtx, databaseID); err != nil {
						return nil, checkpoint, err
					}
				}
			}
		} else if current.Isolation == core.IsolationSQLiteQuery {
			if options.Scope == core.ErasureScopeDataSubject {
				db, err := s.openQueryTenantDatabase(opCtx, current, sqlite.LeaseMaintenance)
				if err != nil {
					return nil, checkpoint, err
				}
				deletedRows, err = db.EraseDataSubjectRows(opCtx, options.DataSubjectRef, *options.Inventory, options.SubjectColumns)
				closeErr := db.Close()
				if err != nil {
					return nil, checkpoint, err
				}
				if closeErr != nil {
					return nil, checkpoint, closeErr
				}
			} else {
				deletedRows, err = s.DeleteQueryTenantRows(opCtx, tenantKey, *options.Inventory)
				if err != nil {
					return nil, checkpoint, err
				}
			}
		}
		// Portable artifacts are immutable and cannot be selectively rewritten in
		// place. Until an application supplies a certified filtered rebuild, both
		// tenant and data-subject erasure propagate purge to tenant-scoped artifact
		// copies; retention exceptions must be explicit legal evidence rather than
		// silent retention.
		artifactsBefore, err := s.listTenantArtifactRecords(opCtx, tenantKey)
		if err != nil {
			return nil, checkpoint, err
		}
		legalExceptions := make(map[core.ArtifactId]artifactLegalException)
		for _, artifact := range artifactsBefore {
			if artifact.State == core.ArtifactStatePurged {
				continue
			}
			exception, purgeErr := s.deleteArtifactForErasure(opCtx, artifact, map[string]any{"erasureId": string(erasureID)})
			if purgeErr != nil {
				return nil, checkpoint, purgeErr
			}
			if exception != nil {
				legalExceptions[artifact.ArtifactId] = *exception
			}
		}
		if err := s.purgeTenantDownloadGrants(opCtx, tenantKey); err != nil {
			return nil, checkpoint, err
		}
		propagation := finalCopyPropagation(erasureRecord.CopyPropagation, current.Isolation, options.Scope, time.Now().UTC().Truncate(time.Millisecond), artifactsBefore, options.Scope == core.ErasureScopeTenant && options.QuarantineEvidence, legalExceptions)
		evidenceHash, err := propagationEvidenceHash(propagation)
		if err != nil {
			return nil, checkpoint, err
		}
		finalErasureState := core.ErasureCompleted
		if copyPropagationHasBlockedOrException(propagation) {
			finalErasureState = core.ErasureBlocked
		}
		completedAt := time.Now().UTC().Truncate(time.Millisecond)
		updatedErasure, err := s.Store.CompareAndSwapErasure(opCtx, erasureID, erasureRecord.RecordVersion, core.Transition{
			TargetState: string(finalErasureState), Evidence: map[string]any{
				"copyPropagation": propagation, "evidenceHash": evidenceHash, "completedAt": canonicalTimestamp(completedAt),
			},
		})
		if err != nil {
			reloaded, loadErr := s.Store.GetErasureRecord(opCtx, erasureID)
			if loadErr != nil || reloaded.State != finalErasureState {
				return nil, checkpoint, err
			}
			updatedErasure = reloaded
		}
		erasureRecord = updatedErasure
		if options.Scope == core.ErasureScopeTenant {
			latest, err := s.Store.GetTenantByKey(opCtx, tenantKey)
			if err != nil {
				return nil, checkpoint, err
			}
			if latest.State != core.TenantErased {
				_, err = s.Store.CompareAndSwapTenant(opCtx, tenantKey, latest.RecordVersion, core.Transition{
					TargetState: string(core.TenantErased), Evidence: map[string]any{"tenantId": nil, "reason": "privacy-erasure"},
				})
				if err != nil {
					return nil, checkpoint, err
				}
			}
		} else {
			latest, err := s.Store.GetTenantByKey(opCtx, tenantKey)
			if err != nil {
				return nil, checkpoint, err
			}
			restoreState := priorState
			if restoreState == "" || restoreState == string(core.TenantErasing) || restoreState == string(core.TenantErased) {
				restoreState = string(core.TenantActive)
			}
			if latest.State == core.TenantErasing {
				if _, err := s.Store.CompareAndSwapTenant(opCtx, tenantKey, latest.RecordVersion, core.Transition{ExpectedState: string(core.TenantErasing), TargetState: restoreState}); err != nil {
					return nil, checkpoint, err
				}
			}
		}
		checkpoint = putCheckpointString(checkpoint, "deletedRows", fmt.Sprintf("%d", deletedRows))
		receipt = core.ErasureReceipt{
			ErasureId: erasureID, TenantKey: &tenantKey, Scope: options.Scope, State: finalErasureState,
			CopyPropagation: propagation, EvidenceHash: evidenceHash, SuppressionRequiredUntil: updatedErasure.SuppressionRequiredUntil,
			BestEffortPhysical: true, CompletedAt: completedAt,
		}
		if options.Scope == core.ErasureScopeDataSubject {
			receipt.DataSubjectRef = ptr(options.DataSubjectRef)
		}
		_ = s.emitAudit(opCtx, "privacy.erasure.completed", operation.ActorRef, core.AuditOutcomeSuccess, core.AuditPrivacyPrivileged, map[string]any{"operationId": string(operation.OperationId), "tenantKey": string(tenantKey), "evidenceHash": evidenceHash})
		return nil, checkpoint, nil
	})
	if runErr != nil {
		return nil, runErr
	}
	if erasureRecord == nil {
		return nil, fmt.Errorf("erasure operation completed without durable erasure evidence")
	}
	return &ErasureResult{Operation: *finalOperation, Erasure: *erasureRecord, Receipt: receipt}, nil
}

// PurgeTenant permanently removes retention-expired deletion artifacts and
// quarantines after legal-hold checks. confirmation must exactly equal the
// pseudonymous tenant key, making the irreversible action explicit without
// exposing raw tenant identity.
func (s *Standalone) PurgeTenant(ctx context.Context, tenantKey core.TenantKey, confirmation string, idempotencyKey string, actorRef string) (*core.TenantRecord, error) {
	opName := "controlplane.tenant.purge"
	if confirmation != string(tenantKey) {
		return nil, core.NewError(core.ErrorCodeTenantStateConflict, opName, "purge confirmation does not match pseudonymous tenant key", false)
	}
	tenant, err := s.Store.GetTenantByKey(ctx, tenantKey)
	if err != nil {
		return nil, err
	}
	if tenant.State != core.TenantDeleted && tenant.State != core.TenantPurging && tenant.State != core.TenantPurged {
		return nil, lifecycleError(opName, tenant.State)
	}
	if tenant.RetentionUntil != nil && time.Now().Before(*tenant.RetentionUntil) {
		return nil, core.NewError(core.ErrorCodeRetentionNotExpired, opName, "tenant retention period has not expired", false)
	}
	if tenant.LegalHoldId != nil {
		hold, holdErr := s.Store.GetLegalHold(ctx, *tenant.LegalHoldId)
		if holdErr == nil && hold.State == core.LegalHoldActive {
			return nil, core.NewError(core.ErrorCodeLegalHoldActive, opName, "tenant purge is blocked by active legal hold", false)
		}
	}
	operation, err := s.beginLifecycleOperation(ctx, tenantKey, core.LifecycleOperationPurge, idempotencyKey, actorRef, "retention-purge", core.TenantPurged, core.JSONObject{})
	if err != nil {
		return nil, err
	}
	final, err := s.runLifecycleOperation(ctx, operation, func(opCtx context.Context, operation *core.LifecycleOperationRecord) ([]core.ArtifactId, core.JSONObject, error) {
		checkpoint := operation.Checkpoint
		if checkpoint == nil {
			checkpoint = core.JSONObject{}
		}
		if err := s.purgeTenantArtifacts(opCtx, tenantKey, map[string]any{"operationId": string(operation.OperationId)}); err != nil {
			return nil, checkpoint, err
		}
		current, err := s.Store.GetTenantByKey(opCtx, tenantKey)
		if err != nil {
			return nil, checkpoint, err
		}
		if current.DatabaseId != nil {
			if err := s.purgeQuarantineCopies(opCtx, *current.DatabaseId); err != nil {
				return nil, checkpoint, err
			}
		}
		if current.State != core.TenantPurged {
			if current.State != core.TenantPurging {
				current, err = s.Store.CompareAndSwapTenant(opCtx, tenantKey, current.RecordVersion, core.Transition{TargetState: string(core.TenantPurging)})
				if err != nil {
					return nil, checkpoint, err
				}
			}
			current, err = s.Store.CompareAndSwapTenant(opCtx, tenantKey, current.RecordVersion, core.Transition{TargetState: string(core.TenantPurged), Evidence: map[string]any{}})
			if err != nil {
				return nil, checkpoint, err
			}
		}
		_ = s.emitAudit(opCtx, "tenant.purge.completed", actorRef, core.AuditOutcomeSuccess, core.AuditPrivacyControlPlaneConfidential, map[string]any{"operationId": string(operation.OperationId), "tenantKey": string(tenantKey)})
		return nil, checkpoint, nil
	})
	if err != nil {
		return nil, err
	}
	_ = final
	return s.Store.GetTenantByKey(ctx, tenantKey)
}
