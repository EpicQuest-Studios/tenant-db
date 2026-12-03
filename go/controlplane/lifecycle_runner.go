package controlplane

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
)

func checkpointString(checkpoint core.JSONObject, key string) string {
	if checkpoint == nil {
		return ""
	}
	v, _ := checkpoint[key].(string)
	return v
}

func putCheckpointString(checkpoint core.JSONObject, key, value string) core.JSONObject {
	out := make(core.JSONObject, len(checkpoint)+1)
	for k, v := range checkpoint {
		out[k] = v
	}
	out[key] = value
	return out
}

func lifecycleTerminal(state core.LifecycleOperationState) bool {
	return state == core.LifecycleOperationCompleted || state == core.LifecycleOperationFailed || state == core.LifecycleOperationCancelled
}

func lifecycleOperationErrorCode(err error) core.ErrorCode {
	code, ok := core.CodeOf(err)
	if !ok {
		code = core.ErrorCodeLifecycleOperationConflict
	}
	return code
}

func (s *Standalone) listActiveLifecycleOperations(ctx context.Context, tenantKey core.TenantKey) ([]core.LifecycleOperationRecord, error) {
	active := []core.LifecycleOperationState{core.LifecycleOperationPending, core.LifecycleOperationRunning, core.LifecycleOperationBlocked, core.LifecycleOperationWaitingApproval}
	page, err := s.Store.ListLifecycleOperations(ctx, core.LifecycleOperationFilter{TenantKey: &tenantKey, States: active}, core.PageRequest{})
	if err != nil {
		return nil, err
	}
	return page.Items, nil
}

func (s *Standalone) findLifecycleOperationByIdempotency(ctx context.Context, tenantKey core.TenantKey, kind core.LifecycleOperationKind, idempotencyKey string) (*core.LifecycleOperationRecord, error) {
	page, err := s.Store.ListLifecycleOperations(ctx, core.LifecycleOperationFilter{TenantKey: &tenantKey, Kinds: []core.LifecycleOperationKind{kind}}, core.PageRequest{})
	if err != nil {
		return nil, err
	}
	for _, operation := range page.Items {
		if operation.IdempotencyKey == idempotencyKey {
			copy := operation
			return &copy, nil
		}
	}
	return nil, nil
}

// beginLifecycleOperation persists the operation before any lifecycle side
// effect. Repeated idempotency keys resolve to the original operation; active
// operations with a different idempotency key conflict explicitly.
func (s *Standalone) beginLifecycleOperation(ctx context.Context, tenantKey core.TenantKey, kind core.LifecycleOperationKind, idempotencyKey, actorRef, reason string, target core.TenantLifecycleState, checkpoint core.JSONObject) (*core.LifecycleOperationRecord, error) {
	op := "controlplane.lifecycle.begin"
	if idempotencyKey == "" {
		return nil, fmt.Errorf("lifecycle idempotency key must not be empty")
	}
	if actorRef == "" {
		actorRef = "standalone-control-plane"
	}
	existingActive, err := s.listActiveLifecycleOperations(ctx, tenantKey)
	if err != nil {
		return nil, err
	}
	for _, active := range existingActive {
		if active.Kind == kind && active.IdempotencyKey == idempotencyKey {
			return &active, nil
		}
		return nil, core.NewError(core.ErrorCodeLifecycleOperationConflict, op, "conflicting active lifecycle operation for tenant", true)
	}
	tenant, err := s.Store.GetTenantByKey(ctx, tenantKey)
	if err != nil {
		return nil, err
	}
	id, err := core.NewOperationId()
	if err != nil {
		return nil, err
	}
	hash := hashTenantID(*tenant.TenantId)
	now := time.Now().UTC().Truncate(time.Millisecond)
	seed := core.LifecycleOperationRecord{
		OperationId: id, IdempotencyKey: idempotencyKey, TenantKey: tenantKey, TenantIdHash: &hash,
		Kind: kind, State: core.LifecycleOperationRunning, TargetTenantState: ptr(target), Checkpoint: checkpoint,
		ActorRef: actorRef, Reason: reason, CreatedAt: now, UpdatedAt: now, RecordVersion: 1,
	}
	operation, err := s.Store.CreateLifecycleOperation(ctx, seed, string(kind)+":"+string(tenantKey)+":"+idempotencyKey)
	if err != nil {
		return nil, err
	}
	if operation.Kind != kind || operation.TenantKey != tenantKey || operation.IdempotencyKey != idempotencyKey {
		return nil, core.NewError(core.ErrorCodeLifecycleOperationConflict, op, "idempotency key resolved to different lifecycle operation", false)
	}
	return operation, nil
}

func (s *Standalone) updateLifecycleCheckpoint(ctx context.Context, operationID core.OperationId, checkpoint core.JSONObject) error {
	current, err := s.Store.GetLifecycleOperation(ctx, operationID)
	if err != nil {
		return err
	}
	if lifecycleTerminal(current.State) {
		return nil
	}
	_, err = s.Store.CompareAndSwapLifecycleOperation(ctx, operationID, current.RecordVersion, core.Transition{
		ExpectedState: string(current.State), TargetState: string(current.State), Evidence: map[string]any{"checkpoint": checkpoint},
	})
	if err != nil {
		return err
	}
	if checkpointString(checkpoint, "artifactCataloged") == "true" {
		if err := core.FireCrashFaultPoint("controlplane.lifecycle.checkpoint.after.artifactCataloged"); err != nil {
			return err
		}
	}
	if checkpointString(checkpoint, "published") == "true" {
		if err := core.FireCrashFaultPoint("controlplane.lifecycle.checkpoint.after.published"); err != nil {
			return err
		}
	}
	return nil
}

func (s *Standalone) finishLifecycleOperation(ctx context.Context, operationID core.OperationId, state core.LifecycleOperationState, artifactIDs []core.ArtifactId, checkpoint core.JSONObject, cause error) (*core.LifecycleOperationRecord, error) {
	current, err := s.Store.GetLifecycleOperation(ctx, operationID)
	if err != nil {
		return nil, err
	}
	if current.State == core.LifecycleOperationCancelled {
		return current, core.NewError(core.ErrorCodeCancelled, "controlplane.lifecycle.finish", "lifecycle operation was cancelled", false)
	}
	if current.State == state {
		return current, nil
	}
	evidence := map[string]any{"checkpoint": checkpoint}
	if len(artifactIDs) != 0 {
		evidence["artifactIds"] = artifactIDs
	}
	if cause != nil {
		code := lifecycleOperationErrorCode(cause)
		evidence["errorCode"] = string(code)
	}
	updated, err := s.Store.CompareAndSwapLifecycleOperation(ctx, operationID, current.RecordVersion, core.Transition{
		ExpectedState: string(core.LifecycleOperationRunning), TargetState: string(state), Evidence: evidence,
	})
	if err != nil {
		reloaded, loadErr := s.Store.GetLifecycleOperation(ctx, operationID)
		if loadErr == nil && reloaded.State == state {
			return reloaded, nil
		}
		return nil, err
	}
	return updated, nil
}

// runLifecycleOperation executes a crash-recoverable operation under the
// process-local per-tenant serializer. Durable store state remains authoritative
// for crash recovery; the serializer only prevents same-process overlap.
func (s *Standalone) runLifecycleOperation(ctx context.Context, operation *core.LifecycleOperationRecord, execute func(context.Context, *core.LifecycleOperationRecord) ([]core.ArtifactId, core.JSONObject, error)) (*core.LifecycleOperationRecord, error) {
	if operation == nil {
		return nil, fmt.Errorf("lifecycle operation is nil")
	}
	if operation.State == core.LifecycleOperationCompleted {
		return operation, nil
	}
	if operation.State == core.LifecycleOperationCancelled {
		return operation, core.NewError(core.ErrorCodeCancelled, "controlplane.lifecycle.run", "lifecycle operation is cancelled", false)
	}
	if operation.State == core.LifecycleOperationFailed {
		// A retry with the same idempotency key resumes deterministic checkpointed
		// work. Callers use a new key for operationally distinct retries.
		current, err := s.Store.GetLifecycleOperation(ctx, operation.OperationId)
		if err != nil {
			return nil, err
		}
		operation, err = s.Store.CompareAndSwapLifecycleOperation(ctx, operation.OperationId, current.RecordVersion, core.Transition{
			ExpectedState: string(core.LifecycleOperationFailed), TargetState: string(core.LifecycleOperationRunning), Evidence: map[string]any{"errorCode": nil},
		})
		if err != nil {
			return nil, err
		}
	}
	if operation.State != core.LifecycleOperationRunning {
		return nil, core.NewError(core.ErrorCodeLifecycleOperationConflict, "controlplane.lifecycle.run", "lifecycle operation state does not admit execution", false)
	}
	// Standalone lifecycle execution is serialized process-wide. This is stricter
	// than the required per-tenant serialization and remains correct while making
	// same-process concurrent conflicting operations deterministic.
	s.lifecycleExecutionMu.Lock()
	defer s.lifecycleExecutionMu.Unlock()
	s.lifecycleMu.Lock()
	if _, exists := s.cancels[operation.OperationId]; exists {
		s.lifecycleMu.Unlock()
		return nil, core.NewError(core.ErrorCodeLifecycleOperationConflict, "controlplane.lifecycle.run", "lifecycle operation is already executing in this process", true)
	}
	opCtx, cancel := context.WithCancel(ctx)
	s.cancels[operation.OperationId] = cancel
	s.lifecycleMu.Unlock()
	defer func() {
		s.lifecycleMu.Lock()
		delete(s.cancels, operation.OperationId)
		s.lifecycleMu.Unlock()
		cancel()
	}()
	artifactIDs, checkpoint, executeErr := execute(opCtx, operation)
	if core.IsCrashFault(executeErr) {
		return nil, executeErr
	}
	if executeErr != nil {
		state := core.LifecycleOperationFailed
		if errors.Is(executeErr, context.Canceled) || core.IsCode(executeErr, core.ErrorCodeCancelled) {
			state = core.LifecycleOperationCancelled
		}
		final, finishErr := s.finishLifecycleOperation(context.Background(), operation.OperationId, state, artifactIDs, checkpoint, executeErr)
		if finishErr != nil && state != core.LifecycleOperationCancelled {
			return nil, errors.Join(executeErr, finishErr)
		}
		if final != nil {
			return final, executeErr
		}
		return nil, executeErr
	}
	final, err := s.finishLifecycleOperation(ctx, operation.OperationId, core.LifecycleOperationCompleted, artifactIDs, checkpoint, nil)
	return final, err
}

// CancelLifecycleOperation records cancellation durably and interrupts the
// operation context in this process. It never rewinds committed control-plane
// transactions or already-published immutable artifacts.
func (s *Standalone) CancelLifecycleOperation(ctx context.Context, operationID core.OperationId) (*core.LifecycleOperationRecord, error) {
	operation, err := s.Store.GetLifecycleOperation(ctx, operationID)
	if err != nil {
		return nil, err
	}
	if lifecycleTerminal(operation.State) {
		return operation, nil
	}
	updated, err := s.Store.CompareAndSwapLifecycleOperation(ctx, operationID, operation.RecordVersion, core.Transition{
		TargetState: string(core.LifecycleOperationCancelled),
	})
	if err != nil {
		reloaded, loadErr := s.Store.GetLifecycleOperation(ctx, operationID)
		if loadErr == nil && reloaded.State == core.LifecycleOperationCancelled {
			updated = reloaded
		} else {
			return nil, err
		}
	}
	s.lifecycleMu.Lock()
	cancel := s.cancels[operationID]
	s.lifecycleMu.Unlock()
	if cancel != nil {
		cancel()
	}
	_ = s.emitAudit(ctx, "lifecycle.operation.cancelled", operation.ActorRef, core.AuditOutcomeSuccess, core.AuditPrivacyControlPlaneConfidential, map[string]any{
		"operationId": string(operationID), "tenantKey": string(operation.TenantKey), "kind": string(operation.Kind),
	})
	return updated, nil
}

// RecoverInterruptedOperations performs state-specific recovery for durable
// lifecycle operations after a process restart. Recovery is evidence-driven:
// deletion/quarantine and purge work is resumed when it is deterministic,
// artifact operations are completed only after their cataloged immutable artifact
// is validated, and restore/erasure windows that cannot be proven safe fail closed
// (with erasure tombstones left suppressing). Operations without enough durable
// checkpoint evidence fail with a kind-specific stable error rather than being
// incorrectly completed.
func (s *Standalone) RecoverInterruptedOperations(ctx context.Context) ([]core.LifecycleOperationRecord, error) {
	recovered := make([]core.LifecycleOperationRecord, 0)
	cursor := ""
	for {
		page, err := s.Store.ListLifecycleOperations(ctx, core.LifecycleOperationFilter{
			States: []core.LifecycleOperationState{
				core.LifecycleOperationPending, core.LifecycleOperationRunning,
				core.LifecycleOperationBlocked, core.LifecycleOperationWaitingApproval,
			},
		}, core.PageRequest{Cursor: cursor, Limit: ptr(500)})
		if err != nil {
			return nil, err
		}
		for _, operation := range page.Items {
			updated, err := s.recoverInterruptedOperation(ctx, operation)
			if err != nil {
				return recovered, err
			}
			recovered = append(recovered, *updated)
		}
		if page.NextCursor == "" {
			return recovered, nil
		}
		cursor = page.NextCursor
	}
}

func (s *Standalone) finishRecoveredOperation(ctx context.Context, operation core.LifecycleOperationRecord, state core.LifecycleOperationState, checkpoint core.JSONObject, code core.ErrorCode) (*core.LifecycleOperationRecord, error) {
	evidence := map[string]any{"checkpoint": checkpoint}
	if code != "" {
		evidence["errorCode"] = string(code)
	}
	updated, err := s.Store.CompareAndSwapLifecycleOperation(ctx, operation.OperationId, operation.RecordVersion, core.Transition{
		ExpectedState: string(operation.State), TargetState: string(state), Evidence: evidence,
	})
	if err == nil {
		return updated, nil
	}
	reloaded, loadErr := s.Store.GetLifecycleOperation(ctx, operation.OperationId)
	if loadErr != nil {
		return nil, err
	}
	return reloaded, nil
}

func (s *Standalone) failRecoveredOperation(ctx context.Context, operation core.LifecycleOperationRecord, code core.ErrorCode) (*core.LifecycleOperationRecord, error) {
	checkpoint := operation.Checkpoint
	if checkpoint == nil {
		checkpoint = core.JSONObject{}
	}
	return s.finishRecoveredOperation(ctx, operation, core.LifecycleOperationFailed, checkpoint, code)
}

func (s *Standalone) completeRecoveredOperation(ctx context.Context, operation core.LifecycleOperationRecord) (*core.LifecycleOperationRecord, error) {
	checkpoint := operation.Checkpoint
	if checkpoint == nil {
		checkpoint = core.JSONObject{}
	}
	return s.finishRecoveredOperation(ctx, operation, core.LifecycleOperationCompleted, checkpoint, "")
}

func (s *Standalone) recoverInterruptedOperation(ctx context.Context, operation core.LifecycleOperationRecord) (*core.LifecycleOperationRecord, error) {
	checkpoint := operation.Checkpoint
	if checkpoint == nil {
		checkpoint = core.JSONObject{}
	}
	switch operation.Kind {
	case core.LifecycleOperationDelete:
		tenantKey := operation.TenantKey
		if targetKey := checkpointString(checkpoint, "targetTenantKey"); targetKey != "" {
			tenantKey = core.TenantKey(targetKey)
		}
		tenant, err := s.Store.GetTenantByKey(ctx, tenantKey)
		if err != nil {
			return s.failRecoveredOperation(ctx, operation, core.ErrorCodeTenantStateConflict)
		}
		if tenant.Isolation != core.IsolationSQLiteDatabase {
			// QUERY row deletion requires the application inventory, which is not
			// durable control-plane data and therefore cannot be guessed after a crash.
			return s.failRecoveredOperation(ctx, operation, core.ErrorCodePrivacyInventoryMissing)
		}
		if _, err := s.deleteTenantFileSetInternal(ctx, operation.TenantKey, operation.Reason); err != nil {
			return s.failRecoveredOperation(ctx, operation, core.ErrorCodeTenantStateConflict)
		}
		return s.completeRecoveredOperation(ctx, operation)

	case core.LifecycleOperationPurge:
		if err := s.purgeTenantArtifacts(ctx, operation.TenantKey, map[string]any{"operationId": string(operation.OperationId), "recovery": true}); err != nil {
			return s.failRecoveredOperation(ctx, operation, core.ErrorCodeTenantStateConflict)
		}
		tenant, err := s.Store.GetTenantByKey(ctx, operation.TenantKey)
		if err == nil && tenant.DatabaseId != nil {
			if err := s.purgeQuarantineCopies(ctx, *tenant.DatabaseId); err != nil {
				return s.failRecoveredOperation(ctx, operation, core.ErrorCodeTenantStateConflict)
			}
		}
		if err == nil && operation.TargetTenantState != nil && *operation.TargetTenantState == core.TenantPurged && tenant.State != core.TenantPurged {
			if tenant.State != core.TenantPurging {
				if tenant, err = s.Store.CompareAndSwapTenant(ctx, tenant.TenantKey, tenant.RecordVersion, core.Transition{TargetState: string(core.TenantPurging)}); err != nil {
					return s.failRecoveredOperation(ctx, operation, core.ErrorCodeTenantStateConflict)
				}
			}
			if _, err := s.Store.CompareAndSwapTenant(ctx, tenant.TenantKey, tenant.RecordVersion, core.Transition{TargetState: string(core.TenantPurged), Evidence: map[string]any{}}); err != nil {
				return s.failRecoveredOperation(ctx, operation, core.ErrorCodeTenantStateConflict)
			}
		}
		return s.completeRecoveredOperation(ctx, operation)

	case core.LifecycleOperationArchive, core.LifecycleOperationExport:
		artifactID := core.ArtifactId(checkpointString(checkpoint, "artifactId"))
		if artifactID == "" || checkpointString(checkpoint, "artifactCataloged") != "true" {
			return s.failRecoveredOperation(ctx, operation, core.ErrorCodeBackupFailed)
		}
		artifact, err := s.Store.GetArtifactRecord(ctx, artifactID)
		if err != nil || artifact.State != core.ArtifactStateAvailable || artifact.StoredByteLength == 0 || artifact.StoredSha256 == "" {
			return s.failRecoveredOperation(ctx, operation, core.ErrorCodeBackupFailed)
		}
		header, artifactStream, getErr := s.Artifacts.GetArtifact(ctx, artifact.Locator)
		if getErr != nil {
			return s.failRecoveredOperation(ctx, operation, core.ErrorCodeBackupFailed)
		}
		_ = artifactStream.Close()
		header.StoredByteLength = artifact.StoredByteLength
		header.StoredSha256 = artifact.StoredSha256
		if _, verifyErr := s.Artifacts.VerifyArtifact(ctx, artifact.Locator, *header); verifyErr != nil {
			return s.failRecoveredOperation(ctx, operation, core.ErrorCodeBackupFailed)
		}
		if operation.Kind == core.LifecycleOperationExport {
			return s.completeRecoveredOperation(ctx, operation)
		}
		tenant, err := s.Store.GetTenantByKey(ctx, operation.TenantKey)
		if err != nil {
			return s.failRecoveredOperation(ctx, operation, core.ErrorCodeBackupFailed)
		}
		if tenant.State == core.TenantActive || tenant.State == core.TenantSuspended {
			if tenant, err = s.Store.CompareAndSwapTenant(ctx, tenant.TenantKey, tenant.RecordVersion, core.Transition{TargetState: string(core.TenantArchiving), Evidence: map[string]any{"recovery": true}}); err != nil {
				return s.failRecoveredOperation(ctx, operation, core.ErrorCodeBackupFailed)
			}
		}
		if tenant.State == core.TenantArchiving {
			if checkpointString(checkpoint, "primaryPolicy") == "quarantine-primary" && tenant.DatabaseId != nil && tenant.ShardId != nil {
				s.Manager.MarkDeleting(*tenant.DatabaseId)
				_, closeReport, evictErr := s.Manager.Evict(ctx, *tenant.DatabaseId, "archive-recovery-primary-quarantine", time.Now().Add(30*time.Second))
				if evictErr != nil && !core.IsCode(evictErr, core.ErrorCodeOwnerNotFound) && !core.IsCode(evictErr, core.ErrorCodeDatabaseClosed) {
					return s.failRecoveredOperation(ctx, operation, core.ErrorCodeBackupFailed)
				}
				if closeReport.DatabaseID != "" && !closeReport.CloseVerified {
					return s.failRecoveredOperation(ctx, operation, core.ErrorCodeDatabaseClosed)
				}
				if _, err := sqlite.DeletePublishedFileSet(s.cfg.StorageRoot, *tenant.ShardId, *tenant.DatabaseId, &operation.OperationId); err != nil {
					return s.failRecoveredOperation(ctx, operation, core.ErrorCodeBackupFailed)
				}
				if placement, placementErr := s.Store.ResolvePlacement(ctx, *tenant.DatabaseId); placementErr == nil && placement.State != core.PlacementQuarantined {
					_, _ = s.Store.CompareAndSwapPlacement(ctx, *tenant.DatabaseId, placement.RecordVersion, core.Transition{TargetState: string(core.PlacementQuarantined)})
				}
			}
			if _, err := s.Store.CompareAndSwapTenant(ctx, tenant.TenantKey, tenant.RecordVersion, core.Transition{ExpectedState: string(core.TenantArchiving), TargetState: string(core.TenantArchived)}); err != nil {
				return s.failRecoveredOperation(ctx, operation, core.ErrorCodeBackupFailed)
			}
		} else if tenant.State != core.TenantArchived {
			return s.failRecoveredOperation(ctx, operation, core.ErrorCodeBackupFailed)
		}
		return s.completeRecoveredOperation(ctx, operation)

	case core.LifecycleOperationErase:
		if erasureID := checkpointString(checkpoint, "erasureId"); erasureID != "" {
			if record, err := s.Store.GetErasureRecord(ctx, core.ErasureId(erasureID)); err == nil {
				if record.State == core.ErasureCompleted {
					return s.completeRecoveredOperation(ctx, operation)
				}
				if record.State != core.ErasureFailed && record.State != core.ErasureCancelled {
					_, _ = s.Store.CompareAndSwapErasure(ctx, record.ErasureId, record.RecordVersion, core.Transition{TargetState: string(core.ErasureFailed), Evidence: map[string]any{"recovery": "interrupted-erasure-failed-closed"}})
				}
			}
		}
		return s.failRecoveredOperation(ctx, operation, core.ErrorCodeTenantStateConflict)

	case core.LifecycleOperationRestore:
		// Once publication and schema reconciliation are both durable, recovery can
		// independently revalidate the committed image and finish placement/tenant
		// activation. Earlier extraction/materialization/rewrite windows lack enough
		// durable option evidence to resume safely and therefore fail closed.
		// Publication is the restore commit point. The post-publish schema
		// compatibility check is deterministic and can be re-evaluated during
		// recovery, so absence of the post-commit schemaReconciled marker alone
		// must not convert a committed restore into a false failure.
		if checkpointString(checkpoint, "published") != "true" {
			return s.failRecoveredOperation(ctx, operation, core.ErrorCodeRestoreFailed)
		}
		tenant, err := s.Store.GetTenantByKey(ctx, operation.TenantKey)
		if err != nil || tenant.DatabaseId == nil || tenant.ShardId == nil {
			return s.failRecoveredOperation(ctx, operation, core.ErrorCodeRestoreFailed)
		}
		finalPath, pathErr := sqlite.CanonicalDatabasePath(s.cfg.StorageRoot, *tenant.ShardId, *tenant.DatabaseId)
		if pathErr != nil {
			return s.failRecoveredOperation(ctx, operation, core.ErrorCodeRestoreFailed)
		}
		identity, schemaState, metaErr := sqlite.ReadMetadataFile(ctx, finalPath, s.Manager.Config())
		if metaErr != nil {
			return s.failRecoveredOperation(ctx, operation, core.ErrorCodeRestoreFailed)
		}
		if _, validateErr := sqlite.ValidateSQLiteImageIntegrity(ctx, finalPath, s.Manager.Config(), &identity, sqlite.IntegrityQuick); validateErr != nil {
			return s.failRecoveredOperation(ctx, operation, core.ErrorCodeRestoreFailed)
		}
		placement, placementErr := s.Store.ResolvePlacement(ctx, *tenant.DatabaseId)
		if placementErr != nil {
			return s.failRecoveredOperation(ctx, operation, core.ErrorCodeRestoreFailed)
		}
		if checkpointString(checkpoint, "schemaReconciled") != "true" {
			recoveryOptions := RestoreOptions{DesiredSchemaSQL: checkpointString(checkpoint, "desiredSchemaSQL")}
			if text := checkpointString(checkpoint, "targetSchemaVersion"); text != "" {
				parsed, parseErr := strconv.ParseInt(text, 10, 64)
				if parseErr != nil {
					return s.failRecoveredOperation(ctx, operation, core.ErrorCodeRestoreFailed)
				}
				recoveryOptions.TargetSchemaVersion = parsed
			}
			if text := checkpointString(checkpoint, "minimumToleratedVersion"); text != "" {
				parsed, parseErr := strconv.ParseInt(text, 10, 64)
				if parseErr != nil {
					return s.failRecoveredOperation(ctx, operation, core.ErrorCodeRestoreFailed)
				}
				recoveryOptions.MinimumToleratedVersion = parsed
			}
			schemaUnitID := core.SchemaUnitId("sqlite-db/" + string(*tenant.DatabaseId))
			if tenant.SchemaUnitId != nil {
				schemaUnitID = *tenant.SchemaUnitId
			}
			if err := s.reconcileRestoredSchemaBeforeActivation(ctx, *tenant.DatabaseId, *tenant.ShardId, identity, placement.OwnerEpoch, schemaUnitID, schemaState, recoveryOptions); err != nil {
				return s.failRecoveredOperation(ctx, operation, core.ErrorCodeRestoreFailed)
			}
			checkpoint = putCheckpointString(checkpoint, "schemaReconciled", "true")
		}
		if placement.State != core.PlacementActive {
			if _, err := s.Store.CompareAndSwapPlacement(ctx, *tenant.DatabaseId, placement.RecordVersion, core.Transition{TargetState: string(core.PlacementActive), Evidence: map[string]any{"ownerEpoch": placement.OwnerEpoch, "dataReadiness": string(core.DataReadinessRestoreVerified)}}); err != nil {
				return s.failRecoveredOperation(ctx, operation, core.ErrorCodeRestoreFailed)
			}
		}
		artifactCreatedAt := time.Time{}
		if artifactID := checkpointString(checkpoint, "artifactId"); artifactID != "" {
			artifact, artifactErr := s.Store.GetArtifactRecord(ctx, core.ArtifactId(artifactID))
			if artifactErr != nil {
				return s.failRecoveredOperation(ctx, operation, core.ErrorCodeRestoreFailed)
			}
			artifactCreatedAt = artifact.CreatedAt
		}
		if err := s.checkErasureSuppression(ctx, tenant.TenantKey, artifactCreatedAt); err != nil {
			return s.failRecoveredOperation(ctx, operation, core.ErrorCodeRestoreFailed)
		}
		latest, err := s.Store.GetTenantByKey(ctx, tenant.TenantKey)
		if err != nil {
			return s.failRecoveredOperation(ctx, operation, core.ErrorCodeRestoreFailed)
		}
		if latest.State == core.TenantRestoring || latest.State == core.TenantArchived {
			if _, err := s.Store.CompareAndSwapTenant(ctx, tenant.TenantKey, latest.RecordVersion, core.Transition{TargetState: string(core.TenantActive), Evidence: map[string]any{"databaseId": string(*tenant.DatabaseId), "recovery": true}}); err != nil {
				return s.failRecoveredOperation(ctx, operation, core.ErrorCodeRestoreFailed)
			}
		}
		return s.completeRecoveredOperation(ctx, operation)
	case core.LifecycleOperationProvision:
		return s.failRecoveredOperation(ctx, operation, core.ErrorCodeProvisioningFailed)
	default:
		return s.failRecoveredOperation(ctx, operation, core.ErrorCodeTenantStateConflict)
	}
}

func (s *Standalone) emitAudit(ctx context.Context, eventType, actorRef string, outcome core.AuditOutcome, privacyClass core.AuditPrivacyClass, evidence map[string]any) error {
	if s.Audit == nil {
		return nil
	}
	event, err := core.NewAuditEvent(eventType, actorRef, outcome, privacyClass, time.Now().UTC())
	if err != nil {
		return err
	}
	if evidence != nil {
		// AuditEvent v1 has no general details map. Evidence-bearing workflows pass
		// only a hash/pseudonymous reference through EvidenceHash; nested privacy
		// evidence belongs in the lifecycle checkpoint/catalog records.
		if value, ok := evidence["evidenceHash"].(string); ok && value != "" {
			event.EvidenceHash = ptr(value)
		}
		if value, ok := evidence["operationId"].(string); ok && value != "" {
			event.OperationId = ptr(core.OperationId(value))
		}
		if value, ok := evidence["tenantKey"].(string); ok && value != "" {
			tk := core.TenantKey(value)
			event.TenantKey = &tk
		}
	}
	return s.Audit.AppendAuditEvent(ctx, event)
}
