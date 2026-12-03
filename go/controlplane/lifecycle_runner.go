package controlplane

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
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
	return err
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

// RecoverInterruptedOperations fails every durable non-terminal lifecycle
// operation after a process restart. Recovery is deliberately conservative:
// an interrupted archive/export is backup evidence failure, an interrupted
// restore is restore failure, and all other lifecycle kinds use the generic
// tenant-state conflict code. Retrying the original idempotency key remains
// possible after this terminal failure evidence is installed.
func (s *Standalone) RecoverInterruptedOperations(ctx context.Context) ([]core.LifecycleOperationRecord, error) {
	page, err := s.Store.ListLifecycleOperations(ctx, core.LifecycleOperationFilter{
		States: []core.LifecycleOperationState{
			core.LifecycleOperationPending, core.LifecycleOperationRunning,
			core.LifecycleOperationBlocked, core.LifecycleOperationWaitingApproval,
		},
	}, core.PageRequest{Limit: ptr(500)})
	if err != nil {
		return nil, err
	}
	recovered := make([]core.LifecycleOperationRecord, 0, len(page.Items))
	for _, operation := range page.Items {
		code := core.ErrorCodeTenantStateConflict
		switch operation.Kind {
		case core.LifecycleOperationArchive, core.LifecycleOperationExport:
			code = core.ErrorCodeBackupFailed
		case core.LifecycleOperationRestore:
			code = core.ErrorCodeRestoreFailed
		}
		updated, err := s.Store.CompareAndSwapLifecycleOperation(ctx, operation.OperationId, operation.RecordVersion, core.Transition{
			ExpectedState: string(operation.State), TargetState: string(core.LifecycleOperationFailed),
			Evidence: map[string]any{"errorCode": string(code)},
		})
		if err != nil {
			reloaded, loadErr := s.Store.GetLifecycleOperation(ctx, operation.OperationId)
			if loadErr != nil {
				return nil, err
			}
			updated = reloaded
		}
		recovered = append(recovered, *updated)
	}
	return recovered, nil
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
