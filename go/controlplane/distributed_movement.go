package controlplane

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/ownership"
)

// DistributedMovementHooks isolate machine-local execution from portable
// authority transitions. Hooks may call node agents/object storage, but this
// package remains driver/orchestrator independent. ActivateTarget is invoked
// only after committed ownership evidence exists.
type DistributedMovementHooks struct {
	FenceSource           func(context.Context, core.MovementRecord) (core.FenceId, core.FenceId, error)
	CreateArtifact        func(context.Context, core.MovementRecord, core.PlacementRecord) (core.ArtifactRecord, error)
	PrepareTarget         func(context.Context, core.MovementRecord, core.ArtifactRecord) error
	ValidateTarget        func(context.Context, core.MovementRecord, core.ArtifactRecord) error
	ActivateTarget        func(context.Context, core.MovementRecord) error
	CleanupSource         func(context.Context, core.MovementRecord) error
	UnfreezeSource        func(context.Context, core.MovementRecord) error
	QuarantineStaleSource func(context.Context, core.MovementRecord) error
}

type DistributedOwnershipStore interface {
	core.OwnershipStore
	GetArtifactRecord(context.Context, core.ArtifactId) (*core.ArtifactRecord, error)
	StartMovement(context.Context, core.MovementRecord) (*core.MovementRecord, error)
	FreezeMovementSchema(context.Context, core.MovementId, int64, core.FenceId) (*core.MovementRecord, *core.PlacementRecord, error)
	FenceMovement(context.Context, core.MovementId, int64, core.FenceId, core.FenceId) (*core.MovementRecord, *core.PlacementRecord, error)
	TransitionMovement(context.Context, core.MovementId, int64, core.MovementState, core.MovementState, func(*core.MovementRecord) error) (*core.MovementRecord, error)
}

type DistributedMovementController struct {
	Store     DistributedOwnershipStore
	Instances core.InstanceDirectory
	Policy    ownership.FailoverPolicy
	Hooks     DistributedMovementHooks
	Audit     core.AuditSink
	Now       func() time.Time
}

type DistributedMovementRequest struct {
	NamespaceId              string
	DatabaseId               core.DatabaseId
	ShardId                  uint32
	SourceInstanceId         core.InstanceId
	TargetInstanceId         core.InstanceId
	TargetPhysicalShardIndex uint32
	Kind                     core.MovementKind
	FinalArtifactId          core.ArtifactId
	Attestation              *core.AttestationEvidence
	RPO                      time.Duration
	OperatorApproved         bool
	ActorRef                 string
}

type DistributedMovementResult struct {
	Movement           core.MovementRecord
	Placement          core.PlacementRecord
	AlreadyCommitted   bool
	ActivationFinished bool
}

func (c *DistributedMovementController) now() time.Time {
	if c.Now != nil {
		return c.Now().UTC()
	}
	return time.Now().UTC()
}

func (c *DistributedMovementController) audit(ctx context.Context, eventType, actor string, outcome core.AuditOutcome) {
	if c.Audit == nil {
		return
	}
	if actor == "" {
		actor = "system:controlplane"
	}
	if event, err := core.NewAuditEvent(eventType, actor, outcome, core.AuditPrivacyControlPlaneConfidential, c.now()); err == nil {
		_ = c.Audit.AppendAuditEvent(ctx, event)
	}
}

func (c *DistributedMovementController) validateTarget(ctx context.Context, req DistributedMovementRequest) error {
	op := "controlplane.distributed.validate-target"
	if c.Instances == nil {
		return fmt.Errorf("instance directory is required")
	}
	target, err := c.Instances.GetInstance(ctx, req.TargetInstanceId)
	if err != nil {
		return err
	}
	if req.SourceInstanceId == req.TargetInstanceId {
		return core.NewError(core.ErrorCodeMovementBlocked, op, "distributed copy/restore failover target must be a different instance", false)
	}
	if target.State != core.InstanceActive {
		return core.NewError(core.ErrorCodeMovementBlocked, op, "target instance is not active/eligible", false)
	}
	return nil
}

func validateDistributedArtifact(artifact *core.ArtifactRecord, req DistributedMovementRequest) error {
	op := "controlplane.distributed.artifact"
	if artifact.State != core.ArtifactStateAvailable {
		return core.NewError(core.ErrorCodeArtifactCorrupt, op, "artifact is not catalog-available", false)
	}
	if artifact.DatabaseId == nil || *artifact.DatabaseId != req.DatabaseId {
		return core.NewError(core.ErrorCodeArtifactCorrupt, op, "artifact lineage does not match movement database", false)
	}
	if artifact.StoredSha256 == "" || artifact.StoredByteLength == 0 || artifact.ManifestSha256 == "" {
		return core.NewError(core.ErrorCodeArtifactCorrupt, op, "artifact lacks digest/byte/manifest evidence", false)
	}
	if req.Kind == core.MovementKindRestoreFailover {
		if artifact.Coverage != core.ArtifactCoverageCompletePostFreeze && artifact.Coverage != core.ArtifactCoverageConsistentSnapshot && artifact.Coverage != core.ArtifactCoverageArchivePoint {
			return core.NewError(core.ErrorCodeArtifactCorrupt, op, "artifact coverage cannot establish restore RPO", false)
		}
	} else if artifact.Purpose != core.ArtifactPurposeMovementFinal || artifact.Coverage != core.ArtifactCoverageCompletePostFreeze {
		return core.NewError(core.ErrorCodeArtifactCorrupt, op, "copy movement artifact is not complete-post-freeze final coverage", false)
	}
	return nil
}

func (c *DistributedMovementController) bestEffortAbort(ctx context.Context, movement *core.MovementRecord, reason string) {
	if movement == nil {
		return
	}
	placement, err := c.Store.GetPlacement(ctx, movement.DatabaseId)
	if err != nil {
		return
	}
	// The registry result is the no-commit proof. Local unfreeze must never be
	// derived from file/process state or attempted merely because abort was
	// requested; if the registry proof fails, source remains fenced for recovery.
	if _, err := c.Store.AbortMovement(ctx, core.MovementAbortRequest{MovementId: movement.MovementId, ExpectedMovementRecordVersion: movement.RecordVersion, ExpectedPlacementRecordVersion: placement.RecordVersion, WriteFenceId: movement.WriteFenceId, SchemaFreezeId: movement.SchemaFreezeId, Reason: reason, Evidence: core.JSONObject{"noCommitProof": true}}); err == nil && c.Hooks.UnfreezeSource != nil {
		_ = c.Hooks.UnfreezeSource(ctx, *movement)
	}
}

func (c *DistributedMovementController) commitIdempotently(ctx context.Context, req core.MovementCommitRequest) (*core.MovementCommitResult, error) {
	result, err := c.Store.CommitMovement(ctx, req)
	if err == nil {
		return result, nil
	}
	// Ambiguous transport/store failure recovery is terminal-result lookup by
	// exact movement identity. CommitMovement is idempotent: if the first call
	// committed after the client outcome became ambiguous, the retry returns
	// AlreadyCommitted even though the optimistic versions are now stale.
	retry, retryErr := c.Store.CommitMovement(ctx, req)
	if retryErr == nil && retry != nil && retry.AlreadyCommitted {
		return retry, nil
	}
	if retryErr == nil && retry != nil {
		return retry, nil
	}
	return nil, errors.Join(err, retryErr)
}

func (c *DistributedMovementController) markTargetActivated(ctx context.Context, movement *core.MovementRecord) error {
	current, err := c.Store.GetMovement(ctx, movement.MovementId)
	if err != nil {
		return err
	}
	if current.Evidence != nil {
		if v, ok := current.Evidence["targetActivationComplete"].(bool); ok && v {
			return nil
		}
	}
	merged := core.JSONObject{}
	for key, value := range current.Evidence {
		merged[key] = value
	}
	merged["targetActivationComplete"] = true
	_, err = c.Store.CompareAndSwapMovement(ctx, movement.MovementId, current.RecordVersion, core.Transition{ExpectedState: string(core.MovementCompleted), TargetState: string(core.MovementCompleted), Evidence: core.JSONObject{"evidence": merged}})
	return err
}

// Execute performs one authority-safe distributed copy movement or attested
// restore failover. Target bytes are never authority: the registry CAS is the
// sole commit point, ambiguity is retried idempotently, and activation is only
// post-commit. Unattested/unreachable source failure therefore cannot activate.
func (c *DistributedMovementController) Execute(ctx context.Context, req DistributedMovementRequest) (*DistributedMovementResult, error) {
	op := "controlplane.distributed.execute"
	if c.Store == nil {
		return nil, fmt.Errorf("ownership store is required")
	}
	if c.Hooks.PrepareTarget == nil || c.Hooks.ValidateTarget == nil || c.Hooks.ActivateTarget == nil {
		return nil, fmt.Errorf("distributed movement requires target prepare, validation, and post-commit activation hooks")
	}
	if req.Kind != core.MovementKindOperatorMove && req.Kind != core.MovementKindRestoreFailover {
		return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "distributed controller supports operator-move copy and restore-failover", false)
	}
	if err := c.validateTarget(ctx, req); err != nil {
		return nil, err
	}
	restore := req.Kind == core.MovementKindRestoreFailover
	participation := core.SourceParticipationParticipatingSource
	if restore {
		if req.Attestation == nil {
			return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "restore failover requires attestation evidence", false)
		}
		decision, err := c.Policy.Authorize(*req.Attestation, req.RPO, req.OperatorApproved, c.now())
		if err != nil {
			c.audit(ctx, "movement.failover.policy.denied", req.ActorRef, core.AuditOutcomeFailure)
			return nil, err
		}
		if decision == nil || !decision.Allowed {
			return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "restore failover policy did not allow failover", false)
		}
		participation = core.SourceParticipationAttestedSourceDeath
		if _, err := c.Instances.AttestDecommissioned(ctx, req.SourceInstanceId, *req.Attestation); err != nil {
			return nil, err
		}
	}
	var artifact *core.ArtifactRecord
	var err error
	if restore {
		artifact, err = c.Store.GetArtifactRecord(ctx, req.FinalArtifactId)
		if err != nil {
			return nil, err
		}
		if err := validateDistributedArtifact(artifact, req); err != nil {
			return nil, err
		}
	}
	placement, err := c.Store.GetPlacement(ctx, req.DatabaseId)
	if err != nil {
		return nil, err
	}
	movementUUID, err := core.NewUUIDv7()
	if err != nil {
		return nil, err
	}
	movement := core.MovementRecord{MovementId: core.MovementId(movementUUID), IdempotencyKey: "distributed-movement:" + movementUUID, DatabaseId: req.DatabaseId, ShardId: placement.ShardId, Kind: req.Kind, SourceInstanceId: req.SourceInstanceId, TargetInstanceId: req.TargetInstanceId, SourceOwnerEpoch: placement.OwnerEpoch, SourceParticipation: participation, State: core.MovementInitiated, Evidence: core.JSONObject{"namespaceId": req.NamespaceId}}
	started, err := c.Store.StartMovement(ctx, movement)
	if err != nil {
		return nil, err
	}
	movement = *started
	fail := func(err error) (*DistributedMovementResult, error) {
		c.bestEffortAbort(ctx, &movement, err.Error())
		return nil, err
	}
	var writeFence, schemaFreeze core.FenceId
	finalArtifact := req.FinalArtifactId
	transition := func(from, to core.MovementState, mutate func(*core.MovementRecord) error) error {
		next, err := c.Store.TransitionMovement(ctx, movement.MovementId, movement.RecordVersion, from, to, mutate)
		if err != nil {
			return err
		}
		movement = *next
		return nil
	}
	setFinalArtifact := func(m *core.MovementRecord) error {
		m.FinalArtifactId = &finalArtifact
		if m.Evidence == nil {
			m.Evidence = core.JSONObject{}
		}
		m.Evidence["distributed"] = true
		if restore {
			m.Evidence["rpoMilliseconds"] = req.RPO.Milliseconds()
		}
		return nil
	}
	if !restore {
		if c.Hooks.FenceSource == nil || c.Hooks.CreateArtifact == nil {
			return nil, fmt.Errorf("copy movement requires FenceSource and post-fence CreateArtifact hooks")
		}
		writeFence, schemaFreeze, err = c.Hooks.FenceSource(ctx, movement)
		if err != nil {
			return fail(err)
		}
		var frozen *core.MovementRecord
		frozen, _, err = c.Store.FreezeMovementSchema(ctx, movement.MovementId, movement.RecordVersion, schemaFreeze)
		if err != nil {
			return fail(err)
		}
		movement = *frozen
		// Prefetch may be skipped for small/operator-selected copies, but the
		// equivalent durable marker is never collapsed away.
		if err := transition(movement.State, core.MovementPrefetching, func(m *core.MovementRecord) error {
			if m.Evidence == nil {
				m.Evidence = core.JSONObject{}
			}
			m.Evidence["prefetchSkipped"] = true
			m.Evidence["prefetchAuthoritative"] = false
			return nil
		}); err != nil {
			return fail(err)
		}
		var fencedPlacement *core.PlacementRecord
		fencedMovement, fencedPlacement, err := c.Store.FenceMovement(ctx, movement.MovementId, movement.RecordVersion, writeFence, schemaFreeze)
		if err != nil {
			return fail(err)
		}
		movement = *fencedMovement
		placement = fencedPlacement
		// Copy artifacts are created only after the schema freeze and write fence
		// are durable. This is the ordering boundary that makes the artifact a
		// complete-post-freeze authority input rather than a pre-fence guess.
		created, createErr := c.Hooks.CreateArtifact(ctx, movement, *placement)
		if createErr != nil {
			return fail(createErr)
		}
		artifact = &created
		if err := validateDistributedArtifact(artifact, req); err != nil {
			return fail(err)
		}
		finalArtifact = artifact.ArtifactId
	}
	if artifact == nil {
		return fail(fmt.Errorf("movement artifact evidence was not established"))
	}
	// The post-freeze/restoration artifact application and validation states are
	// explicit durable evidence. They are especially important in restore
	// failover, where there is no cooperative source fence to inspect later.
	if err := transition(movement.State, core.MovementFinalCopying, setFinalArtifact); err != nil {
		return fail(err)
	}
	if c.Hooks.PrepareTarget != nil {
		if err := c.Hooks.PrepareTarget(ctx, movement, *artifact); err != nil {
			return fail(err)
		}
	}
	if err := transition(core.MovementFinalCopying, core.MovementVerifying, setFinalArtifact); err != nil {
		return fail(err)
	}
	if c.Hooks.ValidateTarget != nil {
		if err := c.Hooks.ValidateTarget(ctx, movement, *artifact); err != nil {
			return fail(err)
		}
	}
	if err := transition(core.MovementVerifying, core.MovementSwitching, setFinalArtifact); err != nil {
		return fail(err)
	}
	placement, err = c.Store.GetPlacement(ctx, req.DatabaseId)
	if err != nil {
		return fail(err)
	}
	readiness := core.DataReadinessCopyVerified
	if restore {
		readiness = core.DataReadinessRestoreVerified
	}
	handoff := core.JSONObject{"distributed": true, "artifactDigest": artifact.StoredSha256, "artifactCoverage": string(artifact.Coverage), "finalArtifactSha256": artifact.ManifestSha256}
	if restore {
		handoff["rpoMilliseconds"] = req.RPO.Milliseconds()
		handoff["attestationKind"] = string(req.Attestation.Kind)
		handoff["attestationAuthority"] = req.Attestation.AuthorityRef
	}
	commitReq := core.MovementCommitRequest{MovementId: movement.MovementId, ExpectedMovementRecordVersion: movement.RecordVersion, ExpectedPlacementRecordVersion: placement.RecordVersion, TargetDataReadiness: readiness, FinalArtifactId: &finalArtifact, FinalManifestSha256: &artifact.ManifestSha256, HandoffEvidence: handoff, TargetState: core.PlacementActive}
	if !restore {
		commitReq.WriteFenceId = &writeFence
		commitReq.WriteFenceSequence = placement.WriteFenceSequence
		commitReq.SchemaFreezeId = &schemaFreeze
	}
	commit, err := c.commitIdempotently(ctx, commitReq)
	if err != nil {
		return fail(err)
	}
	movement = commit.Movement
	activationFinished := false
	if c.Hooks.ActivateTarget != nil {
		if err := c.Hooks.ActivateTarget(ctx, movement); err != nil {
			return nil, err
		}
		if err := c.markTargetActivated(ctx, &movement); err != nil {
			return nil, err
		}
		activationFinished = true
	}
	if restore && c.Hooks.QuarantineStaleSource != nil {
		if err := c.Hooks.QuarantineStaleSource(ctx, movement); err != nil {
			return nil, err
		}
	} else if c.Hooks.CleanupSource != nil {
		if err := c.Hooks.CleanupSource(ctx, movement); err != nil {
			return nil, err
		}
	}
	if restore {
		c.audit(ctx, "movement.restore-failover.committed", req.ActorRef, core.AuditOutcomeSuccess)
	} else {
		c.audit(ctx, "movement.copy.committed", req.ActorRef, core.AuditOutcomeSuccess)
	}
	return &DistributedMovementResult{Movement: movement, Placement: commit.Placement, AlreadyCommitted: commit.AlreadyCommitted, ActivationFinished: activationFinished}, nil
}

// RecoverPostCommitActivation finishes target validation/activation for a
// movement whose ownership commit is already durable. It deliberately never
// unfreezes or cleans up the source as a way to "repair" activation failure:
// ownership has already moved, so only target-side idempotent revalidation and
// activation evidence may advance.
func (c *DistributedMovementController) RecoverPostCommitActivation(ctx context.Context, movementID core.MovementId) (*core.MovementRecord, error) {
	op := "controlplane.distributed.recover-post-commit"
	if c.Store == nil {
		return nil, fmt.Errorf("ownership store is required")
	}
	if c.Hooks.ValidateTarget == nil || c.Hooks.ActivateTarget == nil {
		return nil, fmt.Errorf("post-commit recovery requires validation and activation hooks")
	}
	movement, err := c.Store.GetMovement(ctx, movementID)
	if err != nil {
		return nil, err
	}
	if movement.State != core.MovementCompleted {
		return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "movement is not committed", false).WithRecordVersion(movement.RecordVersion)
	}
	if movement.Evidence != nil {
		if done, ok := movement.Evidence["targetActivationComplete"].(bool); ok && done {
			return movement, nil
		}
	}
	if movement.FinalArtifactId == nil {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "committed movement lacks final artifact lineage", false)
	}
	artifact, err := c.Store.GetArtifactRecord(ctx, *movement.FinalArtifactId)
	if err != nil {
		return nil, err
	}
	if err := c.Hooks.ValidateTarget(ctx, *movement, *artifact); err != nil {
		return nil, err
	}
	if err := c.Hooks.ActivateTarget(ctx, *movement); err != nil {
		return nil, err
	}
	if err := c.markTargetActivated(ctx, movement); err != nil {
		return nil, err
	}
	return c.Store.GetMovement(ctx, movementID)
}
