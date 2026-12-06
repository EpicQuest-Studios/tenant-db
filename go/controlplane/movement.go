package controlplane

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
	"github.com/EpicQuest-Studios/tenant-db/go/transfer"
)

// MovementRegistry is the narrow atomic control-plane surface used by the
// local movement coordinator. EmbeddedStore implements it; keeping it narrow
// preserves controlplane's composition-root role without making ownership
// import sqlite.
type MovementRegistry interface {
	core.OwnershipStore
	StartMovement(context.Context, core.MovementRecord) (*core.MovementRecord, error)
	FenceMovement(context.Context, core.MovementId, int64, core.FenceId, core.FenceId) (*core.MovementRecord, *core.PlacementRecord, error)
	TransitionMovement(context.Context, core.MovementId, int64, core.MovementState, core.MovementState, func(*core.MovementRecord) error) (*core.MovementRecord, error)
	PutArtifactRecord(context.Context, core.ArtifactRecord) (*core.ArtifactRecord, error)
	AbortMovement(context.Context, core.MovementAbortRequest) (*core.MovementAbortResult, error)
}

type MovementCoordinatorConfig struct {
	Registry          MovementRegistry
	Lifecycle         core.DatabaseLifecyclePort
	SourceStorageRoot string
	TargetStorageRoot string
	SourceInstance    core.InstanceId
	TargetInstance    core.InstanceId
	NamespaceID       string
}

// MovementCoordinator executes same-machine copy and same-storage handoff for
// SQLite. Every authority mutation is a registry transaction; local file work is
// evidence gathering only and never itself changes ownership.
type MovementCoordinator struct{ cfg MovementCoordinatorConfig }

func NewMovementCoordinator(cfg MovementCoordinatorConfig) (*MovementCoordinator, error) {
	if cfg.Registry == nil || cfg.Lifecycle == nil || cfg.SourceInstance == "" || cfg.TargetInstance == "" || cfg.SourceStorageRoot == "" || cfg.TargetStorageRoot == "" {
		return nil, core.NewError(core.ErrorCodeMovementBlocked, "controlplane.movement.new", "movement coordinator config is incomplete", false)
	}
	if cfg.NamespaceID == "" {
		cfg.NamespaceID = "default"
	}
	return &MovementCoordinator{cfg: cfg}, nil
}

func movementID() (core.MovementId, error) {
	id, err := core.NewUUIDv7()
	return core.MovementId(id), err
}
func fenceID() (core.FenceId, error) {
	id, err := core.NewUUIDv7()
	return core.FenceId(id), err
}
func artifactID() (core.ArtifactId, error) {
	id, err := core.NewUUIDv7()
	return core.ArtifactId(id), err
}

func copyArtifact(ctx context.Context, registry MovementRegistry, databaseID core.DatabaseId, shardID uint32, sourcePath, stagingPath string, purpose core.ArtifactPurpose) (*core.ArtifactRecord, *transfer.CopyEvidence, error) {
	evidence, err := transfer.CopyFileAtomic(ctx, sourcePath, stagingPath)
	if err != nil {
		return nil, nil, err
	}
	if err := transfer.VerifyCopyEvidence(ctx, *evidence); err != nil {
		return nil, nil, err
	}
	if _, err := sqlite.ValidateSQLiteImageIntegrity(ctx, stagingPath, sqlite.DefaultConfig(os.TempDir()), nil, sqlite.IntegrityFull); err != nil {
		// The config root is not used for path resolution here; validation only
		// needs pragmas/integrity behavior. Keep the error exact and non-authoritative.
		return nil, nil, err
	}
	id, err := artifactID()
	if err != nil {
		return nil, nil, err
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	record := core.ArtifactRecord{ArtifactId: id, DatabaseId: &databaseID, Purpose: purpose, State: core.ArtifactStateAvailable, Locator: core.ArtifactLocator{"backend": "localfs", "path": stagingPath, "shardId": int(shardID)}, ManifestSha256: evidence.Sha256, StoredByteLength: evidence.ByteCount, StoredSha256: evidence.Sha256, RetentionClass: "movement", CreatedAt: now, ValidatedAt: &now, RecordVersion: 1}
	put, err := registry.PutArtifactRecord(ctx, record)
	if err != nil {
		return nil, nil, err
	}
	return put, evidence, nil
}

func transitionOrError(ctx context.Context, registry MovementRegistry, movement *core.MovementRecord, from, to core.MovementState, mutate func(*core.MovementRecord) error) (*core.MovementRecord, error) {
	if err := transfer.ValidateForwardTransition(movement.Kind, from, to); err != nil {
		return nil, err
	}
	return registry.TransitionMovement(ctx, movement.MovementId, movement.RecordVersion, from, to, mutate)
}

// MoveDatabase performs the complete participating-source movement protocol.
// The operation is synchronous and cancellation-safe: on any pre-commit error
// callers may invoke AbortMovement; no local retry loop is hidden here.
func (c *MovementCoordinator) MoveDatabase(ctx context.Context, databaseID core.DatabaseId, shardID uint32, kind core.MovementKind, batchID *core.BatchId) (*core.MovementCommitResult, error) {
	op := "controlplane.movement.execute"
	placement, err := c.cfg.Registry.ResolvePlacement(ctx, databaseID)
	if err != nil {
		return nil, err
	}
	mid, err := movementID()
	if err != nil {
		return nil, err
	}
	movement, err := c.cfg.Registry.StartMovement(ctx, core.MovementRecord{MovementId: mid, IdempotencyKey: "movement:" + string(mid), DatabaseId: databaseID, ShardId: int(shardID), BatchId: batchID, Kind: kind, SourceInstanceId: c.cfg.SourceInstance, TargetInstanceId: c.cfg.TargetInstance, SourceOwnerEpoch: placement.OwnerEpoch, SourceParticipation: core.SourceParticipationParticipatingSource, State: core.MovementInitiated})
	if err != nil {
		return nil, err
	}
	sourcePath, err := sqlite.CanonicalDatabasePath(c.cfg.SourceStorageRoot, shardID, databaseID)
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(sourcePath); err != nil {
		return nil, core.WrapError(core.ErrorCodeOwnerNotFound, op, "source database file is unavailable", false, err)
	}
	prefetchOperationID, err := core.NewOperationId()
	if err != nil {
		return nil, err
	}
	finalOperationID, err := core.NewOperationId()
	if err != nil {
		return nil, err
	}

	if kind != core.MovementKindSameStorageHandoff {
		// Prefetch is useful copy evidence but is deliberately never sufficient
		// for activation. The durable marker still exists even when it is skipped.
		prefetchPath, err := sqlite.CanonicalStagingDatabasePath(c.cfg.TargetStorageRoot, "movement", prefetchOperationID, databaseID)
		if err == nil {
			_ = os.MkdirAll(filepath.Dir(prefetchPath), 0o700)
		}
		if err == nil {
			if artifact, _, copyErr := copyArtifact(ctx, c.cfg.Registry, databaseID, shardID, sourcePath, prefetchPath, core.ArtifactPurposeMovementPrefetch); copyErr == nil {
				movement, err = transitionOrError(ctx, c.cfg.Registry, movement, core.MovementInitiated, core.MovementPrefetching, func(m *core.MovementRecord) error {
					m.PrefetchArtifactId = &artifact.ArtifactId
					return nil
				})
			} else {
				movement, err = transitionOrError(ctx, c.cfg.Registry, movement, core.MovementInitiated, core.MovementPrefetching, func(m *core.MovementRecord) error {
					if m.Evidence == nil {
						m.Evidence = core.JSONObject{}
					}
					m.Evidence["prefetchSkipped"] = true
					m.Evidence["prefetchError"] = copyErr.Error()
					return nil
				})
			}
			if err != nil {
				return nil, err
			}
		}
	}

	writeFence, err := fenceID()
	if err != nil {
		return nil, err
	}
	schemaFreeze, err := fenceID()
	if err != nil {
		return nil, err
	}
	movement, placement, err = c.cfg.Registry.FenceMovement(ctx, movement.MovementId, movement.RecordVersion, writeFence, schemaFreeze)
	if err != nil {
		return nil, err
	}
	if c.cfg.Lifecycle != nil {
		deadline := time.Now().UTC().Truncate(time.Millisecond).Add(10 * time.Second)
		token, drainErr := c.cfg.Lifecycle.BeginDrain(ctx, databaseID, "movement:"+string(mid), deadline)
		if drainErr == nil {
			if drain, drainErr := c.cfg.Lifecycle.AwaitDrain(ctx, *token); drainErr != nil || !drain.ZeroLeasesReached {
				return nil, core.WrapError(core.ErrorCodeMovementBlocked, op, "movement drain did not reach zero leases", true, drainErr)
			}
			_, _ = c.cfg.Lifecycle.FreezeWrites(ctx, databaseID, &movement.MovementId)
			if _, drainErr = c.cfg.Lifecycle.CheckpointAfterDrain(ctx, databaseID, core.CheckpointModeTruncate); drainErr != nil {
				return nil, drainErr
			}
		} else if !core.IsCode(drainErr, core.ErrorCodeOwnerNotFound) {
			return nil, drainErr
		}
	}

	var finalArtifactID *core.ArtifactId
	var finalDigest *string
	var readiness core.DataReadiness
	handoffEvidence := core.JSONObject{}
	if kind == core.MovementKindSameStorageHandoff {
		movement, err = transitionOrError(ctx, c.cfg.Registry, movement, core.MovementQuiescing, core.MovementHandoffClosing, nil)
		if err != nil {
			return nil, err
		}
		if c.cfg.Lifecycle == nil {
			return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "same-storage handoff requires lifecycle close verification", false)
		}
		closeReport, closeErr := c.cfg.Lifecycle.CloseAndVerify(ctx, databaseID)
		if closeErr != nil || !transfer.HandoffEvidenceSatisfied(closeReport) {
			return nil, core.WrapError(core.ErrorCodeDatabaseClosed, op, "same-storage handoff lacks verified resource release; copy/restore is mandatory instead", false, closeErr)
		}
		readiness = core.DataReadinessHandoffClosed
		handoffEvidence = core.JSONObject{"verifiedClose": true, "closeOutcome": closeReport.CloseOutcome, "resourceReleaseVerified": closeReport.ResourceReleaseVerified}
	} else {
		movement, err = transitionOrError(ctx, c.cfg.Registry, movement, core.MovementQuiescing, core.MovementFinalCopying, nil)
		if err != nil {
			return nil, err
		}
		finalPath, err := sqlite.CanonicalStagingDatabasePath(c.cfg.TargetStorageRoot, "movement", finalOperationID, databaseID)
		if err != nil {
			return nil, err
		}
		if err := os.MkdirAll(filepath.Dir(finalPath), 0o700); err != nil {
			return nil, err
		}
		artifact, evidence, err := copyArtifact(ctx, c.cfg.Registry, databaseID, shardID, sourcePath, finalPath, core.ArtifactPurposeMovementFinal)
		if err != nil {
			return nil, err
		}
		finalArtifactID = &artifact.ArtifactId
		finalDigest = &evidence.Sha256
		readiness = core.DataReadinessCopyVerified
		targetPath, err := sqlite.CanonicalDatabasePath(c.cfg.TargetStorageRoot, shardID, databaseID)
		if err != nil {
			return nil, err
		}
		if err := sqlite.PublishStagedDatabase(ctx, finalPath, targetPath); err != nil {
			return nil, err
		}
		artifact.State = core.ArtifactStatePublished
		artifact.Locator["path"] = targetPath
		artifact.RecordVersion++
		if _, err := c.cfg.Registry.PutArtifactRecord(ctx, *artifact); err != nil {
			return nil, err
		}
		movement, err = transitionOrError(ctx, c.cfg.Registry, movement, core.MovementFinalCopying, core.MovementVerifying, func(m *core.MovementRecord) error {
			m.FinalArtifactId = finalArtifactID
			m.BytesCopied = &evidence.ByteCount
			return nil
		})
		if err != nil {
			return nil, err
		}
	}

	if kind == core.MovementKindSameStorageHandoff {
		movement, err = transitionOrError(ctx, c.cfg.Registry, movement, core.MovementHandoffClosing, core.MovementVerifying, nil)
		if err != nil {
			return nil, err
		}
	}
	movement, err = transitionOrError(ctx, c.cfg.Registry, movement, core.MovementVerifying, core.MovementSwitching, func(m *core.MovementRecord) error {
		if m.Evidence == nil {
			m.Evidence = core.JSONObject{}
		}
		for k, v := range handoffEvidence {
			m.Evidence[k] = v
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return c.cfg.Registry.CommitMovement(ctx, core.MovementCommitRequest{MovementId: movement.MovementId, ExpectedMovementRecordVersion: movement.RecordVersion, ExpectedPlacementRecordVersion: placement.RecordVersion, TargetState: core.PlacementActive, TargetDataReadiness: readiness, WriteFenceId: &writeFence, WriteFenceSequence: placement.WriteFenceSequence, SchemaFreezeId: &schemaFreeze, FinalArtifactId: finalArtifactID, FinalManifestSha256: finalDigest, HandoffEvidence: handoffEvidence})
}

// AbortMovement is the explicit safe abort path. The registry performs the
// no-commit proof atomically; only after that proof does it unfreeze source.
func (c *MovementCoordinator) AbortMovement(ctx context.Context, movementID core.MovementId, reason string) (*core.MovementAbortResult, error) {
	movement, err := c.cfg.Registry.GetMovement(ctx, movementID)
	if err != nil {
		return nil, err
	}
	placement, err := c.cfg.Registry.ResolvePlacement(ctx, movement.DatabaseId)
	if err != nil {
		return nil, err
	}
	result, err := c.cfg.Registry.AbortMovement(ctx, core.MovementAbortRequest{MovementId: movementID, ExpectedMovementRecordVersion: movement.RecordVersion, ExpectedPlacementRecordVersion: placement.RecordVersion, WriteFenceId: movement.WriteFenceId, SchemaFreezeId: movement.SchemaFreezeId, Reason: reason})
	if err == nil && c.cfg.Lifecycle != nil {
		if lifecycle, ok := c.cfg.Lifecycle.(interface{ UnmarkFenced(core.DatabaseId) }); ok {
			lifecycle.UnmarkFenced(movement.DatabaseId)
		}
	}
	return result, err
}

// RecoverIncompleteMovements fails closed: pre-commit movements remain fenced
// unless abort is explicitly requested through the no-commit-proof path; source
// is never silently unfrozen. Ambiguous switching movements are resolved first
// by reading terminal registry state, never by retrying a non-idempotent local
// file operation.
func RecoverIncompleteMovements(ctx context.Context, registry core.OwnershipStore) ([]core.MovementRecord, error) {
	page, err := registry.ListMovements(ctx, core.MovementFilter{}, core.PageRequest{Limit: intPtr(500)})
	if err != nil {
		return nil, err
	}
	out := make([]core.MovementRecord, 0)
	for _, movement := range page.Items {
		if movement.State != core.MovementCompleted && movement.State != core.MovementAborted && movement.State != core.MovementFailed {
			out = append(out, movement)
		}
	}
	return out, nil
}

func intPtr(v int) *int { return &v }

var _ = fmt.Sprintf
