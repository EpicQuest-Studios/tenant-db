package controlplane

import (
	"context"
	"os"
	"path/filepath"
	"strings"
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

type movementSchemaFreezer interface {
	FreezeMovementSchema(context.Context, core.MovementId, int64, core.FenceId) (*core.MovementRecord, *core.PlacementRecord, error)
}

type MovementCoordinatorConfig struct {
	Registry          MovementRegistry
	Lifecycle         core.DatabaseLifecyclePort
	Backup            core.OnlineBackupPort
	Artifacts         core.TransferTransport
	Instances         core.InstanceDirectory
	Keys              core.KeyProvider
	KeyID             string
	Compression       core.ArtifactCompression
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
	if cfg.Backup == nil {
		cfg.Backup = sqlite.NewFileOnlineBackupPort(sqlite.DefaultConfig(cfg.SourceStorageRoot))
	}
	if cfg.Artifacts == nil {
		transport, err := transfer.NewLocalFSTransferTransport(context.Background(), transfer.LocalFSConfig{Root: filepath.Join(cfg.TargetStorageRoot, "artifact-transport")})
		if err != nil {
			return nil, err
		}
		cfg.Artifacts = transport
	}
	if cfg.Compression == "" {
		cfg.Compression = core.ArtifactCompressionNone
	}
	if cfg.Instances == nil {
		if instances, ok := cfg.Registry.(core.InstanceDirectory); ok {
			cfg.Instances = instances
		}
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

func transitionOrError(ctx context.Context, registry MovementRegistry, movement *core.MovementRecord, from, to core.MovementState, mutate func(*core.MovementRecord) error) (*core.MovementRecord, error) {
	if err := transfer.ValidateForwardTransition(movement.Kind, from, to); err != nil {
		return nil, err
	}
	return registry.TransitionMovement(ctx, movement.MovementId, movement.RecordVersion, from, to, mutate)
}

func artifactCoverageForPurpose(purpose core.ArtifactPurpose) core.ArtifactCoverage {
	if purpose == core.ArtifactPurposeMovementPrefetch {
		return core.ArtifactCoveragePrefetchNonauthoritative
	}
	return core.ArtifactCoverageCompletePostFreeze
}

// createMovementArtifact produces a consistent SQLite image through the
// driver-backed OnlineBackupPort, packages it as a canonical tdba1 envelope,
// publishes it through the artifact transport, independently verifies it, and
// catalogs complete coverage/lineage evidence. The raw backup staging file is
// operation-local and is removed after immutable artifact publication.
func (c *MovementCoordinator) createMovementArtifact(ctx context.Context, movement *core.MovementRecord, placement *core.PlacementRecord, sourcePath string, operationID core.OperationId, purpose core.ArtifactPurpose) (*core.ArtifactRecord, *core.TenantArtifactManifest, error) {
	op := "controlplane.movement.artifact"
	if purpose != core.ArtifactPurposeMovementPrefetch && purpose != core.ArtifactPurposeMovementFinal {
		return nil, nil, core.NewError(core.ErrorCodeTransferFailed, op, "movement artifact purpose is invalid", false)
	}
	stagingPath, err := sqlite.CanonicalStagingDatabasePath(c.cfg.TargetStorageRoot, "movement", operationID, movement.DatabaseId)
	if err != nil {
		return nil, nil, err
	}
	backup, err := c.cfg.Backup.BackupToStaging(ctx, core.OnlineBackupRequest{
		DatabaseId: movement.DatabaseId, ShardId: uint32(movement.ShardId), SourcePath: sourcePath, StagingPath: stagingPath,
		MovementId: &movement.MovementId, WriteFenceId: movement.WriteFenceId, PostFreeze: purpose == core.ArtifactPurposeMovementFinal,
		IntegrityLevel: string(sqlite.IntegrityFull),
	})
	if err != nil {
		return nil, nil, err
	}
	defer func() {
		_ = os.Remove(stagingPath)
		_ = os.Remove(stagingPath + "-wal")
		_ = os.Remove(stagingPath + "-shm")
	}()
	id, err := artifactID()
	if err != nil {
		return nil, nil, err
	}
	shard := uint32(movement.ShardId)
	now := time.Now().UTC().Truncate(time.Millisecond)
	manifest := core.TenantArtifactManifest{
		FormatVersion: core.TDBA1Version, Envelope: core.ArtifactEnvelopeTDBA1, ArtifactId: id,
		Purpose: purpose, ArtifactKind: core.ArtifactKindSQLiteDatabaseImage, Engine: core.EngineSQLite,
		Isolation: core.IsolationSQLiteDatabase, TenantKey: placement.TenantKey, DatabaseId: &movement.DatabaseId,
		ShardId: &shard, SourceInstanceId: &movement.SourceInstanceId, SourceOwnerEpoch: &movement.SourceOwnerEpoch,
		MovementId: &movement.MovementId, WriteFenceId: movement.WriteFenceId, WriteFenceSequence: placement.WriteFenceSequence,
		Coverage: artifactCoverageForPurpose(purpose), PayloadMediaType: "application/vnd.sqlite3",
		Compression: c.cfg.Compression, CreatedAt: now,
	}
	if backup.SchemaUnitId != "" {
		manifest.SchemaUnitId = &backup.SchemaUnitId
	}
	manifest.TargetSchemaVersion = backup.TargetSchemaVersion
	manifest.AppliedSchemaVersion = backup.AppliedSchemaVersion
	manifest.SchemaFingerprint = backup.SchemaFingerprint
	manifest.SQLiteApplicationId = backup.SQLiteApplicationId
	manifest.TenantDbMetadataVersion = backup.TenantDbMetadataVersion

	input, err := os.Open(backup.OutputPath)
	if err != nil {
		return nil, nil, err
	}
	envelopeFile, err := os.CreateTemp(filepath.Dir(stagingPath), string(id)+"-tdba1-*")
	if err != nil {
		_ = input.Close()
		return nil, nil, err
	}
	envelopePath := envelopeFile.Name()
	writeResult, writeErr := core.WriteEnvelope(ctx, envelopeFile, manifest, input, core.EnvelopeWriteOptions{KeyProvider: c.cfg.Keys, KeyID: c.cfg.KeyID, TempDir: filepath.Dir(stagingPath)})
	syncErr := envelopeFile.Sync()
	closeErr := envelopeFile.Close()
	inputCloseErr := input.Close()
	if err := firstErr(writeErr, syncErr, closeErr, inputCloseErr); err != nil {
		_ = os.Remove(envelopePath)
		return nil, nil, err
	}
	storedManifest := writeResult.Manifest
	storedManifest.StoredByteLength = writeResult.StoredByteLength
	storedManifest.StoredSha256 = writeResult.StoredSha256
	envelopeReader, err := os.Open(envelopePath)
	if err != nil {
		_ = os.Remove(envelopePath)
		return nil, nil, err
	}
	locator, putErr := c.cfg.Artifacts.PutArtifact(ctx, storedManifest, envelopeReader)
	readerCloseErr := envelopeReader.Close()
	_ = os.Remove(envelopePath)
	if err := firstErr(putErr, readerCloseErr); err != nil {
		return nil, nil, err
	}
	verification, err := c.cfg.Artifacts.VerifyArtifact(ctx, locator, storedManifest)
	if err != nil {
		return nil, nil, err
	}
	if !verification.Verified {
		return nil, nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "movement artifact verification was not affirmative", false)
	}
	manifestDigest, err := core.ManifestHeaderSha256(storedManifest)
	if err != nil {
		return nil, nil, err
	}
	validatedAt := time.Now().UTC().Truncate(time.Millisecond)
	record := core.ArtifactRecord{
		ArtifactId: id, TenantKey: placement.TenantKey, DatabaseId: &movement.DatabaseId, Purpose: purpose,
		Coverage: artifactCoverageForPurpose(purpose), State: core.ArtifactStateAvailable, Locator: locator,
		ManifestSha256: manifestDigest, StoredByteLength: verification.StoredByteLength, StoredSha256: verification.StoredSha256,
		RetentionClass: "movement", CreatedAt: now, ValidatedAt: &validatedAt, RecordVersion: 1,
	}
	cataloged, err := c.cfg.Registry.PutArtifactRecord(ctx, record)
	if err != nil {
		return nil, nil, err
	}
	return cataloged, &storedManifest, nil
}

func removeRestoreStaging(path string) {
	_ = os.Remove(path)
	_ = os.Remove(path + "-wal")
	_ = os.Remove(path + "-shm")
}

// restoreFinalArtifactToTargetStaging decrypts/decompresses/verifies the tdba1
// envelope into operation-owned target staging. The staging file is validated
// as a SQLite image but is not canonical serving data until post-commit publish.
func (c *MovementCoordinator) restoreFinalArtifactToTargetStaging(ctx context.Context, artifact *core.ArtifactRecord, targetStagingPath string) error {
	op := "controlplane.movement.restoreTarget"
	if artifact.Purpose != core.ArtifactPurposeMovementFinal || artifact.Coverage != core.ArtifactCoverageCompletePostFreeze || artifact.State != core.ArtifactStateAvailable {
		return core.NewError(core.ErrorCodeTransferFailed, op, "final artifact is not an available complete-post-freeze movement artifact", false)
	}
	header, stream, err := c.cfg.Artifacts.GetArtifact(ctx, artifact.Locator)
	if err != nil {
		return err
	}
	defer stream.Close()
	if header.ArtifactId != artifact.ArtifactId || header.Purpose != artifact.Purpose || header.Coverage != artifact.Coverage || header.DatabaseId == nil || *header.DatabaseId != *artifact.DatabaseId {
		return core.NewError(core.ErrorCodeArtifactCorrupt, op, "artifact header lineage does not match catalog evidence", false)
	}
	headerDigest, err := core.ManifestHeaderSha256(*header)
	if err != nil {
		return err
	}
	if headerDigest != artifact.ManifestSha256 {
		return core.NewError(core.ErrorCodeArtifactCorrupt, op, "artifact header digest does not match catalog evidence", false)
	}
	if err := os.MkdirAll(filepath.Dir(targetStagingPath), 0o700); err != nil {
		return err
	}
	out, err := os.OpenFile(targetStagingPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, readErr := core.ReadEnvelope(ctx, stream, out, core.EnvelopeReadOptions{KeyProvider: c.cfg.Keys})
	syncErr := out.Sync()
	closeErr := out.Close()
	if err := firstErr(readErr, syncErr, closeErr); err != nil {
		removeRestoreStaging(targetStagingPath)
		return err
	}
	if _, err := sqlite.ValidateSQLiteImageIntegrity(ctx, targetStagingPath, sqlite.DefaultConfig(c.cfg.TargetStorageRoot), nil, sqlite.IntegrityFull); err != nil {
		removeRestoreStaging(targetStagingPath)
		return err
	}
	if err := sqlite.FsyncDatabaseAndDirectory(ctx, targetStagingPath); err != nil {
		removeRestoreStaging(targetStagingPath)
		return err
	}
	return nil
}

func quarantineStagedFileSet(storageRoot, path, label string) error {
	if strings.TrimSpace(path) == "" {
		return nil
	}
	if _, err := os.Lstat(path); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return err
	}
	if label == "" || strings.ContainsAny(label, `/\\`) {
		label = "unlabeled"
	}
	qdir := filepath.Join(storageRoot, "sqlite", "quarantine", "movement-staging", label)
	if err := os.MkdirAll(qdir, 0o700); err != nil {
		return err
	}
	for _, src := range []string{path, path + "-wal", path + "-shm"} {
		if _, err := os.Lstat(src); err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return err
		}
		dst := filepath.Join(qdir, filepath.Base(src))
		if _, err := os.Lstat(dst); err == nil {
			_ = os.Remove(dst)
		}
		if err := os.Rename(src, dst); err != nil {
			return err
		}
		_ = os.Chmod(dst, 0o600)
	}
	return nil
}

func ownerUnreachableError(op string, err error) error {
	if err == nil {
		return nil
	}
	if core.IsCode(err, core.ErrorCodeOwnerNotFound) {
		return core.WrapError(core.ErrorCodeMovementBlocked, op, "owner quiescence is not verifiable because the owner handle is absent/unreachable", true, err)
	}
	return err
}

// verifySameStorageHandoff requires both instance-directory affinity evidence
// and exact canonical path/file identity. Any uncertainty selects copy/restore.
func (c *MovementCoordinator) verifySameStorageHandoff(ctx context.Context, shardID uint32, databaseID core.DatabaseId) (bool, error) {
	if c.cfg.Instances == nil {
		return false, nil
	}
	compatible, err := c.cfg.Instances.IsStorageCompatible(ctx, c.cfg.SourceInstance, c.cfg.TargetInstance)
	if err != nil || !compatible {
		return false, nil
	}
	sourcePath, err := sqlite.CanonicalDatabasePath(c.cfg.SourceStorageRoot, shardID, databaseID)
	if err != nil {
		return false, err
	}
	targetPath, err := sqlite.CanonicalDatabasePath(c.cfg.TargetStorageRoot, shardID, databaseID)
	if err != nil {
		return false, err
	}
	if filepath.Clean(sourcePath) != filepath.Clean(targetPath) {
		return false, nil
	}
	sourceInfo, err := os.Stat(sourcePath)
	if err != nil {
		return false, err
	}
	targetInfo, err := os.Stat(targetPath)
	if err != nil {
		return false, err
	}
	return os.SameFile(sourceInfo, targetInfo), nil
}

// MoveDatabase performs the complete participating-source movement protocol.
// Schema freeze is durable before the first snapshot; write freeze precedes
// drain; the final artifact is a complete post-freeze tdba1 Online Backup
// artifact; target bytes remain staging-only until after atomic commit.
func (c *MovementCoordinator) MoveDatabase(ctx context.Context, databaseID core.DatabaseId, shardID uint32, kind core.MovementKind, batchID *core.BatchId) (*core.MovementCommitResult, error) {
	op := "controlplane.movement.execute"
	placement, err := c.cfg.Registry.ResolvePlacement(ctx, databaseID)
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
	effectiveKind := kind
	fallbackEvidence := core.JSONObject{}
	if kind == core.MovementKindSameStorageHandoff {
		verified, verifyErr := c.verifySameStorageHandoff(ctx, shardID, databaseID)
		if verifyErr != nil {
			return nil, verifyErr
		}
		if !verified {
			effectiveKind = core.MovementKindOperatorMove
			fallbackEvidence["sameStorageHandoffVerified"] = false
			fallbackEvidence["sameStorageHandoffFallback"] = "copy-restore"
			fallbackEvidence["requestedMovementKind"] = string(core.MovementKindSameStorageHandoff)
		} else {
			fallbackEvidence["sameStorageHandoffVerified"] = true
		}
	}
	if effectiveKind != core.MovementKindSameStorageHandoff {
		targetPath, pathErr := sqlite.CanonicalDatabasePath(c.cfg.TargetStorageRoot, shardID, databaseID)
		if pathErr != nil {
			return nil, pathErr
		}
		if filepath.Clean(sourcePath) == filepath.Clean(targetPath) {
			return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "copy/restore fallback cannot use a target path identical to the authoritative source", false)
		}
		if _, statErr := os.Lstat(targetPath); statErr == nil {
			return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "canonical target path already exists and will not be overwritten", false)
		} else if !os.IsNotExist(statErr) {
			return nil, statErr
		}
	}
	mid, err := movementID()
	if err != nil {
		return nil, err
	}
	movement, err := c.cfg.Registry.StartMovement(ctx, core.MovementRecord{MovementId: mid, IdempotencyKey: "movement:" + string(mid), DatabaseId: databaseID, ShardId: int(shardID), BatchId: batchID, Kind: effectiveKind, SourceInstanceId: c.cfg.SourceInstance, TargetInstanceId: c.cfg.TargetInstance, SourceOwnerEpoch: placement.OwnerEpoch, SourceParticipation: core.SourceParticipationParticipatingSource, State: core.MovementInitiated, Evidence: fallbackEvidence})
	if err != nil {
		return nil, err
	}
	writeFence, err := fenceID()
	if err != nil {
		return nil, err
	}
	schemaFreeze, err := fenceID()
	if err != nil {
		return nil, err
	}
	freezer, ok := c.cfg.Registry.(movementSchemaFreezer)
	if !ok {
		return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "ownership registry does not support durable pre-snapshot schema freeze", false)
	}
	movement, placement, err = freezer.FreezeMovementSchema(ctx, movement.MovementId, movement.RecordVersion, schemaFreeze)
	if err != nil {
		return nil, err
	}

	var targetStagingPath string
	committed := false
	defer func() {
		if !committed && targetStagingPath != "" {
			_ = quarantineStagedFileSet(c.cfg.TargetStorageRoot, targetStagingPath, "failed-"+string(mid))
		}
	}()

	if effectiveKind != core.MovementKindSameStorageHandoff {
		prefetchOperationID, err := core.NewOperationId()
		if err != nil {
			return nil, err
		}
		if artifact, _, copyErr := c.createMovementArtifact(ctx, movement, placement, sourcePath, prefetchOperationID, core.ArtifactPurposeMovementPrefetch); copyErr == nil {
			movement, err = transitionOrError(ctx, c.cfg.Registry, movement, core.MovementInitiated, core.MovementPrefetching, func(m *core.MovementRecord) error {
				m.PrefetchArtifactId = &artifact.ArtifactId
				if m.Evidence == nil {
					m.Evidence = core.JSONObject{}
				}
				m.Evidence["prefetchCoverage"] = string(core.ArtifactCoveragePrefetchNonauthoritative)
				m.Evidence["prefetchArtifactSha256"] = artifact.ManifestSha256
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

	movement, placement, err = c.cfg.Registry.FenceMovement(ctx, movement.MovementId, movement.RecordVersion, writeFence, schemaFreeze)
	if err != nil {
		return nil, err
	}
	deadline := time.Now().UTC().Truncate(time.Millisecond).Add(10 * time.Second)
	if _, err := c.cfg.Lifecycle.FreezeWrites(ctx, databaseID, &movement.MovementId); err != nil {
		return nil, ownerUnreachableError(op, err)
	}
	token, err := c.cfg.Lifecycle.BeginDrain(ctx, databaseID, "movement:"+string(mid), deadline)
	if err != nil {
		return nil, ownerUnreachableError(op, err)
	}
	drain, err := c.cfg.Lifecycle.AwaitDrain(ctx, *token)
	if err != nil {
		return nil, ownerUnreachableError(op, err)
	}
	if drain == nil || !drain.ZeroLeasesReached {
		return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "movement drain did not reach zero leases", true)
	}
	if _, err := c.cfg.Lifecycle.CheckpointAfterDrain(ctx, databaseID, core.CheckpointModeTruncate); err != nil {
		return nil, err
	}

	var finalArtifactID *core.ArtifactId
	var finalDigest *string
	var readiness core.DataReadiness
	handoffEvidence := core.JSONObject{}
	if effectiveKind == core.MovementKindSameStorageHandoff {
		movement, err = transitionOrError(ctx, c.cfg.Registry, movement, core.MovementQuiescing, core.MovementHandoffClosing, nil)
		if err != nil {
			return nil, err
		}
		closeReport, closeErr := c.cfg.Lifecycle.CloseAndVerify(ctx, databaseID)
		if closeErr != nil || !transfer.HandoffEvidenceSatisfied(closeReport) {
			return nil, core.WrapError(core.ErrorCodeDatabaseClosed, op, "same-storage handoff lacks verified resource release; copy/restore is mandatory instead", false, closeErr)
		}
		readiness = core.DataReadinessHandoffClosed
		handoffEvidence = core.JSONObject{"verifiedClose": true, "closeOutcome": closeReport.CloseOutcome, "resourceReleaseVerified": closeReport.ResourceReleaseVerified}
		movement, err = transitionOrError(ctx, c.cfg.Registry, movement, core.MovementHandoffClosing, core.MovementVerifying, nil)
		if err != nil {
			return nil, err
		}
	} else {
		movement, err = transitionOrError(ctx, c.cfg.Registry, movement, core.MovementQuiescing, core.MovementFinalCopying, nil)
		if err != nil {
			return nil, err
		}
		finalOperationID, err := core.NewOperationId()
		if err != nil {
			return nil, err
		}
		artifact, _, err := c.createMovementArtifact(ctx, movement, placement, sourcePath, finalOperationID, core.ArtifactPurposeMovementFinal)
		if err != nil {
			return nil, err
		}
		restoreOperationID, err := core.NewOperationId()
		if err != nil {
			return nil, err
		}
		targetStagingPath, err = sqlite.CanonicalStagingDatabasePath(c.cfg.TargetStorageRoot, "movement", restoreOperationID, databaseID)
		if err != nil {
			return nil, err
		}
		if err := c.restoreFinalArtifactToTargetStaging(ctx, artifact, targetStagingPath); err != nil {
			return nil, err
		}
		finalArtifactID = &artifact.ArtifactId
		digest := artifact.ManifestSha256
		finalDigest = &digest
		readiness = core.DataReadinessCopyVerified
		movement, err = transitionOrError(ctx, c.cfg.Registry, movement, core.MovementFinalCopying, core.MovementVerifying, func(m *core.MovementRecord) error {
			m.FinalArtifactId = finalArtifactID
			m.BytesCopied = &artifact.StoredByteLength
			if m.Evidence == nil {
				m.Evidence = core.JSONObject{}
			}
			m.Evidence["targetStagingPath"] = targetStagingPath
			m.Evidence["finalArtifactSha256"] = artifact.ManifestSha256
			m.Evidence["finalArtifactCoverage"] = string(core.ArtifactCoverageCompletePostFreeze)
			m.Evidence["artifactEnvelope"] = string(core.ArtifactEnvelopeTDBA1)
			m.Evidence["backupMethod"] = string(sqlite.BackupMethodOnlineBackup)
			return nil
		})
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
		m.Evidence["targetVerificationComplete"] = true
		return nil
	})
	if err != nil {
		return nil, err
	}
	result, err := c.cfg.Registry.CommitMovement(ctx, core.MovementCommitRequest{MovementId: movement.MovementId, ExpectedMovementRecordVersion: movement.RecordVersion, ExpectedPlacementRecordVersion: placement.RecordVersion, TargetState: core.PlacementActive, TargetDataReadiness: readiness, WriteFenceId: &writeFence, WriteFenceSequence: placement.WriteFenceSequence, SchemaFreezeId: &schemaFreeze, FinalArtifactId: finalArtifactID, FinalManifestSha256: finalDigest, HandoffEvidence: handoffEvidence})
	if err != nil {
		return nil, err
	}
	committed = true
	if effectiveKind != core.MovementKindSameStorageHandoff {
		targetPath, err := sqlite.CanonicalDatabasePath(c.cfg.TargetStorageRoot, shardID, databaseID)
		if err != nil {
			return result, err
		}
		if err := sqlite.PublishStagedDatabase(ctx, targetStagingPath, targetPath); err != nil {
			return result, err
		}
		targetStagingPath = ""
		operationID, idErr := core.NewOperationId()
		if idErr != nil {
			return result, idErr
		}
		quarantineID, idErr := core.NewUUIDv7()
		if idErr != nil {
			return result, idErr
		}
		if _, err := sqlite.QuarantineFileSet(c.cfg.SourceStorageRoot, shardID, databaseID, quarantineID, "movement-post-commit-source", &operationID); err != nil {
			return result, core.WrapError(core.ErrorCodeMovementBlocked, op, "source quarantine after movement commit failed", true, err)
		}
	}
	return result, nil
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
	if err == nil {
		if staging, ok := movement.Evidence["targetStagingPath"].(string); ok {
			if cleanupErr := quarantineStagedFileSet(c.cfg.TargetStorageRoot, staging, "abort-"+string(movementID)); cleanupErr != nil {
				return result, cleanupErr
			}
		}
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
	out := make([]core.MovementRecord, 0)
	cursor := ""
	for {
		limit := 500
		page, err := registry.ListMovements(ctx, core.MovementFilter{}, core.PageRequest{Limit: &limit, Cursor: cursor})
		if err != nil {
			return nil, err
		}
		for _, movement := range page.Items {
			if movement.State != core.MovementCompleted && movement.State != core.MovementAborted && movement.State != core.MovementFailed {
				out = append(out, movement)
			}
		}
		if page.NextCursor == "" {
			return out, nil
		}
		cursor = page.NextCursor
	}
}
