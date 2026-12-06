package controlplane

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/url"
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

type TargetStorageRootResolver func(context.Context, core.InstanceId) (string, error)

type MovementCoordinatorConfig struct {
	Registry                    MovementRegistry
	Lifecycle                   core.DatabaseLifecyclePort
	Backup                      core.OnlineBackupPort
	Artifacts                   core.TransferTransport
	Instances                   core.InstanceDirectory
	Keys                        core.KeyProvider
	KeyID                       string
	Compression                 core.ArtifactCompression
	SourceStorageRoot           string
	TargetStorageRoot           string
	SourceInstance              core.InstanceId
	TargetInstance              core.InstanceId
	NamespaceID                 string
	SchemaReconciliationBarrier SchemaReconciliationBarrier
	TargetStorageRoots          map[core.InstanceId]string
	TargetStorageRootResolver   TargetStorageRootResolver
}

// SchemaReconciliationBarrier is the control-plane precondition that active
// claimed/reconciling/verifying schema work must finish before the first
// movement snapshot. Implementations must fail closed rather than inferring
// quiescence from missing local knowledge.
type SchemaReconciliationBarrier interface {
	AssertNoActiveReconciliation(context.Context, core.DatabaseId) error
}

type schemaUnitGetter interface {
	GetSchemaUnit(context.Context, core.SchemaUnitId) (*core.SchemaUnitRecord, error)
}

// DirectorySchemaReconciliationBarrier implements the reference barrier using
// durable schema-unit records. SQLite database tenants use sqlite-db/<id>;
// physical shard units use sqlite-shard/<id>. Missing unit records mean no
// reconciliation has been scheduled; active claim/reconcile/verify states block
// retryably.
type DirectorySchemaReconciliationBarrier struct{ directory schemaUnitGetter }

func NewDirectorySchemaReconciliationBarrier(directory schemaUnitGetter) (*DirectorySchemaReconciliationBarrier, error) {
	if directory == nil {
		return nil, core.NewError(core.ErrorCodeMovementBlocked, "controlplane.schemaReconciliationBarrier.new", "schema unit directory is required", false)
	}
	return &DirectorySchemaReconciliationBarrier{directory: directory}, nil
}

func (b *DirectorySchemaReconciliationBarrier) AssertNoActiveReconciliation(ctx context.Context, databaseID core.DatabaseId) error {
	active := make([]string, 0, 2)
	for _, schemaUnitID := range []core.SchemaUnitId{core.SchemaUnitId("sqlite-db/" + string(databaseID)), core.SchemaUnitId("sqlite-shard/" + string(databaseID))} {
		unit, err := b.directory.GetSchemaUnit(ctx, schemaUnitID)
		if err != nil {
			// Only an explicitly marked record absence is quiescent. Backend,
			// driver, schema, corruption, and closed-registry errors all fail closed.
			if core.IsRecordNotFound(err) {
				continue
			}
			return err
		}
		switch unit.State {
		case core.SchemaUnitClaimed, core.SchemaUnitReconciling, core.SchemaUnitVerifying:
			active = append(active, string(schemaUnitID)+":"+string(unit.State))
		}
	}
	if len(active) != 0 {
		return core.NewError(core.ErrorCodeMovementBlocked, "controlplane.schemaReconciliationBarrier", "schema reconciliation is active and must finish before movement snapshot: "+strings.Join(active, ","), true)
	}
	return nil
}

type storageURIPath struct {
	path     string
	relative bool
}

func parseStorageURIPath(raw string) (storageURIPath, error) {
	if strings.TrimSpace(raw) == "" {
		return storageURIPath{}, fmt.Errorf("storageUri is empty")
	}
	if strings.HasPrefix(raw, "file:") {
		u, err := url.Parse(raw)
		if err != nil {
			return storageURIPath{}, err
		}
		if u.Scheme != "file" || u.RawQuery != "" || u.Fragment != "" {
			return storageURIPath{}, fmt.Errorf("unsupported file storageUri %q", raw)
		}
		if u.Opaque != "" {
			return storageURIPath{path: filepath.FromSlash(u.Opaque), relative: !filepath.IsAbs(filepath.FromSlash(u.Opaque))}, nil
		}
		if u.Host != "" && u.Host != "localhost" {
			return storageURIPath{}, fmt.Errorf("file storageUri host %q is not local", u.Host)
		}
		if u.Path == "" {
			return storageURIPath{}, fmt.Errorf("file storageUri has no path")
		}
		path := filepath.FromSlash(u.Path)
		return storageURIPath{path: path, relative: !filepath.IsAbs(path)}, nil
	}
	if strings.Contains(raw, "://") {
		return storageURIPath{}, fmt.Errorf("unsupported storageUri scheme in %q", raw)
	}
	path := filepath.FromSlash(raw)
	return storageURIPath{path: path, relative: !filepath.IsAbs(path)}, nil
}

func fileURIForPath(path string) string {
	return (&url.URL{Scheme: "file", Path: filepath.ToSlash(path)}).String()
}

func cleanStorageRoot(root string) (string, error) {
	if strings.TrimSpace(root) == "" {
		return "", fmt.Errorf("storage root must not be empty")
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		abs = resolved
	}
	return filepath.Clean(abs), nil
}

func pathWithinRoot(root, path string) bool {
	root = filepath.Clean(root)
	path = filepath.Clean(path)
	return path == root || strings.HasPrefix(path, root+string(os.PathSeparator))
}

// resolvePathSymlinks canonicalizes the existing prefix of a path. Movement
// storage roots are symlink-resolved; without this users on platforms whose
// temporary directories themselves contain symlinks would be rejected even
// though the bytes are inside the authoritative root.
func resolvePathSymlinks(path string) string {
	if resolved, err := filepath.EvalSymlinks(path); err == nil {
		return filepath.Clean(resolved)
	}
	current := filepath.Clean(path)
	missing := make([]string, 0)
	for {
		if resolved, err := filepath.EvalSymlinks(current); err == nil {
			for i := len(missing) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, missing[i])
			}
			return filepath.Clean(resolved)
		}
		parent := filepath.Dir(current)
		if parent == current {
			return filepath.Clean(path)
		}
		missing = append(missing, filepath.Base(current))
		current = parent
	}
}

func resolveStorageURIAgainstRoot(storageRoot, rawURI string) (string, error) {
	ref, err := parseStorageURIPath(rawURI)
	if err != nil {
		return "", err
	}
	root, err := cleanStorageRoot(storageRoot)
	if err != nil {
		return "", err
	}
	path := ref.path
	if ref.relative {
		path = filepath.Join(root, path)
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	abs = resolvePathSymlinks(abs)
	if !pathWithinRoot(root, abs) {
		return "", fmt.Errorf("storageUri path escapes instance storage root")
	}
	return abs, nil
}

type movementDatabasePaths struct {
	sourcePath     string
	targetPath     string
	sourceURI      string
	targetURI      string
	relativeDBPath string
	sourceRoot     string
	targetRoot     string
}

func (c *MovementCoordinator) pathsForPlacement(placement *core.PlacementRecord) (*movementDatabasePaths, error) {
	sourceRoot, err := cleanStorageRoot(c.cfg.SourceStorageRoot)
	if err != nil {
		return nil, err
	}
	targetRoot, err := cleanStorageRoot(c.cfg.TargetStorageRoot)
	if err != nil {
		return nil, err
	}
	sourcePath, err := resolveStorageURIAgainstRoot(sourceRoot, placement.StorageUri)
	if err != nil {
		return nil, err
	}
	rel, err := filepath.Rel(sourceRoot, sourcePath)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
		return nil, fmt.Errorf("source storageUri is outside the source storage root")
	}
	targetPath := filepath.Clean(filepath.Join(targetRoot, rel))
	if !pathWithinRoot(targetRoot, targetPath) {
		return nil, fmt.Errorf("target database path escapes target storage root")
	}
	return &movementDatabasePaths{
		sourcePath: sourcePath, targetPath: targetPath,
		sourceURI: placement.StorageUri, targetURI: fileURIForPath(targetPath),
		relativeDBPath: rel, sourceRoot: sourceRoot, targetRoot: targetRoot,
	}, nil
}

func storageRootFromAffinity(affinity string) (string, bool) {
	ref, err := parseStorageURIPath(affinity)
	if err != nil || ref.relative {
		return "", false
	}
	path := filepath.Clean(ref.path)
	if st, err := os.Stat(path); err != nil || !st.IsDir() {
		return "", false
	}
	return path, true
}

// ForTarget constructs the per-target movement coordinator used by
// redistribution. The target instance identity is never silently reused across
// batches. Explicit target roots win; file-shaped instance storage affinity is
// used when it names an existing local root; otherwise the base target root is
// retained for single-root/same-storage compositions.
func (c *MovementCoordinator) ForTarget(ctx context.Context, target core.InstanceId) (*MovementCoordinator, error) {
	if target == "" {
		return nil, core.NewError(core.ErrorCodeMovementBlocked, "controlplane.movement.forTarget", "target instance is empty", false)
	}
	cfg := c.cfg
	cfg.TargetInstance = target
	var resolved string
	if cfg.TargetStorageRoots != nil {
		resolved = cfg.TargetStorageRoots[target]
	}
	if resolved == "" && cfg.TargetStorageRootResolver != nil {
		root, err := cfg.TargetStorageRootResolver(ctx, target)
		if err != nil {
			return nil, err
		}
		resolved = root
	}
	if resolved == "" && cfg.Instances != nil {
		if instance, err := cfg.Instances.GetInstance(ctx, target); err == nil && instance != nil {
			if root, ok := storageRootFromAffinity(instance.StorageAffinity); ok {
				resolved = root
			}
		}
	}
	if resolved != "" {
		cfg.TargetStorageRoot = resolved
	} else if target == c.cfg.TargetInstance {
		return c, nil
	}
	return NewMovementCoordinator(cfg)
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
	if cfg.SchemaReconciliationBarrier == nil {
		if directory, ok := cfg.Registry.(schemaUnitGetter); ok {
			barrier, err := NewDirectorySchemaReconciliationBarrier(directory)
			if err != nil {
				return nil, err
			}
			cfg.SchemaReconciliationBarrier = barrier
		}
	}
	if cfg.SchemaReconciliationBarrier == nil {
		return nil, core.NewError(core.ErrorCodeMovementBlocked, "controlplane.movement.new", "schema reconciliation barrier is required", false)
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
func (c *MovementCoordinator) createMovementArtifact(ctx context.Context, movement *core.MovementRecord, placement *core.PlacementRecord, sourcePath string, operationID core.OperationId, purpose core.ArtifactPurpose) (resultArtifact *core.ArtifactRecord, resultManifest *core.TenantArtifactManifest, resultErr error) {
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
		if cleanupErr := removeFileSet(stagingPath); cleanupErr != nil {
			cleanupErr = core.WrapError(core.ErrorCodeMovementBlocked, op, "movement artifact backup staging cleanup failed", true, cleanupErr)
			if resultErr == nil {
				resultArtifact, resultManifest = nil, nil
				resultErr = cleanupErr
			} else {
				resultErr = errors.Join(resultErr, cleanupErr)
			}
		}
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
		if removeErr := os.Remove(envelopePath); removeErr != nil && !os.IsNotExist(removeErr) {
			return nil, nil, errors.Join(err, removeErr)
		}
		return nil, nil, err
	}
	storedManifest := writeResult.Manifest
	storedManifest.StoredByteLength = writeResult.StoredByteLength
	storedManifest.StoredSha256 = writeResult.StoredSha256
	envelopeReader, err := os.Open(envelopePath)
	if err != nil {
		if removeErr := os.Remove(envelopePath); removeErr != nil && !os.IsNotExist(removeErr) {
			return nil, nil, errors.Join(err, removeErr)
		}
		return nil, nil, err
	}
	locator, putErr := c.cfg.Artifacts.PutArtifact(ctx, storedManifest, envelopeReader)
	readerCloseErr := envelopeReader.Close()
	removeEnvelopeErr := os.Remove(envelopePath)
	if removeEnvelopeErr != nil && os.IsNotExist(removeEnvelopeErr) {
		removeEnvelopeErr = nil
	}
	if err := firstErr(putErr, readerCloseErr, removeEnvelopeErr); err != nil {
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
	if locator == nil {
		locator = core.ArtifactLocator{}
	}
	lineage := map[string]any{"purpose": string(purpose), "coverage": string(artifactCoverageForPurpose(purpose)), "movementId": string(movement.MovementId)}
	if movement.WriteFenceId != nil {
		lineage["writeFenceId"] = string(*movement.WriteFenceId)
	}
	if placement.WriteFenceSequence != nil {
		lineage["writeFenceSequence"] = *placement.WriteFenceSequence
	}
	locator["metadata"] = lineage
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

func removeFileSet(path string) error {
	if strings.TrimSpace(path) == "" {
		return nil
	}
	var result error
	for _, candidate := range []string{path, path + "-wal", path + "-shm"} {
		if err := os.Remove(candidate); err != nil && !os.IsNotExist(err) {
			result = errors.Join(result, err)
		}
	}
	return result
}

func removeRestoreStaging(path string) error { return removeFileSet(path) }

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
		return errors.Join(err, removeRestoreStaging(targetStagingPath))
	}
	if _, err := sqlite.ValidateSQLiteImageIntegrity(ctx, targetStagingPath, sqlite.DefaultConfig(c.cfg.TargetStorageRoot), nil, sqlite.IntegrityFull); err != nil {
		return errors.Join(err, removeRestoreStaging(targetStagingPath))
	}
	if err := sqlite.FsyncDatabaseAndDirectory(ctx, targetStagingPath); err != nil {
		return errors.Join(err, removeRestoreStaging(targetStagingPath))
	}
	return nil
}

func quarantineStagedFileSet(storageRoot, path, label string) error {
	if strings.TrimSpace(path) == "" {
		return nil
	}
	if label == "" || strings.ContainsAny(label, `/\\`) {
		label = "unlabeled"
	}
	root, err := cleanStorageRoot(storageRoot)
	if err != nil {
		return err
	}
	absPath, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	if !pathWithinRoot(root, resolvePathSymlinks(absPath)) {
		return fmt.Errorf("movement staging path escapes target storage root")
	}
	qdir := filepath.Join(root, "sqlite", "quarantine", "movement-staging", label)
	found := false
	for _, src := range []string{path, path + "-wal", path + "-shm"} {
		if _, err := os.Lstat(src); err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return err
		}
		found = true
	}
	if !found {
		return nil
	}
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
			if err := os.Remove(dst); err != nil {
				return err
			}
		} else if !os.IsNotExist(err) {
			return err
		}
		if err := os.Rename(src, dst); err != nil {
			return err
		}
		if err := os.Chmod(dst, 0o600); err != nil {
			return err
		}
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
// and exact storage-URI path/file identity. Any uncertainty selects copy/restore.
func (c *MovementCoordinator) verifySameStorageHandoff(ctx context.Context, paths *movementDatabasePaths) (bool, error) {
	if c.cfg.Instances == nil {
		return false, nil
	}
	compatible, err := c.cfg.Instances.IsStorageCompatible(ctx, c.cfg.SourceInstance, c.cfg.TargetInstance)
	if err != nil || !compatible {
		return false, nil
	}
	if filepath.Clean(paths.sourcePath) != filepath.Clean(paths.targetPath) {
		return false, nil
	}
	sourceInfo, err := os.Stat(paths.sourcePath)
	if err != nil {
		return false, err
	}
	targetInfo, err := os.Stat(paths.targetPath)
	if err != nil {
		return false, err
	}
	return os.SameFile(sourceInfo, targetInfo), nil
}

func evidenceString(evidence core.JSONObject, key string) string {
	if evidence == nil {
		return ""
	}
	value, _ := evidence[key].(string)
	return value
}

func evidenceBoolValue(evidence core.JSONObject, key string) bool {
	if evidence == nil {
		return false
	}
	value, ok := evidence[key].(bool)
	return ok && value
}

func copyEvidence(evidence core.JSONObject) core.JSONObject {
	out := make(core.JSONObject, len(evidence)+8)
	for key, value := range evidence {
		out[key] = value
	}
	return out
}

func deterministicMovementStagingPath(storageRoot string, movementID core.MovementId, databaseID core.DatabaseId) (string, error) {
	operationID := core.OperationId(movementID)
	if err := operationID.Validate(); err != nil {
		return "", err
	}
	return sqlite.CanonicalStagingDatabasePath(storageRoot, "movement", operationID, databaseID)
}

func validatePathInRoot(root, path, label string) error {
	cleanRoot, err := cleanStorageRoot(root)
	if err != nil {
		return err
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	if !pathWithinRoot(cleanRoot, resolvePathSymlinks(abs)) {
		return fmt.Errorf("%s path escapes its instance storage root", label)
	}
	return nil
}

// pathsForMovement prefers durable movement evidence because placement.storageUri
// always describes the original source database; post-commit recovery must still
// know both that source location and the derived target location.
func (c *MovementCoordinator) pathsForMovement(ctx context.Context, movement *core.MovementRecord) (*movementDatabasePaths, error) {
	sourceRoot, err := cleanStorageRoot(c.cfg.SourceStorageRoot)
	if err != nil {
		return nil, err
	}
	targetRoot, err := cleanStorageRoot(c.cfg.TargetStorageRoot)
	if err != nil {
		return nil, err
	}
	evidence := movement.Evidence
	sourcePath := evidenceString(evidence, "sourceDatabasePath")
	targetPath := evidenceString(evidence, "targetDatabasePath")
	sourceURI := evidenceString(evidence, "sourceStorageUri")
	if sourcePath == "" {
		if sourceURI == "" {
			placement, err := c.cfg.Registry.ResolvePlacement(ctx, movement.DatabaseId)
			if err != nil {
				return nil, err
			}
			sourceURI = placement.StorageUri
		}
		sourcePath, err = resolveStorageURIAgainstRoot(sourceRoot, sourceURI)
		if err != nil {
			return nil, err
		}
	} else {
		sourcePath = filepath.Clean(sourcePath)
		if err := validatePathInRoot(sourceRoot, sourcePath, "source"); err != nil {
			return nil, err
		}
	}
	if sourceURI == "" {
		sourceURI = fileURIForPath(sourcePath)
	}
	if targetPath == "" {
		rel, err := filepath.Rel(sourceRoot, sourcePath)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
			return nil, fmt.Errorf("movement source path is outside the source storage root")
		}
		targetPath = filepath.Clean(filepath.Join(targetRoot, rel))
	} else {
		targetPath = filepath.Clean(targetPath)
	}
	if err := validatePathInRoot(targetRoot, targetPath, "target"); err != nil {
		return nil, err
	}
	rel, err := filepath.Rel(sourceRoot, sourcePath)
	if err != nil {
		return nil, err
	}
	return &movementDatabasePaths{
		sourcePath: sourcePath, targetPath: targetPath,
		sourceURI: sourceURI, targetURI: fileURIForPath(targetPath),
		relativeDBPath: rel, sourceRoot: sourceRoot, targetRoot: targetRoot,
	}, nil
}

func fileSetExists(path string) (bool, error) {
	exists := false
	for _, candidate := range []string{path, path + "-wal", path + "-shm"} {
		if _, err := os.Lstat(candidate); err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return false, err
		}
		exists = true
	}
	return exists, nil
}

func sha256File(path string) (string, int64, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer file.Close()
	hash := sha256.New()
	n, err := io.Copy(hash, file)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(hash.Sum(nil)), n, nil
}

func validateDatabaseDigest(path, expectedSHA256 string) error {
	if expectedSHA256 == "" {
		return nil
	}
	actual, _, err := sha256File(path)
	if err != nil {
		return err
	}
	if actual != expectedSHA256 {
		return core.NewError(core.ErrorCodeArtifactCorrupt, "controlplane.movement.verifyDigest", "sqlite image digest does not match durable movement artifact evidence", false)
	}
	return nil
}

// MoveDatabase starts a participating-source movement and runs it to completion.
// Retry/resume of the same durable movement is provided by RunMovement;
// MoveDatabase always creates a new movement identity.
func (c *MovementCoordinator) MoveDatabase(ctx context.Context, databaseID core.DatabaseId, shardID uint32, kind core.MovementKind, batchID *core.BatchId) (*core.MovementCommitResult, error) {
	op := "controlplane.movement.execute"
	placement, err := c.cfg.Registry.ResolvePlacement(ctx, databaseID)
	if err != nil {
		return nil, err
	}
	paths, err := c.pathsForPlacement(placement)
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(paths.sourcePath); err != nil {
		return nil, core.WrapError(core.ErrorCodeOwnerNotFound, op, "source database file is unavailable", false, err)
	}
	effectiveKind := kind
	evidence := core.JSONObject{}
	if kind == core.MovementKindSameStorageHandoff {
		verified, verifyErr := c.verifySameStorageHandoff(ctx, paths)
		if verifyErr != nil {
			return nil, verifyErr
		}
		if !verified {
			effectiveKind = core.MovementKindOperatorMove
			evidence["sameStorageHandoffVerified"] = false
			evidence["sameStorageHandoffFallback"] = "copy-restore"
			evidence["requestedMovementKind"] = string(core.MovementKindSameStorageHandoff)
		} else {
			evidence["sameStorageHandoffVerified"] = true
		}
	}
	if effectiveKind != core.MovementKindSameStorageHandoff {
		if filepath.Clean(paths.sourcePath) == filepath.Clean(paths.targetPath) {
			return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "copy/restore fallback cannot use a target path identical to the authoritative source", false)
		}
		if _, statErr := os.Lstat(paths.targetPath); statErr == nil {
			return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "target database path already exists and will not be overwritten", false)
		} else if !os.IsNotExist(statErr) {
			return nil, statErr
		}
	}
	evidence["sourceStorageUri"] = placement.StorageUri
	evidence["sourceDatabasePath"] = paths.sourcePath
	evidence["targetStorageUri"] = paths.targetURI
	evidence["targetDatabasePath"] = paths.targetPath
	mid, err := movementID()
	if err != nil {
		return nil, err
	}
	movement, err := c.cfg.Registry.StartMovement(ctx, core.MovementRecord{MovementId: mid, IdempotencyKey: "movement:" + string(mid), DatabaseId: databaseID, ShardId: int(shardID), BatchId: batchID, Kind: effectiveKind, SourceInstanceId: c.cfg.SourceInstance, TargetInstanceId: c.cfg.TargetInstance, SourceOwnerEpoch: placement.OwnerEpoch, SourceParticipation: core.SourceParticipationParticipatingSource, State: core.MovementInitiated, Evidence: evidence})
	if err != nil {
		return nil, err
	}
	result, runErr := c.runMovement(ctx, movement.MovementId)
	if runErr != nil {
		latest, loadErr := c.cfg.Registry.GetMovement(ctx, movement.MovementId)
		if loadErr == nil && latest.State != core.MovementCompleted {
			if cleanupErr := c.quarantineMovementTargetStaging(latest, "failed-"+string(latest.MovementId)); cleanupErr != nil {
				runErr = errors.Join(runErr, core.WrapError(core.ErrorCodeMovementBlocked, op, "uncommitted target staging cleanup failed", true, cleanupErr))
			}
		}
	}
	return result, runErr
}

// RunMovement reloads and advances an existing movement. It is the retry/resume
// entry point used after controller crashes or transient data-plane failures.
func (c *MovementCoordinator) RunMovement(ctx context.Context, movementID core.MovementId) (*core.MovementCommitResult, error) {
	return c.runMovement(ctx, movementID)
}

// ResumeMovement is an explicit alias for operators/controllers that model
// recovery as resumption rather than a fresh movement attempt.
func (c *MovementCoordinator) ResumeMovement(ctx context.Context, movementID core.MovementId) (*core.MovementCommitResult, error) {
	return c.RunMovement(ctx, movementID)
}

// RetryMovement is a convenience alias preserving the controller retry vocabulary.
func (c *MovementCoordinator) RetryMovement(ctx context.Context, movementID core.MovementId) (*core.MovementCommitResult, error) {
	return c.RunMovement(ctx, movementID)
}

func (c *MovementCoordinator) runMovement(ctx context.Context, movementID core.MovementId) (*core.MovementCommitResult, error) {
	op := "controlplane.movement.run"
	for guard := 0; guard < 32; guard++ {
		movement, err := c.cfg.Registry.GetMovement(ctx, movementID)
		if err != nil {
			return nil, err
		}
		switch movement.State {
		case core.MovementPlanned:
			if _, err := transitionOrError(ctx, c.cfg.Registry, movement, core.MovementPlanned, core.MovementInitiated, nil); err != nil {
				return nil, err
			}
		case core.MovementInitiated:
			if err := c.prepareSchemaAndPrefetch(ctx, movement); err != nil {
				return nil, err
			}
		case core.MovementPrefetching:
			if err := c.installWriteFence(ctx, movement); err != nil {
				return nil, err
			}
		case core.MovementQuiescing:
			if err := c.completeQuiescence(ctx, movement); err != nil {
				return nil, err
			}
		case core.MovementFinalCopying:
			if err := c.finalCopyMovement(ctx, movement); err != nil {
				return nil, err
			}
		case core.MovementHandoffClosing:
			if err := c.handoffCloseMovement(ctx, movement); err != nil {
				return nil, err
			}
		case core.MovementVerifying:
			if err := c.verifyMovement(ctx, movement); err != nil {
				return nil, err
			}
		case core.MovementSwitching:
			return c.commitMovement(ctx, movement)
		case core.MovementCompleted:
			activationErr := c.finishPostCommitActivation(ctx, movement)
			latest, latestErr := c.cfg.Registry.GetMovement(ctx, movementID)
			if latestErr != nil {
				return nil, latestErr
			}
			placement, placementErr := c.cfg.Registry.ResolvePlacement(ctx, movement.DatabaseId)
			if placementErr != nil {
				return nil, placementErr
			}
			return &core.MovementCommitResult{Movement: *latest, Placement: *placement, AlreadyCommitted: true}, activationErr
		default:
			return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "movement state does not admit controller resume: "+string(movement.State), true).WithRecordVersion(movement.RecordVersion)
		}
	}
	return nil, core.NewError(core.ErrorCodeMovementBlocked, op, "movement did not converge within the deterministic transition bound", true)
}

func (c *MovementCoordinator) ensureSchemaFreeze(ctx context.Context, movement *core.MovementRecord) (*core.MovementRecord, *core.PlacementRecord, error) {
	op := "controlplane.movement.schemaFreeze"
	if err := c.cfg.SchemaReconciliationBarrier.AssertNoActiveReconciliation(ctx, movement.DatabaseId); err != nil {
		return nil, nil, err
	}
	placement, err := c.cfg.Registry.ResolvePlacement(ctx, movement.DatabaseId)
	if err != nil {
		return nil, nil, err
	}
	var freezeID core.FenceId
	if movement.SchemaFreezeId != nil {
		freezeID = *movement.SchemaFreezeId
	}
	if placement.SchemaFreezeId != nil {
		if freezeID != "" && *placement.SchemaFreezeId != freezeID {
			return nil, nil, core.NewError(core.ErrorCodeMovementBlocked, op, "placement schema freeze evidence does not match movement retry evidence", false)
		}
		freezeID = *placement.SchemaFreezeId
	}
	if freezeID == "" {
		freezeID, err = fenceID()
		if err != nil {
			return nil, nil, err
		}
	}
	if movement.SchemaFreezeId == nil || placement.SchemaFreezeId == nil {
		freezer, ok := c.cfg.Registry.(movementSchemaFreezer)
		if !ok {
			return nil, nil, core.NewError(core.ErrorCodeMovementBlocked, op, "ownership registry does not support durable pre-snapshot schema freeze", false)
		}
		movement, placement, err = freezer.FreezeMovementSchema(ctx, movement.MovementId, movement.RecordVersion, freezeID)
		if err != nil {
			return nil, nil, err
		}
	}
	// A reconciler already running when the freeze landed must complete before
	// the first snapshot. The second barrier closes the check/freeze race.
	if err := c.cfg.SchemaReconciliationBarrier.AssertNoActiveReconciliation(ctx, movement.DatabaseId); err != nil {
		return nil, nil, err
	}
	return movement, placement, nil
}

func (c *MovementCoordinator) prepareSchemaAndPrefetch(ctx context.Context, movement *core.MovementRecord) error {
	movement, placement, err := c.ensureSchemaFreeze(ctx, movement)
	if err != nil {
		return err
	}
	if movement.Kind == core.MovementKindSameStorageHandoff {
		return c.installWriteFence(ctx, movement)
	}
	paths, err := c.pathsForMovement(ctx, movement)
	if err != nil {
		return err
	}
	operationID, err := core.NewOperationId()
	if err != nil {
		return err
	}
	if artifact, manifest, copyErr := c.createMovementArtifact(ctx, movement, placement, paths.sourcePath, operationID, core.ArtifactPurposeMovementPrefetch); copyErr == nil {
		_, err = transitionOrError(ctx, c.cfg.Registry, movement, core.MovementInitiated, core.MovementPrefetching, func(m *core.MovementRecord) error {
			m.PrefetchArtifactId = &artifact.ArtifactId
			if m.Evidence == nil {
				m.Evidence = core.JSONObject{}
			}
			m.Evidence["prefetchCoverage"] = string(core.ArtifactCoveragePrefetchNonauthoritative)
			m.Evidence["prefetchArtifactSha256"] = artifact.ManifestSha256
			if manifest.PayloadSha256 != nil {
				m.Evidence["prefetchPayloadSha256"] = *manifest.PayloadSha256
			}
			return nil
		})
		return err
	} else {
		_, err = transitionOrError(ctx, c.cfg.Registry, movement, core.MovementInitiated, core.MovementPrefetching, func(m *core.MovementRecord) error {
			if m.Evidence == nil {
				m.Evidence = core.JSONObject{}
			}
			m.Evidence["prefetchSkipped"] = true
			m.Evidence["prefetchError"] = copyErr.Error()
			return nil
		})
		return err
	}
}

func (c *MovementCoordinator) installWriteFence(ctx context.Context, movement *core.MovementRecord) error {
	op := "controlplane.movement.fence"
	if movement.SchemaFreezeId == nil {
		return core.NewError(core.ErrorCodeMovementBlocked, op, "durable schema freeze is missing before write fencing", false)
	}
	writeFence := core.FenceId("")
	if movement.WriteFenceId != nil {
		writeFence = *movement.WriteFenceId
	} else {
		var err error
		writeFence, err = fenceID()
		if err != nil {
			return err
		}
	}
	_, _, err := c.cfg.Registry.FenceMovement(ctx, movement.MovementId, movement.RecordVersion, writeFence, *movement.SchemaFreezeId)
	return err
}

func (c *MovementCoordinator) completeQuiescence(ctx context.Context, movement *core.MovementRecord) error {
	op := "controlplane.movement.quiesce"
	deadline := time.Now().UTC().Truncate(time.Millisecond).Add(10 * time.Second)
	if _, err := c.cfg.Lifecycle.FreezeWrites(ctx, movement.DatabaseId, &movement.MovementId); err != nil {
		return ownerUnreachableError(op, err)
	}
	token, err := c.cfg.Lifecycle.BeginDrain(ctx, movement.DatabaseId, "movement:"+string(movement.MovementId), deadline)
	if err != nil {
		return ownerUnreachableError(op, err)
	}
	drain, err := c.cfg.Lifecycle.AwaitDrain(ctx, *token)
	if err != nil {
		return ownerUnreachableError(op, err)
	}
	if drain == nil || !drain.ZeroLeasesReached {
		return core.NewError(core.ErrorCodeMovementBlocked, op, "movement drain did not reach zero leases", true)
	}
	if _, err := c.cfg.Lifecycle.CheckpointAfterDrain(ctx, movement.DatabaseId, core.CheckpointModeTruncate); err != nil {
		return err
	}
	to := core.MovementFinalCopying
	if movement.Kind == core.MovementKindSameStorageHandoff {
		to = core.MovementHandoffClosing
	}
	_, err = transitionOrError(ctx, c.cfg.Registry, movement, core.MovementQuiescing, to, func(m *core.MovementRecord) error {
		if m.Evidence == nil {
			m.Evidence = core.JSONObject{}
		}
		m.Evidence["writeFenceAcquired"] = true
		m.Evidence["drainZeroLeasesReached"] = drain.ZeroLeasesReached
		m.Evidence["checkpointComplete"] = true
		return nil
	})
	return err
}

func (c *MovementCoordinator) finalCopyMovement(ctx context.Context, movement *core.MovementRecord) error {
	placement, err := c.cfg.Registry.ResolvePlacement(ctx, movement.DatabaseId)
	if err != nil {
		return err
	}
	paths, err := c.pathsForMovement(ctx, movement)
	if err != nil {
		return err
	}
	operationID, err := core.NewOperationId()
	if err != nil {
		return err
	}
	artifact, manifest, err := c.createMovementArtifact(ctx, movement, placement, paths.sourcePath, operationID, core.ArtifactPurposeMovementFinal)
	if err != nil {
		return err
	}
	targetStagingPath, err := deterministicMovementStagingPath(c.cfg.TargetStorageRoot, movement.MovementId, movement.DatabaseId)
	if err != nil {
		return err
	}
	// Movement-id staging is deterministic recovery state. Before commit these
	// bytes are uncommitted and disposable, so a retry may remove a partial file
	// set; removal errors are evidence/cleanup failures and are never discarded.
	if err := removeFileSet(targetStagingPath); err != nil {
		return core.WrapError(core.ErrorCodeMovementBlocked, "controlplane.movement.finalCopy", "prior uncommitted target staging cleanup failed", true, err)
	}
	if err := c.restoreFinalArtifactToTargetStaging(ctx, artifact, targetStagingPath); err != nil {
		cleanupErr := quarantineStagedFileSet(c.cfg.TargetStorageRoot, targetStagingPath, "failed-"+string(movement.MovementId))
		if cleanupErr != nil {
			return errors.Join(err, core.WrapError(core.ErrorCodeMovementBlocked, "controlplane.movement.finalCopy", "failed target staging quarantine failed", true, cleanupErr))
		}
		return err
	}
	_, err = transitionOrError(ctx, c.cfg.Registry, movement, core.MovementFinalCopying, core.MovementVerifying, func(m *core.MovementRecord) error {
		m.FinalArtifactId = &artifact.ArtifactId
		m.BytesCopied = &artifact.StoredByteLength
		if m.Evidence == nil {
			m.Evidence = core.JSONObject{}
		}
		m.Evidence["targetStagingPath"] = targetStagingPath
		m.Evidence["targetStorageUri"] = paths.targetURI
		m.Evidence["targetDatabasePath"] = paths.targetPath
		m.Evidence["sourceStorageUri"] = paths.sourceURI
		m.Evidence["sourceDatabasePath"] = paths.sourcePath
		m.Evidence["finalArtifactSha256"] = artifact.ManifestSha256
		if manifest.PayloadSha256 != nil {
			m.Evidence["finalPayloadSha256"] = *manifest.PayloadSha256
		}
		m.Evidence["finalArtifactCoverage"] = string(core.ArtifactCoverageCompletePostFreeze)
		m.Evidence["artifactEnvelope"] = string(core.ArtifactEnvelopeTDBA1)
		m.Evidence["backupMethod"] = string(sqlite.BackupMethodOnlineBackup)
		return nil
	})
	return err
}

func (c *MovementCoordinator) handoffCloseMovement(ctx context.Context, movement *core.MovementRecord) error {
	op := "controlplane.movement.handoffClose"
	closeReport, closeErr := c.cfg.Lifecycle.CloseAndVerify(ctx, movement.DatabaseId)
	if closeErr != nil || !transfer.HandoffEvidenceSatisfied(closeReport) {
		return core.WrapError(core.ErrorCodeDatabaseClosed, op, "same-storage handoff lacks verified resource release; copy/restore is mandatory instead", false, closeErr)
	}
	_, err := transitionOrError(ctx, c.cfg.Registry, movement, core.MovementHandoffClosing, core.MovementVerifying, func(m *core.MovementRecord) error {
		if m.Evidence == nil {
			m.Evidence = core.JSONObject{}
		}
		m.Evidence["verifiedClose"] = true
		m.Evidence["closeOutcome"] = closeReport.CloseOutcome
		m.Evidence["resourceReleaseVerified"] = closeReport.ResourceReleaseVerified
		return nil
	})
	return err
}

func (c *MovementCoordinator) verifyMovement(ctx context.Context, movement *core.MovementRecord) error {
	if movement.Kind != core.MovementKindSameStorageHandoff {
		staging := evidenceString(movement.Evidence, "targetStagingPath")
		if staging == "" {
			var err error
			staging, err = deterministicMovementStagingPath(c.cfg.TargetStorageRoot, movement.MovementId, movement.DatabaseId)
			if err != nil {
				return err
			}
		}
		if _, err := sqlite.ValidateSQLiteImageIntegrity(ctx, staging, sqlite.DefaultConfig(c.cfg.TargetStorageRoot), nil, sqlite.IntegrityFull); err != nil {
			return err
		}
		if err := validateDatabaseDigest(staging, evidenceString(movement.Evidence, "finalPayloadSha256")); err != nil {
			return err
		}
	}
	_, err := transitionOrError(ctx, c.cfg.Registry, movement, core.MovementVerifying, core.MovementSwitching, func(m *core.MovementRecord) error {
		if m.Evidence == nil {
			m.Evidence = core.JSONObject{}
		}
		m.Evidence["targetVerificationComplete"] = true
		return nil
	})
	return err
}

func (c *MovementCoordinator) commitMovement(ctx context.Context, movement *core.MovementRecord) (*core.MovementCommitResult, error) {
	placement, err := c.cfg.Registry.ResolvePlacement(ctx, movement.DatabaseId)
	if err != nil {
		return nil, err
	}
	readiness := core.DataReadinessCopyVerified
	handoffEvidence := core.JSONObject{}
	if movement.Kind == core.MovementKindSameStorageHandoff {
		readiness = core.DataReadinessHandoffClosed
		handoffEvidence = core.JSONObject{
			"verifiedClose":           evidenceBoolValue(movement.Evidence, "verifiedClose"),
			"closeOutcome":            evidenceString(movement.Evidence, "closeOutcome"),
			"resourceReleaseVerified": evidenceBoolValue(movement.Evidence, "resourceReleaseVerified"),
		}
	}
	var finalDigest *string
	if digest := evidenceString(movement.Evidence, "finalArtifactSha256"); digest != "" {
		finalDigest = &digest
	}
	result, err := c.cfg.Registry.CommitMovement(ctx, core.MovementCommitRequest{MovementId: movement.MovementId, ExpectedMovementRecordVersion: movement.RecordVersion, ExpectedPlacementRecordVersion: placement.RecordVersion, TargetState: core.PlacementActive, TargetDataReadiness: readiness, WriteFenceId: movement.WriteFenceId, WriteFenceSequence: placement.WriteFenceSequence, SchemaFreezeId: movement.SchemaFreezeId, FinalArtifactId: movement.FinalArtifactId, FinalManifestSha256: finalDigest, HandoffEvidence: handoffEvidence})
	if err != nil {
		return nil, err
	}
	activationErr := c.finishPostCommitActivation(ctx, &result.Movement)
	latest, latestErr := c.cfg.Registry.GetMovement(ctx, movement.MovementId)
	if latestErr == nil {
		result.Movement = *latest
	}
	if currentPlacement, placementErr := c.cfg.Registry.ResolvePlacement(ctx, movement.DatabaseId); placementErr == nil {
		result.Placement = *currentPlacement
	}
	return result, activationErr
}

func (c *MovementCoordinator) updateCompletedMovementEvidence(ctx context.Context, movementID core.MovementId, update func(core.JSONObject)) (*core.MovementRecord, error) {
	var lastErr error
	for attempt := 0; attempt < 8; attempt++ {
		latest, err := c.cfg.Registry.GetMovement(ctx, movementID)
		if err != nil {
			return nil, err
		}
		if latest.State != core.MovementCompleted {
			return nil, core.NewError(core.ErrorCodeMovementBlocked, "controlplane.movement.postCommitEvidence", "post-commit evidence can only be written on a completed movement", false).WithRecordVersion(latest.RecordVersion)
		}
		evidence := copyEvidence(latest.Evidence)
		update(evidence)
		updated, err := c.cfg.Registry.CompareAndSwapMovement(ctx, movementID, latest.RecordVersion, core.Transition{ExpectedState: string(core.MovementCompleted), TargetState: string(core.MovementCompleted), Evidence: core.JSONObject{"evidence": evidence}, ActorRef: "movement-coordinator", Reason: "post-commit cleanup evidence"})
		if err == nil {
			return updated, nil
		}
		lastErr = err
		if !core.IsCode(err, core.ErrorCodeRegistryConflict) && !core.IsCode(err, core.ErrorCodeTenantStateConflict) {
			return nil, err
		}
	}
	return nil, lastErr
}

func (c *MovementCoordinator) publishPostCommitTarget(ctx context.Context, movement *core.MovementRecord, paths *movementDatabasePaths, stagingPath string) error {
	expectedDigest := evidenceString(movement.Evidence, "finalPayloadSha256")
	targetExists, err := fileSetExists(paths.targetPath)
	if err != nil {
		return err
	}
	if targetExists {
		if _, err := sqlite.ValidateSQLiteImageIntegrity(ctx, paths.targetPath, sqlite.DefaultConfig(c.cfg.TargetStorageRoot), nil, sqlite.IntegrityFull); err != nil {
			return err
		}
		if err := validateDatabaseDigest(paths.targetPath, expectedDigest); err != nil {
			return err
		}
		return removeFileSet(stagingPath)
	}
	stagingExists, err := fileSetExists(stagingPath)
	if err != nil {
		return err
	}
	if !stagingExists {
		if movement.FinalArtifactId == nil {
			return core.NewError(core.ErrorCodeMovementBlocked, "controlplane.movement.postCommitPublish", "verified staged target is missing and no final artifact identity is durable", false)
		}
		getter, ok := c.cfg.Registry.(interface {
			GetArtifactRecord(context.Context, core.ArtifactId) (*core.ArtifactRecord, error)
		})
		if !ok {
			return core.NewError(core.ErrorCodeMovementBlocked, "controlplane.movement.postCommitPublish", "artifact catalog lookup is unavailable for post-commit staging reconstruction", false)
		}
		artifact, err := getter.GetArtifactRecord(ctx, *movement.FinalArtifactId)
		if err != nil {
			return err
		}
		if err := c.restoreFinalArtifactToTargetStaging(ctx, artifact, stagingPath); err != nil {
			return err
		}
	}
	if _, err := sqlite.ValidateSQLiteImageIntegrity(ctx, stagingPath, sqlite.DefaultConfig(c.cfg.TargetStorageRoot), nil, sqlite.IntegrityFull); err != nil {
		return err
	}
	if err := validateDatabaseDigest(stagingPath, expectedDigest); err != nil {
		return err
	}
	publishErr := sqlite.PublishStagedDatabase(ctx, stagingPath, paths.targetPath)
	if publishErr == nil {
		return nil
	}
	// A crash/competitor may have completed the atomic link after our initial
	// existence check. Treat an exactly validated existing target as the same
	// successful publication; mismatched bytes or cleanup failures remain errors.
	if exists, existsErr := fileSetExists(paths.targetPath); existsErr == nil && exists {
		if _, err := sqlite.ValidateSQLiteImageIntegrity(ctx, paths.targetPath, sqlite.DefaultConfig(c.cfg.TargetStorageRoot), nil, sqlite.IntegrityFull); err != nil {
			return errors.Join(publishErr, err)
		}
		if err := validateDatabaseDigest(paths.targetPath, expectedDigest); err != nil {
			return errors.Join(publishErr, err)
		}
		if err := removeFileSet(stagingPath); err != nil {
			return errors.Join(publishErr, err)
		}
		return nil
	}
	return publishErr
}

// finishPostCommitActivation is the idempotent file-side completion required
// after the atomic ownership commit. Evidence is persisted after publication
// and again after source quarantine, so a crash in either window is recoverable
// without guessing from file existence alone.
func (c *MovementCoordinator) finishPostCommitActivation(ctx context.Context, movement *core.MovementRecord) error {
	if movement.Kind == core.MovementKindSameStorageHandoff {
		return nil
	}
	if evidenceBoolValue(movement.Evidence, "targetActivationComplete") {
		return nil
	}
	paths, err := c.pathsForMovement(ctx, movement)
	if err != nil {
		return err
	}
	stagingPath := evidenceString(movement.Evidence, "targetStagingPath")
	if stagingPath == "" {
		stagingPath, err = deterministicMovementStagingPath(c.cfg.TargetStorageRoot, movement.MovementId, movement.DatabaseId)
		if err != nil {
			return err
		}
	}
	if !evidenceBoolValue(movement.Evidence, "targetPublicationComplete") {
		if err := c.publishPostCommitTarget(ctx, movement, paths, stagingPath); err != nil {
			return err
		}
		movement, err = c.updateCompletedMovementEvidence(ctx, movement.MovementId, func(evidence core.JSONObject) {
			evidence["targetPublicationComplete"] = true
			evidence["targetPublication"] = core.JSONObject{"targetStorageUri": paths.targetURI, "targetDatabasePath": paths.targetPath}
		})
		if err != nil {
			return err
		}
	}
	if !evidenceBoolValue(movement.Evidence, "sourceQuarantineComplete") {
		if filepath.Clean(paths.sourcePath) == filepath.Clean(paths.targetPath) {
			return core.NewError(core.ErrorCodeMovementBlocked, "controlplane.movement.postCommitQuarantine", "refusing to quarantine source because it is the target path", false)
		}
		exists, err := fileSetExists(paths.sourcePath)
		if err != nil {
			return err
		}
		if exists {
			operationID := core.OperationId(movement.MovementId)
			if err := operationID.Validate(); err != nil {
				return err
			}
			quarantineID := "postcommit-" + string(movement.MovementId)
			if _, err := sqlite.QuarantineFileSetAtPath(c.cfg.SourceStorageRoot, paths.sourcePath, movement.DatabaseId, quarantineID, "movement-post-commit-source", &operationID); err != nil {
				return core.WrapError(core.ErrorCodeMovementBlocked, "controlplane.movement.postCommitQuarantine", "source quarantine after movement commit failed", true, err)
			}
		}
		movement, err = c.updateCompletedMovementEvidence(ctx, movement.MovementId, func(evidence core.JSONObject) {
			evidence["sourceQuarantineComplete"] = true
			evidence["sourceQuarantine"] = core.JSONObject{"sourceDatabasePath": paths.sourcePath, "quarantineId": "postcommit-" + string(movement.MovementId)}
		})
		if err != nil {
			return err
		}
	}
	if !evidenceBoolValue(movement.Evidence, "targetActivationComplete") {
		_, err = c.updateCompletedMovementEvidence(ctx, movement.MovementId, func(evidence core.JSONObject) {
			evidence["targetActivationComplete"] = true
		})
	}
	return err
}

// RecoverPostCommit finishes target publication and source quarantine for a
// movement whose ownership commit is already durable. It is safe to call
// repeatedly; completed evidence makes each file operation idempotent.
func (c *MovementCoordinator) RecoverPostCommit(ctx context.Context, movementID core.MovementId) (*core.MovementRecord, error) {
	movement, err := c.cfg.Registry.GetMovement(ctx, movementID)
	if err != nil {
		return nil, err
	}
	if movement.State != core.MovementCompleted {
		return nil, core.NewError(core.ErrorCodeMovementBlocked, "controlplane.movement.recoverPostCommit", "movement is not committed", false).WithRecordVersion(movement.RecordVersion)
	}
	coordinator, err := c.ForTarget(ctx, movement.TargetInstanceId)
	if err != nil {
		return nil, err
	}
	if err := coordinator.finishPostCommitActivation(ctx, movement); err != nil {
		return nil, err
	}
	return coordinator.cfg.Registry.GetMovement(ctx, movementID)
}

func (c *MovementCoordinator) quarantineMovementTargetStaging(movement *core.MovementRecord, label string) error {
	if movement.Kind == core.MovementKindSameStorageHandoff {
		return nil
	}
	staging := evidenceString(movement.Evidence, "targetStagingPath")
	if staging == "" {
		var err error
		staging, err = deterministicMovementStagingPath(c.cfg.TargetStorageRoot, movement.MovementId, movement.DatabaseId)
		if err != nil {
			return err
		}
	}
	return quarantineStagedFileSet(c.cfg.TargetStorageRoot, staging, label)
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
	if err != nil {
		return result, err
	}
	if cleanupErr := c.quarantineMovementTargetStaging(movement, "abort-"+string(movementID)); cleanupErr != nil {
		return result, cleanupErr
	}
	if lifecycle, ok := c.cfg.Lifecycle.(interface{ UnmarkFenced(core.DatabaseId) }); ok {
		lifecycle.UnmarkFenced(movement.DatabaseId)
	}
	return result, nil
}

// RecoverIncompleteMovements fails closed for pre-commit movements and, when a
// coordinator is supplied, completes file-side post-commit obligations for
// committed movements whose cleanup evidence is absent. Pre-commit movements
// remain fenced unless abort is explicitly requested through the no-commit-proof
// path; source is never silently unfrozen.
func RecoverIncompleteMovements(ctx context.Context, registry core.OwnershipStore, coordinators ...*MovementCoordinator) ([]core.MovementRecord, error) {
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
				continue
			}
			if movement.State == core.MovementCompleted && movement.Kind != core.MovementKindSameStorageHandoff && !evidenceBoolValue(movement.Evidence, "targetActivationComplete") {
				if len(coordinators) == 0 || coordinators[0] == nil {
					out = append(out, movement)
					continue
				}
				recovered, err := coordinators[0].RecoverPostCommit(ctx, movement.MovementId)
				if err != nil {
					return out, err
				}
				out = append(out, *recovered)
			}
		}
		if page.NextCursor == "" {
			return out, nil
		}
		cursor = page.NextCursor
	}
}
