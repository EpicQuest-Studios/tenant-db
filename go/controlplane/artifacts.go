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

type artifactLocatorer interface {
	LocatorForArtifact(core.ArtifactId) (core.ArtifactLocator, error)
}

func newUUIDType[T ~string]() (T, error) {
	value, err := core.NewUUIDv7()
	return T(value), err
}

func databaseArtifactBase(tenant *core.TenantRecord, artifactID core.ArtifactId, purpose core.ArtifactPurpose, kind core.ArtifactKind, coverage core.ArtifactCoverage, compression core.ArtifactCompression, createdAt time.Time) (core.TenantArtifactManifest, error) {
	if tenant.DatabaseId == nil || tenant.ShardId == nil {
		return core.TenantArtifactManifest{}, core.NewError(core.ErrorCodeTenantStateConflict, "controlplane.artifact.manifest", "tenant database identity is incomplete", false)
	}
	manifest := core.TenantArtifactManifest{
		FormatVersion: 1, Envelope: core.ArtifactEnvelopeTDBA1, ArtifactId: artifactID,
		Purpose: purpose, ArtifactKind: kind, Engine: core.EngineSQLite, Isolation: core.IsolationSQLiteDatabase,
		TenantKey: &tenant.TenantKey, DatabaseId: tenant.DatabaseId, ShardId: tenant.ShardId,
		SourceInstanceId: ptr(core.InstanceId("standalone")), Coverage: coverage,
		PayloadMediaType: "application/vnd.sqlite3", Compression: compression, CreatedAt: createdAt.UTC().Truncate(time.Millisecond),
	}
	return manifest, nil
}

func applySchemaEvidenceToManifest(manifest core.TenantArtifactManifest, schemaState sqlite.SchemaStateMetadata) core.TenantArtifactManifest {
	manifest.SchemaUnitId = ptr(schemaState.SchemaUnitID)
	manifest.TargetSchemaVersion = ptr(schemaState.TargetSchemaVersion)
	manifest.AppliedSchemaVersion = schemaState.AppliedSchemaVersion
	manifest.SchemaFingerprint = schemaState.SchemaFingerprint
	appID := int32(sqlite.TenantDBApplicationID)
	metadataVersion := int64(sqlite.TenantDBMetadataVersion)
	manifest.SQLiteApplicationId = &appID
	manifest.TenantDbMetadataVersion = &metadataVersion
	return manifest
}

// publishPayloadArtifact streams plaintext through the canonical tdba1 writer,
// publishes the immutable complete object, independently verifies transport
// evidence, and then upserts the durable ArtifactRecord. Retrying with the
// checkpoint-stable artifact ID is idempotent: an already-published object is
// revalidated and recataloged rather than overwritten.
func (s *Standalone) publishPayloadArtifact(ctx context.Context, base core.TenantArtifactManifest, payloadPath, retentionClass, keyID string, encrypt bool) (*core.TenantArtifactManifest, *core.ArtifactRecord, error) {
	op := "controlplane.artifact.publish"
	if retentionClass == "" {
		retentionClass = "default"
	}
	locatorer, ok := s.Artifacts.(artifactLocatorer)
	if !ok {
		return nil, nil, core.NewError(core.ErrorCodeTransferFailed, op, "artifact transport does not expose deterministic local artifact locators", false)
	}
	locator, err := locatorer.LocatorForArtifact(base.ArtifactId)
	if err != nil {
		return nil, nil, err
	}
	var manifest *core.TenantArtifactManifest
	catalogEvidence := false
	if cataloged, catalogErr := s.Store.GetArtifactRecord(ctx, base.ArtifactId); catalogErr == nil {
		catalogEvidence = cataloged.StoredByteLength > 0 && cataloged.StoredSha256 != ""
	}
	if existingHeader, existingStream, getErr := s.Artifacts.GetArtifact(ctx, locator); getErr == nil && catalogEvidence {
		_ = existingStream.Close()
		copy := *existingHeader
		if cataloged, catalogErr := s.Store.GetArtifactRecord(ctx, base.ArtifactId); catalogErr == nil {
			copy.StoredByteLength = cataloged.StoredByteLength
			copy.StoredSha256 = cataloged.StoredSha256
		}
		manifest = &copy
	} else if getErr != nil && !core.IsCode(getErr, core.ErrorCodeArtifactNotFound) {
		return nil, nil, getErr
	} else {
		if getErr == nil {
			_ = existingStream.Close()
		}
		if encrypt && s.Keys == nil {
			return nil, nil, core.NewError(core.ErrorCodeArtifactAccessDenied, op, "artifact encryption requested but no key provider is configured", false)
		}
		input, err := os.Open(payloadPath)
		if err != nil {
			return nil, nil, err
		}
		tmpDir := filepath.Join(s.cfg.StorageRoot, "artifact-transport", "tmp")
		if local, ok := s.Artifacts.(*transfer.LocalFSTransferTransport); ok {
			_ = local
		}
		_ = os.MkdirAll(tmpDir, 0o700)
		envelopeFile, err := os.CreateTemp(tmpDir, string(base.ArtifactId)+"-envelope-*")
		if err != nil {
			_ = input.Close()
			return nil, nil, err
		}
		envelopePath := envelopeFile.Name()
		writeResult, writeErr := core.WriteEnvelope(ctx, envelopeFile, base, input, core.EnvelopeWriteOptions{KeyProvider: s.Keys, KeyID: keyID, TempDir: tmpDir})
		syncErr := envelopeFile.Sync()
		closeErr := envelopeFile.Close()
		inputClose := input.Close()
		if writeErr != nil || syncErr != nil || closeErr != nil || inputClose != nil {
			_ = os.Remove(envelopePath)
			return nil, nil, fmt.Errorf("artifact envelope write failed: %w", firstErr(writeErr, syncErr, closeErr, inputClose))
		}
		stored := writeResult.Manifest
		stored.StoredByteLength = writeResult.StoredByteLength
		stored.StoredSha256 = writeResult.StoredSha256
		envelopeReader, err := os.Open(envelopePath)
		if err != nil {
			_ = os.Remove(envelopePath)
			return nil, nil, err
		}
		_, putErr := s.Artifacts.PutArtifact(ctx, stored, envelopeReader)
		readerClose := envelopeReader.Close()
		_ = os.Remove(envelopePath)
		if putErr != nil || readerClose != nil {
			return nil, nil, firstErr(putErr, readerClose)
		}
		manifest = &stored
	}
	// Independently verify complete bytes after publication. The verification
	// result is evidence; no tenant data or payload bytes are exposed.
	verify, err := s.Artifacts.VerifyArtifact(ctx, locator, *manifest)
	if err != nil {
		return nil, nil, err
	}
	if verify.ManifestSha256 != "" {
		// Fill catalog-only measurements if the object pre-existed and the header
		// naturally omitted them.
		manifest.StoredByteLength = verify.StoredByteLength
		manifest.StoredSha256 = verify.StoredSha256
	}
	manifestSha, err := core.ManifestHeaderSha256(*manifest)
	if err != nil {
		return nil, nil, err
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	record := core.ArtifactRecord{
		ArtifactId: manifest.ArtifactId, TenantKey: manifest.TenantKey, DatabaseId: manifest.DatabaseId,
		Purpose: manifest.Purpose, State: core.ArtifactStateAvailable, Locator: locator,
		ManifestSha256: manifestSha, StoredByteLength: manifest.StoredByteLength, StoredSha256: manifest.StoredSha256,
		RetentionClass: retentionClass, CreatedAt: manifest.CreatedAt,
		ValidatedAt: &now, RecordVersion: 1,
	}
	cataloged, err := s.Store.PutArtifactRecord(ctx, record)
	if err != nil {
		return nil, nil, err
	}
	return manifest, cataloged, nil
}

func firstErr(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *Standalone) maintenanceValidator(tenantKey core.TenantKey, databaseID core.DatabaseId, ownerEpoch int64) sqlite.AccessValidator {
	return sqlite.AccessValidatorFunc(func(ctx context.Context, id core.DatabaseId, epoch int64) error {
		if id != databaseID || epoch != ownerEpoch {
			return core.NewError(core.ErrorCodeStaleEpoch, "controlplane.maintenance.validate", "maintenance handle epoch or identity is stale", false)
		}
		placement, err := s.Store.ResolvePlacement(ctx, databaseID)
		if err != nil {
			return err
		}
		if placement.OwnerInstanceId != s.cfg.InstanceID || placement.OwnerEpoch != ownerEpoch {
			return core.NewError(core.ErrorCodeStaleEpoch, "controlplane.maintenance.validate", "maintenance ownership evidence is stale", false)
		}
		tenant, err := s.Store.GetTenantByKey(ctx, tenantKey)
		if err != nil {
			return err
		}
		if tenant.DatabaseId == nil || *tenant.DatabaseId != databaseID {
			return core.NewError(core.ErrorCodeTenantStateConflict, "controlplane.maintenance.validate", "tenant database incarnation changed", false)
		}
		return nil
	})
}

func (s *Standalone) openMaintenanceDatabase(ctx context.Context, tenant *core.TenantRecord, lease sqlite.LeaseType) (*sqlite.Database, *core.PlacementRecord, *sqlite.IdentityMetadata, error) {
	op := "controlplane.maintenance.open"
	if tenant.DatabaseId == nil || tenant.ShardId == nil {
		return nil, nil, nil, core.NewError(core.ErrorCodeTenantStateConflict, op, "tenant database identity is incomplete", false)
	}
	placement, err := s.Store.ResolvePlacement(ctx, *tenant.DatabaseId)
	if err != nil {
		return nil, nil, nil, err
	}
	identity := sqlite.IdentityMetadata{
		NamespaceID: s.cfg.NamespaceID, ShardID: *tenant.ShardId, DatabaseID: *tenant.DatabaseId, TenantKey: &tenant.TenantKey,
		Isolation: core.IsolationSQLiteDatabase, LifecycleGeneration: tenant.LifecycleGeneration, MetadataVersion: sqlite.TenantDBMetadataVersion,
	}
	db, err := sqlite.OpenDatabase(ctx, s.Manager, sqlite.AcquireRequest{
		DatabaseID: *tenant.DatabaseId, ShardID: *tenant.ShardId, Type: lease, ExpectedIdentity: &identity,
		OwnerEpoch: placement.OwnerEpoch, Validator: s.maintenanceValidator(tenant.TenantKey, *tenant.DatabaseId, placement.OwnerEpoch),
	})
	if err != nil {
		return nil, nil, nil, err
	}
	return db, placement, &identity, nil
}

// ArchiveOptions controls DATABASE archive production and primary-data policy.
type ArchiveOptions struct {
	Method         sqlite.BackupMethod
	IntegrityLevel sqlite.IntegrityLevel
	Compression    core.ArtifactCompression
	KeyID          string
	RetentionClass string
	PrimaryPolicy  string // "retain-primary" or "quarantine-primary"
	ActorRef       string
	Reason         string
}

type ArchiveResult struct {
	Operation core.LifecycleOperationRecord
	Artifact  core.ArtifactRecord
	Tenant    core.TenantRecord
}

// ArchiveTenant creates a validated immutable post-freeze archive artifact,
// catalogs it before the archived state becomes durable, and optionally moves
// the closed primary file set to quarantine. It never deletes/quarantines an
// archived tenant implicitly when retain-primary is selected.
func (s *Standalone) ArchiveTenant(ctx context.Context, tenantKey core.TenantKey, options ArchiveOptions, idempotencyKey string) (*ArchiveResult, error) {
	opName := "controlplane.archive"
	if options.Method == "" {
		options.Method = sqlite.BackupMethodOnlineBackup
	}
	if options.IntegrityLevel == "" {
		options.IntegrityLevel = sqlite.IntegrityQuick
	}
	if options.Compression == "" {
		options.Compression = core.ArtifactCompressionZstd
	}
	if options.PrimaryPolicy == "" {
		options.PrimaryPolicy = "retain-primary"
	}
	if options.PrimaryPolicy != "retain-primary" && options.PrimaryPolicy != "quarantine-primary" {
		return nil, fmt.Errorf("archive primary policy must be retain-primary or quarantine-primary")
	}
	tenant, err := s.Store.GetTenantByKey(ctx, tenantKey)
	if err != nil {
		return nil, err
	}
	if tenant.Isolation != core.IsolationSQLiteDatabase {
		return nil, core.NewError(core.ErrorCodeTenantStateConflict, opName, "archive is not implemented for this isolation mode", false)
	}
	idempotentReplay := false
	if tenant.State == core.TenantArchived {
		if existing, lookupErr := s.findLifecycleOperationByIdempotency(ctx, tenantKey, core.LifecycleOperationArchive, idempotencyKey); lookupErr == nil && existing != nil {
			idempotentReplay = true
		}
	}
	if tenant.State != core.TenantActive && tenant.State != core.TenantSuspended && tenant.State != core.TenantArchiving && !(tenant.State == core.TenantArchived && idempotentReplay) {
		return nil, lifecycleError(opName, tenant.State)
	}
	artifactID, err := newUUIDType[core.ArtifactId]()
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	checkpoint := core.JSONObject{"artifactId": string(artifactID), "artifactCreatedAt": now.Format("2006-01-02T15:04:05.000Z"), "primaryPolicy": options.PrimaryPolicy}
	operation, err := s.beginLifecycleOperation(ctx, tenantKey, core.LifecycleOperationArchive, idempotencyKey, options.ActorRef, options.Reason, core.TenantArchived, checkpoint)
	if err != nil {
		return nil, err
	}
	if checkpointString(operation.Checkpoint, "artifactId") != "" {
		artifactID = core.ArtifactId(checkpointString(operation.Checkpoint, "artifactId"))
	}
	createdText := checkpointString(operation.Checkpoint, "artifactCreatedAt")
	if created, parseErr := time.Parse("2006-01-02T15:04:05.000Z", createdText); parseErr == nil {
		now = created
	}
	var artifact core.ArtifactRecord
	finalOperation, runErr := s.runLifecycleOperation(ctx, operation, func(opCtx context.Context, operation *core.LifecycleOperationRecord) ([]core.ArtifactId, core.JSONObject, error) {
		checkpoint := operation.Checkpoint
		if checkpoint == nil {
			checkpoint = core.JSONObject{}
		}
		current, err := s.Store.GetTenantByKey(opCtx, tenantKey)
		if err != nil {
			return nil, checkpoint, err
		}
		if current.State != core.TenantArchiving && current.State != core.TenantArchived {
			current, err = s.Store.CompareAndSwapTenant(opCtx, tenantKey, current.RecordVersion, core.Transition{
				TargetState: string(core.TenantArchiving), Evidence: map[string]any{"priorTenantState": nil},
			})
			if err != nil {
				return nil, checkpoint, err
			}
		}
		// Fence local handles before the archive consistency point. Online Backup is
		// hot-safe, but archive requires blocked writes; maintenance reacquisition
		// after verified close gives a quiescent owner lane.
		if current.DatabaseId != nil {
			s.Manager.MarkFenced(*current.DatabaseId)
			_, closeReport, evictErr := s.Manager.Evict(opCtx, *current.DatabaseId, "archive-write-freeze", time.Now().Add(30*time.Second))
			if evictErr != nil && !core.IsCode(evictErr, core.ErrorCodeOwnerNotFound) && !core.IsCode(evictErr, core.ErrorCodeDatabaseClosed) {
				return nil, checkpoint, evictErr
			}
			if closeReport.DatabaseID != "" && !closeReport.CloseVerified {
				return nil, checkpoint, core.NewError(core.ErrorCodeDatabaseClosed, opName, "archive source database close was not verified", false)
			}
		}
		db, _, _, err := s.openMaintenanceDatabase(opCtx, current, sqlite.LeaseMaintenance)
		if err != nil {
			return nil, checkpoint, err
		}
		staging, err := sqlite.CanonicalStagingDatabasePath(s.cfg.StorageRoot, "archive", operation.OperationId, *current.DatabaseId)
		if err != nil {
			_ = db.Close()
			return nil, checkpoint, err
		}
		var backup *sqlite.BackupReport
		if checkpointString(checkpoint, "backupComplete") == "true" {
			if _, statErr := os.Stat(staging); statErr != nil {
				// A missing staging image proves the prior backup never reached a
				// durable publication boundary in this process/incarnation. Redoing
				// backup is safe because the artifact object itself is immutable and
				// the operation checkpoint retains the same artifact ID.
				checkpoint = putCheckpointString(checkpoint, "backupComplete", "false")
			}
		}
		if checkpointString(checkpoint, "backupComplete") == "true" {
			identity, schemaState, readErr := sqlite.ReadMetadataFile(opCtx, staging, s.Manager.Config())
			if readErr != nil {
				_ = db.Close()
				return nil, checkpoint, readErr
			}
			backup = &sqlite.BackupReport{OutputPath: staging, Method: options.Method, Identity: identity, SchemaState: schemaState}
		} else {
			backup, err = db.BackupToStaging(opCtx, staging, sqlite.BackupOptions{Method: options.Method, IntegrityLevel: options.IntegrityLevel})
			if err != nil {
				_ = db.Close()
				return nil, checkpoint, err
			}
			checkpoint = putCheckpointString(checkpoint, "backupComplete", "true")
			checkpoint = putCheckpointString(checkpoint, "backupSha256", backup.Sha256)
			if err := s.updateLifecycleCheckpoint(opCtx, operation.OperationId, checkpoint); err != nil {
				_ = db.Close()
				return nil, checkpoint, err
			}
		}
		closeErr := db.Close()
		if closeErr != nil {
			return nil, checkpoint, closeErr
		}
		base, err := databaseArtifactBase(current, artifactID, core.ArtifactPurposeArchive, core.ArtifactKindSQLiteDatabaseImage, core.ArtifactCoverageArchivePoint, options.Compression, now)
		if err != nil {
			return nil, checkpoint, err
		}
		base = applySchemaEvidenceToManifest(base, backup.SchemaState)
		_, cataloged, err := s.publishPayloadArtifact(opCtx, base, staging, options.RetentionClass, options.KeyID, options.KeyID != "")
		if err != nil {
			return nil, checkpoint, err
		}
		checkpoint = putCheckpointString(checkpoint, "artifactCataloged", "true")
		if err := s.updateLifecycleCheckpoint(opCtx, operation.OperationId, checkpoint); err != nil {
			return nil, checkpoint, err
		}
		if options.PrimaryPolicy == "quarantine-primary" {
			s.Manager.MarkDeleting(*current.DatabaseId)
			_, closeReport, evictErr := s.Manager.Evict(opCtx, *current.DatabaseId, "archive-primary-quarantine", time.Now().Add(30*time.Second))
			if evictErr != nil && !core.IsCode(evictErr, core.ErrorCodeOwnerNotFound) && !core.IsCode(evictErr, core.ErrorCodeDatabaseClosed) {
				return nil, checkpoint, evictErr
			}
			if closeReport.DatabaseID != "" && !closeReport.CloseVerified {
				return nil, checkpoint, core.NewError(core.ErrorCodeDatabaseClosed, opName, "archive primary close was not verified", false)
			}
			if _, err := sqlite.DeletePublishedFileSet(s.cfg.StorageRoot, *current.ShardId, *current.DatabaseId, nil); err != nil {
				return nil, checkpoint, err
			}
			placement, resolveErr := s.Store.ResolvePlacement(opCtx, *current.DatabaseId)
			if resolveErr == nil && placement.State != core.PlacementQuarantined {
				_, _ = s.Store.CompareAndSwapPlacement(opCtx, *current.DatabaseId, placement.RecordVersion, core.Transition{TargetState: string(core.PlacementQuarantined)})
			}
		}
		latest, err := s.Store.GetTenantByKey(opCtx, tenantKey)
		if err != nil {
			return nil, checkpoint, err
		}
		if latest.State == core.TenantArchiving {
			latest, err = s.Store.CompareAndSwapTenant(opCtx, tenantKey, latest.RecordVersion, core.Transition{
				ExpectedState: string(core.TenantArchiving), TargetState: string(core.TenantArchived),
			})
			if err != nil {
				return nil, checkpoint, err
			}
		}
		artifact = *cataloged
		_ = os.Remove(staging)
		_ = os.Remove(staging + "-wal")
		_ = os.Remove(staging + "-shm")
		_ = s.emitAudit(opCtx, "tenant.archive.completed", operation.ActorRef, core.AuditOutcomeSuccess, core.AuditPrivacyControlPlaneConfidential, map[string]any{"operationId": string(operation.OperationId), "tenantKey": string(tenantKey)})
		return []core.ArtifactId{cataloged.ArtifactId}, checkpoint, nil
	})
	if runErr != nil {
		return nil, runErr
	}
	if artifact.ArtifactId == "" && len(finalOperation.ArtifactIds) != 0 {
		if cataloged, loadErr := s.Store.GetArtifactRecord(ctx, finalOperation.ArtifactIds[0]); loadErr == nil {
			artifact = *cataloged
		}
	}
	finalTenant, err := s.Store.GetTenantByKey(ctx, tenantKey)
	if err != nil {
		return nil, err
	}
	return &ArchiveResult{Operation: *finalOperation, Artifact: artifact, Tenant: *finalTenant}, nil
}
