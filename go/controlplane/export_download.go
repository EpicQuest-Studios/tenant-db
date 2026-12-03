package controlplane

import (
	"context"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
)

// ExportOptions controls consistent tenant/data-subject export production.
type ExportOptions struct {
	Method         sqlite.BackupMethod
	IntegrityLevel sqlite.IntegrityLevel
	Compression    core.ArtifactCompression
	KeyID          string
	RetentionClass string
	DataSubjectRef string
	Inventory      *core.TenantDataInventory
	SubjectColumns map[string]string
	ActorRef       string
	Reason         string
}

type ExportResult struct {
	Operation core.LifecycleOperationRecord
	Artifact  core.ArtifactRecord
}

// ExportTenant produces and catalogs an immutable export artifact. DATABASE
// mode uses an owner-scoped consistent SQLite image. sqlite-query mode requires
// the versioned application inventory and uses logical row extraction; it never
// copies a shared physical shard image.
func (s *Standalone) ExportTenant(ctx context.Context, tenantKey core.TenantKey, options ExportOptions, idempotencyKey string) (*ExportResult, error) {
	opName := "controlplane.export"
	if options.Method == "" {
		options.Method = sqlite.BackupMethodOnlineBackup
	}
	if options.IntegrityLevel == "" {
		options.IntegrityLevel = sqlite.IntegrityQuick
	}
	if options.Compression == "" {
		options.Compression = core.ArtifactCompressionZstd
	}
	tenant, err := s.Store.GetTenantByKey(ctx, tenantKey)
	if err != nil {
		return nil, err
	}
	if tenant.State != core.TenantActive && tenant.State != core.TenantSuspended {
		return nil, lifecycleError(opName, tenant.State)
	}
	if tenant.Isolation == core.IsolationSQLiteQuery && options.Inventory == nil {
		return nil, core.NewError(core.ErrorCodePrivacyInventoryMissing, opName, "sqlite-query export requires a versioned tenant data inventory", false)
	}
	if options.DataSubjectRef != "" && (options.Inventory == nil || len(options.SubjectColumns) == 0) {
		return nil, core.NewError(core.ErrorCodePrivacyInventoryMissing, opName, "data-subject export requires inventory and explicit subject-column mapping", false)
	}
	artifactID, err := newUUIDType[core.ArtifactId]()
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	checkpoint := core.JSONObject{"artifactId": string(artifactID), "artifactCreatedAt": now.Format("2006-01-02T15:04:05.000Z")}
	operation, err := s.beginLifecycleOperation(ctx, tenantKey, core.LifecycleOperationExport, idempotencyKey, options.ActorRef, options.Reason, tenant.State, checkpoint)
	if err != nil {
		return nil, err
	}
	if checkpointString(operation.Checkpoint, "artifactId") != "" {
		artifactID = core.ArtifactId(checkpointString(operation.Checkpoint, "artifactId"))
	}
	if created, parseErr := time.Parse("2006-01-02T15:04:05.000Z", checkpointString(operation.Checkpoint, "artifactCreatedAt")); parseErr == nil {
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
		if current.State != core.TenantActive && current.State != core.TenantSuspended {
			return nil, checkpoint, lifecycleError(opName, current.State)
		}
		var payloadPath string
		var schemaState sqlite.SchemaStateMetadata
		if current.Isolation == core.IsolationSQLiteDatabase {
			db, _, _, err := s.openMaintenanceDatabase(opCtx, current, sqlite.LeaseMaintenance)
			if err != nil {
				return nil, checkpoint, err
			}
			staging, err := sqlite.CanonicalStagingDatabasePath(s.cfg.StorageRoot, "export", operation.OperationId, *current.DatabaseId)
			if err != nil {
				_ = db.Close()
				return nil, checkpoint, err
			}
			backup, err := db.BackupToStaging(opCtx, staging, sqlite.BackupOptions{Method: options.Method, IntegrityLevel: options.IntegrityLevel})
			closeErr := db.Close()
			if err != nil {
				return nil, checkpoint, err
			}
			if closeErr != nil {
				return nil, checkpoint, closeErr
			}
			payloadPath = staging
			schemaState = backup.SchemaState
		} else if current.Isolation == core.IsolationSQLiteQuery {
			payload, schema, err := s.exportQueryTenantImage(opCtx, current, operation, *options.Inventory, options.DataSubjectRef, options.SubjectColumns)
			if err != nil {
				return nil, checkpoint, err
			}
			payloadPath = payload
			schemaState = schema
		} else {
			return nil, checkpoint, core.NewError(core.ErrorCodeTenantStateConflict, opName, "export is not implemented for this isolation mode", false)
		}
		if options.DataSubjectRef != "" && current.Isolation == core.IsolationSQLiteDatabase {
			if _, err := sqlite.DeleteRowsNotMatchingDataSubject(opCtx, payloadPath, s.Manager.Config(), *options.Inventory, options.DataSubjectRef, options.SubjectColumns); err != nil {
				return nil, checkpoint, err
			}
			// Ordinary DELETE leaves other subjects' bytes in SQLite freelist and
			// unallocated pages. Rebuild the scoped staging image through VACUUM INTO
			// and publish only the fresh compacted file, never the original copy.
			rebuiltPath := payloadPath + ".vacuumed.db"
			_ = os.Remove(rebuiltPath)
			rebuilt, err := sqlite.VacuumRebuildStagedSQLiteImage(opCtx, payloadPath, rebuiltPath, s.Manager.Config(), options.IntegrityLevel)
			if err != nil {
				return nil, checkpoint, err
			}
			_ = os.Remove(payloadPath)
			_ = os.Remove(payloadPath + "-wal")
			_ = os.Remove(payloadPath + "-shm")
			payloadPath = rebuilt.OutputPath
			schemaState = rebuilt.SchemaState
		}
		var base core.TenantArtifactManifest
		if current.Isolation == core.IsolationSQLiteQuery {
			base = core.TenantArtifactManifest{
				FormatVersion: 1, Envelope: core.ArtifactEnvelopeTDBA1, ArtifactId: artifactID,
				Purpose: core.ArtifactPurposeExport, ArtifactKind: core.ArtifactKindSQLiteLogicalExport,
				Engine: core.EngineSQLite, Isolation: core.IsolationSQLiteQuery, TenantKey: &current.TenantKey,
				ShardId: current.ShardId, Coverage: core.ArtifactCoverageExportSnapshot,
				PayloadMediaType: "application/x-tar+tdbtar1", Compression: options.Compression, CreatedAt: now.UTC(),
			}
		} else {
			base, err = databaseArtifactBase(current, artifactID, core.ArtifactPurposeExport, core.ArtifactKindSQLiteDatabaseImage, core.ArtifactCoverageExportSnapshot, options.Compression, now)
			if err != nil {
				return nil, checkpoint, err
			}
		}
		base = applySchemaEvidenceToManifest(base, schemaState)
		if options.DataSubjectRef != "" {
			// The reference is a privacy-classified scope discriminator, not copied
			// row payload. It stays in control-plane metadata and is never an object key.
			if base.SharedDependencyManifest == nil {
				base.SharedDependencyManifest = []core.SharedDependencyEntry{}
			}
		}
		checkpoint = putCheckpointString(checkpoint, "payloadProduced", "true")
		if err := s.updateLifecycleCheckpoint(opCtx, operation.OperationId, checkpoint); err != nil {
			return nil, checkpoint, err
		}
		_, cataloged, err := s.publishPayloadArtifact(opCtx, base, payloadPath, options.RetentionClass, options.KeyID, options.KeyID != "")
		if err != nil {
			return nil, checkpoint, err
		}
		artifact = *cataloged
		checkpoint = putCheckpointString(checkpoint, "artifactCataloged", "true")
		if err := s.updateLifecycleCheckpoint(opCtx, operation.OperationId, checkpoint); err != nil {
			return nil, checkpoint, err
		}
		_ = s.emitAudit(opCtx, "tenant.export.completed", operation.ActorRef, core.AuditOutcomeSuccess, core.AuditPrivacyControlPlaneConfidential, map[string]any{"operationId": string(operation.OperationId), "tenantKey": string(tenantKey)})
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
	return &ExportResult{Operation: *finalOperation, Artifact: artifact}, nil
}

// exportQueryTenantImage is wired in query.go. Keeping the indirection here
// makes the unsupported isolation failure explicit if query support is absent.
func (s *Standalone) exportQueryTenantImage(ctx context.Context, tenant *core.TenantRecord, operation *core.LifecycleOperationRecord, inventory core.TenantDataInventory, dataSubjectRef string, subjectColumns map[string]string) (string, sqlite.SchemaStateMetadata, error) {
	return exportQueryTenantImage(ctx, s, tenant, operation, inventory, dataSubjectRef, subjectColumns)
}

// DownloadGrantOptions controls portability access independent of artifact existence.
type DownloadGrantOptions struct {
	RequesterRef string
	Delivery     core.DownloadGrantDelivery
	MaxDownloads int
	TTL          time.Duration
}

// CreateDownloadGrant creates durable audited access to an existing available export.
func (s *Standalone) CreateDownloadGrant(ctx context.Context, exportID core.ArtifactId, options DownloadGrantOptions, idempotencyKey string) (*core.DownloadGrant, error) {
	op := "controlplane.download-grant.create"
	artifact, err := s.Store.GetArtifactRecord(ctx, exportID)
	if err != nil {
		return nil, err
	}
	if artifact.Purpose != core.ArtifactPurposeExport || artifact.State != core.ArtifactStateAvailable || artifact.TenantKey == nil {
		return nil, core.NewError(core.ErrorCodeArtifactAccessDenied, op, "artifact is not an available tenant export", false)
	}
	if options.Delivery == core.DownloadGrantDeliverySignedURL {
		return nil, core.NewError(core.ErrorCodeArtifactAccessDenied, op, "artifact locator does not support signed URL delivery", false)
	}
	if options.TTL <= 0 {
		options.TTL = time.Hour
	}
	if options.Delivery == "" {
		options.Delivery = core.DownloadGrantDeliveryApplicationMediated
	}
	if options.RequesterRef == "" {
		return nil, fmt.Errorf("download grant requester reference must not be empty")
	}
	grantID, err := newUUIDType[core.GrantId]()
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	maxDownloads := options.MaxDownloads
	if maxDownloads == 0 {
		maxDownloads = 1
	}
	record := core.DownloadGrant{
		GrantId: grantID, ExportId: exportID, TenantKey: *artifact.TenantKey, State: core.DownloadGrantActive,
		RequesterRef: options.RequesterRef, Delivery: options.Delivery, ExpiresAt: now.Add(options.TTL),
		MaxDownloads: &maxDownloads, CreatedAt: now, RecordVersion: 1,
	}
	grant, err := s.Store.CreateDownloadGrant(ctx, record, "download-grant:"+idempotencyKey)
	if err != nil {
		return nil, err
	}
	_ = s.emitAudit(ctx, "artifact.download-grant.created", options.RequesterRef, core.AuditOutcomeSuccess, core.AuditPrivacyPrivileged, map[string]any{"tenantKey": string(grant.TenantKey)})
	return grant, nil
}

// RevokeDownloadGrant revokes active access and emits the required denial/state audit.
func (s *Standalone) RevokeDownloadGrant(ctx context.Context, grantID core.GrantId, actorRef string) (*core.DownloadGrant, error) {
	grant, err := s.Store.GetDownloadGrant(ctx, grantID)
	if err != nil {
		return nil, err
	}
	if grant.State != core.DownloadGrantActive {
		return grant, nil
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	updated, err := s.Store.CompareAndSwapDownloadGrant(ctx, grantID, grant.RecordVersion, core.Transition{
		ExpectedState: string(core.DownloadGrantActive), TargetState: string(core.DownloadGrantRevoked), Evidence: map[string]any{"revokedAt": now.Format("2006-01-02T15:04:05.000Z")},
	})
	if err != nil {
		return nil, err
	}
	_ = s.emitAudit(ctx, "artifact.download-grant.revoked", actorRef, core.AuditOutcomeSuccess, core.AuditPrivacyPrivileged, map[string]any{"tenantKey": string(grant.TenantKey)})
	return updated, nil
}

// OpenArtifactDownload validates expiry/revocation/exhaustion and returns the
// complete immutable envelope stream. Successful final consumption atomically
// advances the durable download count/state.
func (s *Standalone) OpenArtifactDownload(ctx context.Context, grantID core.GrantId) (*core.TenantArtifactManifest, io.ReadCloser, error) {
	op := "controlplane.artifact.download"
	grant, err := s.Store.GetDownloadGrant(ctx, grantID)
	if err != nil {
		return nil, nil, err
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	if grant.State == core.DownloadGrantActive && !now.Before(grant.ExpiresAt) {
		if updated, casErr := s.Store.CompareAndSwapDownloadGrant(ctx, grantID, grant.RecordVersion, core.Transition{ExpectedState: string(core.DownloadGrantActive), TargetState: string(core.DownloadGrantExpired)}); casErr == nil {
			grant = updated
		}
	}
	if grant.State == core.DownloadGrantExpired {
		_ = s.emitAudit(ctx, "artifact.download.denied", grant.RequesterRef, core.AuditOutcomeDenied, core.AuditPrivacyPrivileged, map[string]any{"tenantKey": string(grant.TenantKey)})
		return nil, nil, core.NewError(core.ErrorCodeDownloadGrantExpired, op, "download grant is expired", false)
	}
	if grant.State != core.DownloadGrantActive {
		_ = s.emitAudit(ctx, "artifact.download.denied", grant.RequesterRef, core.AuditOutcomeDenied, core.AuditPrivacyPrivileged, map[string]any{"tenantKey": string(grant.TenantKey)})
		return nil, nil, core.NewError(core.ErrorCodeArtifactAccessDenied, op, "download grant is revoked or exhausted", false)
	}
	artifact, err := s.Store.GetArtifactRecord(ctx, grant.ExportId)
	if err != nil {
		return nil, nil, err
	}
	if artifact.State == core.ArtifactStatePurged {
		_ = s.emitAudit(ctx, "artifact.download.denied", grant.RequesterRef, core.AuditOutcomeDenied, core.AuditPrivacyPrivileged, map[string]any{"tenantKey": string(grant.TenantKey)})
		return nil, nil, core.NewError(core.ErrorCodeExportNotFound, op, "export artifact was purged", false)
	}
	if artifact.State != core.ArtifactStateAvailable && artifact.State != core.ArtifactStatePublished {
		return nil, nil, core.NewError(core.ErrorCodeArtifactAccessDenied, op, "export artifact is not downloadable", false)
	}
	manifest, stream, err := s.Artifacts.GetArtifact(ctx, artifact.Locator)
	if err != nil {
		return nil, nil, err
	}
	completion := newArtifactDownloadCompletionStream(stream, s.Keys, func() error {
		return s.completeArtifactDownload(context.Background(), grantID)
	})
	return manifest, completion, nil
}

// artifactDownloadCompletionStream is a pass-through tdba1 stream validator.
// Bytes returned to the caller are simultaneously fed through core.ReadEnvelope
// into io.Discard. Grant completion is therefore committed only after the raw
// stream reaches EOF *and* the envelope's compression/digest/authentication
// checks have succeeded. Closing early or truncating/corrupting bytes never
// consumes a grant.
type artifactDownloadCompletionStream struct {
	inner      io.ReadCloser
	pipeReader *io.PipeReader
	pipeWriter *io.PipeWriter
	validated  chan error
	once       sync.Once
	complete   func() error
	err        error
}

func newArtifactDownloadCompletionStream(inner io.ReadCloser, keys core.KeyProvider, complete func() error) *artifactDownloadCompletionStream {
	pipeReader, pipeWriter := io.Pipe()
	validated := make(chan error, 1)
	go func() {
		_, err := core.ReadEnvelope(context.Background(), pipeReader, io.Discard, core.EnvelopeReadOptions{KeyProvider: keys})
		validated <- err
	}()
	return &artifactDownloadCompletionStream{inner: inner, pipeReader: pipeReader, pipeWriter: pipeWriter, validated: validated, complete: complete}
}

func (s *artifactDownloadCompletionStream) Read(p []byte) (int, error) {
	if s.err != nil {
		return 0, s.err
	}
	n, readErr := s.inner.Read(p)
	if n > 0 {
		if _, err := s.pipeWriter.Write(p[:n]); err != nil {
			s.err = err
			return 0, err
		}
	}
	if readErr == io.EOF {
		_ = s.pipeWriter.Close()
		validationErr := <-s.validated
		if validationErr != nil {
			s.err = validationErr
			return n, validationErr
		}
		s.once.Do(func() { s.err = s.complete() })
		if s.err != nil {
			return n, s.err
		}
	}
	return n, readErr
}

func (s *artifactDownloadCompletionStream) Close() error {
	_ = s.pipeWriter.Close()
	_ = s.pipeReader.Close()
	return s.inner.Close()
}

// completeArtifactDownload commits grant consumption only after the caller has
// consumed the immutable envelope through EOF. Envelope authentication failures
// before EOF therefore never consume grants or produce false success audit.
func (s *Standalone) completeArtifactDownload(ctx context.Context, grantID core.GrantId) error {
	op := "controlplane.artifact.download.complete"
	grant, err := s.Store.GetDownloadGrant(ctx, grantID)
	if err != nil {
		return err
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	if grant.State != core.DownloadGrantActive {
		return core.NewError(core.ErrorCodeArtifactAccessDenied, op, "download grant became inactive before completion", false)
	}
	if !now.Before(grant.ExpiresAt) {
		return core.NewError(core.ErrorCodeDownloadGrantExpired, op, "download grant expired before completion", false)
	}
	count := grant.DownloadCount + 1
	target := core.DownloadGrantActive
	if grant.MaxDownloads != nil && count >= *grant.MaxDownloads {
		target = core.DownloadGrantExhausted
	}
	evidence := map[string]any{"downloadCount": count, "lastDownloadedAt": now.Format("2006-01-02T15:04:05.000Z")}
	if _, err := s.Store.CompareAndSwapDownloadGrant(ctx, grantID, grant.RecordVersion, core.Transition{ExpectedState: string(core.DownloadGrantActive), TargetState: string(target), Evidence: evidence}); err != nil {
		return err
	}
	_ = s.emitAudit(ctx, "artifact.download.completed", grant.RequesterRef, core.AuditOutcomeSuccess, core.AuditPrivacyPrivileged, map[string]any{"tenantKey": string(grant.TenantKey)})
	return nil
}
