package controlplane

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
)

// RestoreOptions selects one exact restore kind. TargetTenantKey is required
// for same-owner-repair/restore-failover and for restoring an already archived
// tenant in place. TenantID is required when archive-restore/export-import
// creates a new tenant record in this control plane.
type RestoreOptions struct {
	ArtifactID              core.ArtifactId
	Kind                    core.RestoreKind
	TargetTenantKey         *core.TenantKey
	TenantID                core.TenantId
	SchemaUnitID            core.SchemaUnitId
	TargetSchemaVersion     int64
	MinimumToleratedVersion int64
	DesiredSchemaSQL        string
	IntegrityLevel          sqlite.IntegrityLevel
	ActorRef                string
	Reason                  string
}

type RestoreResult struct {
	Operation core.LifecycleOperationRecord
	Tenant    *core.TenantRecord
	Path      string
	Database  core.DatabaseId
}

func suppressionError() error {
	return core.NewError(core.ErrorCodeRestoreAfterErasure, "controlplane.restore", "restore is suppressed by tenant erasure tombstone", false)
}

func (s *Standalone) checkErasureSuppression(ctx context.Context, tenantKey core.TenantKey, artifactCreatedAt time.Time) error {
	now := time.Now().UTC()
	cursor := ""
	for {
		page, err := s.Store.ListErasureTombstones(ctx, core.ErasureFilter{TenantKey: &tenantKey, Scopes: []core.ErasureScope{core.ErasureScopeTenant, core.ErasureScopeDataSubject}}, core.PageRequest{Cursor: cursor})
		if err != nil {
			return err
		}
		for _, record := range page.Items {
			// Restoration is suppressed for completed tombstones and also for
			// pending/approved/in-progress/failed/blocked/cancelled operations: a
			// non-completed erasure may already have destroyed primary copies and
			// requires explicit compensating recovery before pre-erasure artifacts
			// can be trusted again.
			if !now.Before(record.SuppressionRequiredUntil) {
				continue
			}
			if record.Scope == core.ErasureScopeTenant || !artifactCreatedAt.After(record.RequestedAt) {
				return suppressionError()
			}
		}
		if page.NextCursor == "" {
			return nil
		}
		cursor = page.NextCursor
	}
}

func purposeAllowedForRestore(purpose core.ArtifactPurpose, kind core.RestoreKind) bool {
	switch kind {
	case core.RestoreKindArchiveRestore:
		return purpose == core.ArtifactPurposeArchive
	case core.RestoreKindExportImport:
		return purpose == core.ArtifactPurposeExport
	case core.RestoreKindSameOwnerRepair, core.RestoreKindRestoreFailover:
		return purpose == core.ArtifactPurposeBackup || purpose == core.ArtifactPurposeArchive || purpose == core.ArtifactPurposeMovementFinal
	case core.RestoreKindRestoreTest:
		return purpose != core.ArtifactPurposeMovementPrefetch
	default:
		return false
	}
}

// RestoreArtifact implements the SQLite restore matrix with immutable artifact
// consumption, integrity validation before activation, erasure suppression, and
// non-authoritative restore-test isolation. Movement prefetch artifacts are
// never activated.
func (s *Standalone) RestoreArtifact(ctx context.Context, options RestoreOptions, idempotencyKey string) (*RestoreResult, error) {
	opName := "controlplane.restore"
	if err := options.Kind.Validate(); err != nil {
		return nil, err
	}
	if options.IntegrityLevel == "" {
		options.IntegrityLevel = sqlite.IntegrityQuick
	}
	artifactRecord, err := s.Store.GetArtifactRecord(ctx, options.ArtifactID)
	if err != nil {
		return nil, err
	}
	if artifactRecord.TenantKey != nil {
		if err := s.checkErasureSuppression(ctx, *artifactRecord.TenantKey, artifactRecord.CreatedAt); err != nil {
			return nil, err
		}
	}
	if artifactRecord.State != core.ArtifactStateAvailable && artifactRecord.State != core.ArtifactStatePublished {
		return nil, core.NewError(core.ErrorCodeArtifactAccessDenied, opName, "restore source artifact is not available", false)
	}
	header, stream, err := s.Artifacts.GetArtifact(ctx, artifactRecord.Locator)
	if err != nil {
		return nil, err
	}
	manifest := *header
	_ = stream.Close()
	if !purposeAllowedForRestore(manifest.Purpose, options.Kind) {
		return nil, core.NewError(core.ErrorCodeRestoreFailed, opName, "artifact purpose is not valid for requested restore kind", false)
	}
	if manifest.ArtifactKind != core.ArtifactKindSQLiteDatabaseImage && manifest.ArtifactKind != core.ArtifactKindSQLiteLogicalExport {
		return nil, core.NewError(core.ErrorCodeArtifactFormatUnsupported, opName, "restore artifact kind is not a sqlite image", false)
	}
	if manifest.TenantKey != nil {
		if err := s.checkErasureSuppression(ctx, *manifest.TenantKey, artifactRecord.CreatedAt); err != nil {
			return nil, err
		}
	}
	if artifactRecord.TenantKey != nil && manifest.TenantKey != nil && *artifactRecord.TenantKey != *manifest.TenantKey {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, opName, "artifact catalog lineage does not match immutable manifest", false)
	}
	var target *core.TenantRecord
	if options.TargetTenantKey != nil {
		target, err = s.Store.GetTenantByKey(ctx, *options.TargetTenantKey)
		if err != nil {
			return nil, err
		}
	}
	operationTenantKey := core.TenantKey("")
	if target != nil {
		operationTenantKey = target.TenantKey
	} else if manifest.TenantKey != nil {
		operationTenantKey = *manifest.TenantKey
	} else {
		operationTenantKey, err = newUUIDType[core.TenantKey]()
		if err != nil {
			return nil, err
		}
	}
	checkpoint := core.JSONObject{"artifactId": string(options.ArtifactID), "restoreKind": string(options.Kind)}
	if options.DesiredSchemaSQL != "" {
		checkpoint["desiredSchemaSQL"] = options.DesiredSchemaSQL
	}
	if options.TargetSchemaVersion != 0 {
		checkpoint["targetSchemaVersion"] = fmt.Sprintf("%d", options.TargetSchemaVersion)
	}
	if options.MinimumToleratedVersion != 0 {
		checkpoint["minimumToleratedVersion"] = fmt.Sprintf("%d", options.MinimumToleratedVersion)
	}
	operation, err := s.beginLifecycleOperation(ctx, operationTenantKey, core.LifecycleOperationRestore, idempotencyKey, options.ActorRef, options.Reason, core.TenantActive, checkpoint)
	if err != nil {
		return nil, err
	}
	var resultTenant *core.TenantRecord
	var resultPath string
	var resultDatabase core.DatabaseId
	finalOperation, runErr := s.runLifecycleOperation(ctx, operation, func(opCtx context.Context, operation *core.LifecycleOperationRecord) ([]core.ArtifactId, core.JSONObject, error) {
		checkpoint := operation.Checkpoint
		if checkpoint == nil {
			checkpoint = core.JSONObject{}
		}
		// Resolve/construct target incarnation inside recovery so crashes after
		// tenant/place placement creation converge to the same evidence.
		tenant := target
		var err error
		if options.TargetTenantKey != nil {
			tenant, err = s.Store.GetTenantByKey(opCtx, *options.TargetTenantKey)
			if err != nil {
				return nil, checkpoint, err
			}
		}
		newDatabaseID, err := core.NewSQLiteDatabaseId()
		if err != nil {
			return nil, checkpoint, err
		}
		newTenantKey, err := core.NewTenantKey()
		if err != nil {
			return nil, checkpoint, err
		}
		if tenant != nil {
			newTenantKey = tenant.TenantKey
		} else if manifest.TenantKey != nil && options.Kind == core.RestoreKindArchiveRestore {
			newTenantKey = *manifest.TenantKey
		}
		switch options.Kind {
		case core.RestoreKindSameOwnerRepair, core.RestoreKindRestoreFailover:
			if tenant == nil || tenant.DatabaseId == nil || manifest.DatabaseId == nil || *tenant.DatabaseId != *manifest.DatabaseId || manifest.TenantKey == nil || tenant.TenantKey != *manifest.TenantKey {
				return nil, checkpoint, core.NewError(core.ErrorCodeRestoreFailed, opName, "same-owner restore evidence does not match source incarnation", false)
			}
			newDatabaseID = *tenant.DatabaseId
		case core.RestoreKindArchiveRestore:
			if tenant != nil && tenant.State != core.TenantArchived && tenant.State != core.TenantRestoring && tenant.State != core.TenantActive {
				return nil, checkpoint, lifecycleError(opName, tenant.State)
			}
			if tenant != nil && manifest.TenantKey == nil || tenant != nil && *manifest.TenantKey != tenant.TenantKey {
				return nil, checkpoint, core.NewError(core.ErrorCodeRestoreFailed, opName, "archive artifact lineage does not match target archived tenant", false)
			}
		case core.RestoreKindExportImport:
			if tenant != nil {
				return nil, checkpoint, core.NewError(core.ErrorCodeRestoreFailed, opName, "export-import must create a new tenant incarnation", false)
			}
		case core.RestoreKindRestoreTest:
			// Restore-test artifacts are deliberately rewritten to an isolated random
			// identity and never receive an active placement/tenant route.
		}
		if checkpointString(checkpoint, "targetDatabaseId") != "" {
			newDatabaseID = core.DatabaseId(checkpointString(checkpoint, "targetDatabaseId"))
		}
		if checkpointString(checkpoint, "targetTenantKey") != "" {
			newTenantKey = core.TenantKey(checkpointString(checkpoint, "targetTenantKey"))
		}
		var shardID uint32
		if tenant != nil && tenant.ShardId != nil {
			shardID = *tenant.ShardId
		} else {
			if options.TenantID == "" {
				return nil, checkpoint, fmt.Errorf("tenantId is required when restore creates a tenant record")
			}
			shardID, err = core.ComputeVirtualShard(options.TenantID, s.cfg.VirtualShardCount)
			if err != nil {
				return nil, checkpoint, err
			}
		}
		checkpoint = putCheckpointString(checkpoint, "targetDatabaseId", string(newDatabaseID))
		checkpoint = putCheckpointString(checkpoint, "targetTenantKey", string(newTenantKey))
		if err := s.updateLifecycleCheckpoint(opCtx, operation.OperationId, checkpoint); err != nil {
			return nil, checkpoint, err
		}
		staging, err := sqlite.CanonicalStagingDatabasePath(s.cfg.StorageRoot, "restore", operation.OperationId, newDatabaseID)
		if err != nil {
			return nil, checkpoint, err
		}
		payloadPath := staging + ".payload"
		if checkpointString(checkpoint, "payloadExtracted") == "true" {
			if _, statErr := os.Lstat(payloadPath); statErr != nil {
				checkpoint = putCheckpointString(checkpoint, "payloadExtracted", "false")
			}
		}
		if checkpointString(checkpoint, "payloadExtracted") != "true" {
			_ = os.Remove(payloadPath)
			manifestStream, encryptedStream, err := s.Artifacts.GetArtifact(opCtx, artifactRecord.Locator)
			if err != nil {
				return nil, checkpoint, err
			}
			_ = manifestStream
			if err := os.MkdirAll(filepath.Dir(staging), 0o700); err != nil {
				_ = encryptedStream.Close()
				return nil, checkpoint, err
			}
			out, err := os.OpenFile(payloadPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
			if err != nil {
				_ = encryptedStream.Close()
				return nil, checkpoint, err
			}
			_, readErr := core.ReadEnvelope(opCtx, encryptedStream, out, core.EnvelopeReadOptions{KeyProvider: s.Keys})
			syncErr := out.Sync()
			closeErr := out.Close()
			streamClose := encryptedStream.Close()
			if readErr != nil || syncErr != nil || closeErr != nil || streamClose != nil {
				_ = os.Remove(payloadPath)
				return nil, checkpoint, firstErr(readErr, syncErr, closeErr, streamClose)
			}
			checkpoint = putCheckpointString(checkpoint, "payloadExtracted", "true")
			if err := s.updateLifecycleCheckpoint(opCtx, operation.OperationId, checkpoint); err != nil {
				return nil, checkpoint, err
			}
		}
		// Validate the source image before rewrite; rewrite only metadata identity
		// and then revalidate the exact target evidence. sqlite-query logical
		// exports are portable tdbtar1 table bundles rather than SQLite images, so
		// they are first materialized into a tenant-scoped image using the target
		// identity the restore will publish.
		logicalExport := manifest.ArtifactKind == core.ArtifactKindSQLiteLogicalExport
		imageSourcePath := payloadPath
		if logicalExport {
			logicalSchemaUnitID := options.SchemaUnitID
			if logicalSchemaUnitID == "" {
				logicalSchemaUnitID = core.SchemaUnitId("sqlite-db/" + string(newDatabaseID))
			}
			generation := int64(1)
			if options.Kind != core.RestoreKindExportImport && tenant != nil {
				generation = tenant.LifecycleGeneration
			}
			nowMS := time.Now().UTC().UnixMilli()
			applied := int64(1)
			logicalIdentity := sqlite.IdentityMetadata{
				NamespaceID: s.cfg.NamespaceID, ShardID: shardID, DatabaseID: newDatabaseID,
				TenantKey: &newTenantKey, Isolation: core.IsolationSQLiteDatabase,
				LifecycleGeneration: generation, MetadataVersion: sqlite.TenantDBMetadataVersion,
				CreatedAtUnixMillis: nowMS,
			}
			logicalSchemaState := sqlite.SchemaStateMetadata{
				SchemaUnitID: logicalSchemaUnitID, TargetSchemaVersion: 1, AppliedSchemaVersion: &applied,
				MinimumToleratedSchemaVersion: 0, State: "current", UpdatedAtUnixMillis: nowMS,
			}
			materializedPath := staging + ".materialized.db"
			if checkpointString(checkpoint, "logicalMaterialized") == "true" {
				if _, statErr := os.Lstat(materializedPath); statErr != nil {
					checkpoint = putCheckpointString(checkpoint, "logicalMaterialized", "false")
				}
			}
			if checkpointString(checkpoint, "logicalMaterialized") != "true" {
				_ = os.Remove(materializedPath)
				_ = os.Remove(materializedPath + "-wal")
				_ = os.Remove(materializedPath + "-shm")
				if err := sqlite.MaterializeLogicalExportBundleToPath(opCtx, payloadPath, materializedPath, s.Manager.Config(), logicalIdentity, logicalSchemaState); err != nil {
					return nil, checkpoint, err
				}
				checkpoint = putCheckpointString(checkpoint, "logicalMaterialized", "true")
				if err := s.updateLifecycleCheckpoint(opCtx, operation.OperationId, checkpoint); err != nil {
					return nil, checkpoint, err
				}
			}
			imageSourcePath = materializedPath
		}
		// Identity rewrite is destructive. Always restart it from the immutable
		// extracted/materialized stage so a crash in the rewrite window cannot make
		// the operation unrecoverable.
		_ = os.Remove(staging)
		_ = os.Remove(staging + "-wal")
		_ = os.Remove(staging + "-shm")
		if err := copyFileAtomicallyStaging(imageSourcePath, staging); err != nil {
			return nil, checkpoint, err
		}
		sourceIdentity, schemaState, err := sqlite.ReadMetadataFile(opCtx, staging, s.Manager.Config())
		if err != nil {
			return nil, checkpoint, err
		}
		if _, err := sqlite.ValidateSQLiteImageIntegrity(opCtx, staging, s.Manager.Config(), &sourceIdentity, options.IntegrityLevel); err != nil {
			return nil, checkpoint, err
		}
		schemaUnitID := options.SchemaUnitID
		if schemaUnitID == "" {
			if newDatabaseID == sourceIdentity.DatabaseID && schemaState.SchemaUnitID != "" {
				schemaUnitID = schemaState.SchemaUnitID
			} else {
				schemaUnitID = core.SchemaUnitId("sqlite-db/" + string(newDatabaseID))
			}
		}
		targetIdentity := sourceIdentity
		// Namespace identity is deployment-local. A portable artifact imported into
		// this control plane adopts the local namespace even when it was produced by
		// another namespace/language binding.
		targetIdentity.NamespaceID = s.cfg.NamespaceID
		targetIdentity.DatabaseID = newDatabaseID
		targetIdentity.TenantKey = &newTenantKey
		targetIdentity.Isolation = core.IsolationSQLiteDatabase
		targetIdentity.ShardID = shardID
		targetIdentity.PhysicalShardIndex = nil
		if options.Kind == core.RestoreKindExportImport {
			targetIdentity.LifecycleGeneration = 1
		} else if tenant != nil {
			targetIdentity.LifecycleGeneration = tenant.LifecycleGeneration
		}
		if checkpointString(checkpoint, "identityRewritten") != "true" {
			if err := sqlite.RewriteIdentityMetadata(opCtx, staging, s.Manager.Config(), targetIdentity, schemaUnitID); err != nil {
				return nil, checkpoint, err
			}
			checkpoint = putCheckpointString(checkpoint, "identityRewritten", "true")
			if err := s.updateLifecycleCheckpoint(opCtx, operation.OperationId, checkpoint); err != nil {
				return nil, checkpoint, err
			}
		}
		if _, err := sqlite.ValidateSQLiteImageIntegrity(opCtx, staging, s.Manager.Config(), &targetIdentity, options.IntegrityLevel); err != nil {
			return nil, checkpoint, err
		}
		if options.Kind == core.RestoreKindRestoreTest {
			resultTenant = nil
			resultDatabase = newDatabaseID
			resultPath = staging
			return []core.ArtifactId{options.ArtifactID}, checkpoint, nil
		}
		now := time.Now().UTC().Truncate(time.Millisecond)
		if tenant != nil && tenant.DatabaseId != nil && checkpointString(checkpoint, "priorDatabaseId") == "" {
			checkpoint = putCheckpointString(checkpoint, "priorDatabaseId", string(*tenant.DatabaseId))
			if err := s.updateLifecycleCheckpoint(opCtx, operation.OperationId, checkpoint); err != nil {
				return nil, checkpoint, err
			}
		}
		if tenant == nil {
			if options.TenantID == "" {
				return nil, checkpoint, fmt.Errorf("tenantId is required when restore creates a tenant record")
			}
			record := core.TenantRecord{
				TenantId: &options.TenantID, TenantKey: newTenantKey, Isolation: core.IsolationSQLiteDatabase, State: core.TenantRestoring,
				NamespaceId: &s.cfg.NamespaceID, DatabaseId: &newDatabaseID, ShardId: &shardID, SchemaUnitId: &schemaUnitID,
				LifecycleGeneration: targetIdentity.LifecycleGeneration, CreatedAt: now, UpdatedAt: now, RecordVersion: 1,
			}
			tenant, err = s.Store.CreateTenant(opCtx, record, "restore-tenant:"+idempotencyKey)
			if err != nil {
				return nil, checkpoint, err
			}
		} else if tenant.State != core.TenantRestoring {
			evidence := map[string]any{}
			if options.Kind == core.RestoreKindArchiveRestore {
				evidence["databaseId"] = string(newDatabaseID)
				evidence["schemaUnitId"] = string(schemaUnitID)
			}
			tenant, err = s.Store.CompareAndSwapTenant(opCtx, tenant.TenantKey, tenant.RecordVersion, core.Transition{TargetState: string(core.TenantRestoring), Evidence: evidence})
			if err != nil {
				return nil, checkpoint, err
			}
		}
		finalPath, err := sqlite.CanonicalDatabasePath(s.cfg.StorageRoot, shardID, newDatabaseID)
		if err != nil {
			return nil, checkpoint, err
		}
		placement, err := s.Store.GetPlacement(opCtx, newDatabaseID)
		if err != nil {
			if !core.IsCode(err, core.ErrorCodeOwnerNotFound) {
				return nil, checkpoint, err
			}
			if options.Kind == core.RestoreKindSameOwnerRepair || options.Kind == core.RestoreKindRestoreFailover {
				return nil, checkpoint, err
			}
			placementRecord := core.PlacementRecord{
				DatabaseId: newDatabaseID, TenantKey: &newTenantKey, ShardId: int(shardID), OwnerInstanceId: s.cfg.InstanceID,
				OwnerEpoch: 1, State: core.PlacementRestoring, DataReadiness: core.DataReadinessUnknown, StorageUri: "file://" + finalPath,
				UpdatedAt: now, RecordVersion: 1,
			}
			placement, err = s.Store.CreatePlacement(opCtx, placementRecord, "restore-placement:"+string(newDatabaseID))
			if err != nil {
				return nil, checkpoint, err
			}
		}
		if err := s.ensureRestoreSchemaUnit(opCtx, schemaUnitID, newDatabaseID, newTenantKey, schemaState, options, now); err != nil {
			return nil, checkpoint, err
		}
		ownerEpoch := int64(1)
		if placement != nil {
			ownerEpoch = placement.OwnerEpoch
		}
		identityPreserving := options.Kind == core.RestoreKindSameOwnerRepair || options.Kind == core.RestoreKindRestoreFailover
		if identityPreserving {
			if checkpointText := checkpointString(checkpoint, "targetOwnerEpoch"); checkpointText != "" {
				parsed, parseErr := strconv.ParseInt(checkpointText, 10, 64)
				if parseErr != nil {
					return nil, checkpoint, core.NewError(core.ErrorCodeRestoreFailed, opName, "checkpointed restore owner epoch is invalid", false)
				}
				ownerEpoch = parsed
			} else {
				if options.Kind == core.RestoreKindRestoreFailover {
					ownerEpoch++
				}
				checkpoint = putCheckpointString(checkpoint, "targetOwnerEpoch", fmt.Sprintf("%d", ownerEpoch))
				if err := s.updateLifecycleCheckpoint(opCtx, operation.OperationId, checkpoint); err != nil {
					return nil, checkpoint, err
				}
			}
			if checkpointString(checkpoint, "ownershipCommitted") != "true" {
				latestPlacement, placementErr := s.Store.GetPlacement(opCtx, newDatabaseID)
				if placementErr != nil {
					return nil, checkpoint, placementErr
				}
				if options.Kind == core.RestoreKindSameOwnerRepair && latestPlacement.OwnerInstanceId != s.cfg.InstanceID {
					return nil, checkpoint, core.NewError(core.ErrorCodeOwnerMoved, opName, "same-owner repair requires current local ownership", false)
				}
				if s.restorePlacementCASHook != nil {
					if err := s.restorePlacementCASHook(opCtx, newDatabaseID); err != nil {
						return nil, checkpoint, err
					}
				}
				ownershipMatches := latestPlacement.OwnerEpoch == ownerEpoch && latestPlacement.State == core.PlacementRestoring
				if !ownershipMatches {
					updatedPlacement, casErr := s.Store.CompareAndSwapPlacement(opCtx, newDatabaseID, latestPlacement.RecordVersion, core.Transition{
						TargetState: string(core.PlacementRestoring), Evidence: map[string]any{"ownerEpoch": ownerEpoch, "dataReadiness": string(core.DataReadinessUnknown)},
					})
					if casErr != nil {
						if core.IsCrashFault(casErr) {
							return nil, checkpoint, casErr
						}
						reloaded, loadErr := s.Store.GetPlacement(opCtx, newDatabaseID)
						if loadErr != nil || reloaded.OwnerEpoch != ownerEpoch || reloaded.State != core.PlacementRestoring {
							return nil, checkpoint, casErr
						}
						updatedPlacement = reloaded
					}
					placement = updatedPlacement
				} else {
					placement = latestPlacement
				}
				checkpoint = putCheckpointString(checkpoint, "ownershipCommitted", "true")
				checkpoint = putCheckpointString(checkpoint, "ownerEpoch", fmt.Sprintf("%d", ownerEpoch))
				if err := s.updateLifecycleCheckpoint(opCtx, operation.OperationId, checkpoint); err != nil {
					return nil, checkpoint, err
				}
			}
		}
		if options.Kind == core.RestoreKindArchiveRestore {
			priorDatabaseID := core.DatabaseId(checkpointString(checkpoint, "priorDatabaseId"))
			if priorDatabaseID != "" && priorDatabaseID != newDatabaseID {
				s.Manager.MarkDeleting(priorDatabaseID)
				_, closeReport, evictErr := s.Manager.Evict(opCtx, priorDatabaseID, "archive-restore-superseded-primary", time.Now().Add(30*time.Second))
				if evictErr != nil && !core.IsCode(evictErr, core.ErrorCodeOwnerNotFound) && !core.IsCode(evictErr, core.ErrorCodeDatabaseClosed) {
					return nil, checkpoint, evictErr
				}
				if closeReport.DatabaseID != "" && !closeReport.CloseVerified {
					return nil, checkpoint, core.NewError(core.ErrorCodeDatabaseClosed, opName, "superseded archive primary close was not verified", false)
				}
				priorTenantShard := shardID
				if tenant.ShardId != nil {
					priorTenantShard = *tenant.ShardId
				}
				priorPath, pathErr := sqlite.CanonicalDatabasePath(s.cfg.StorageRoot, priorTenantShard, priorDatabaseID)
				if pathErr == nil {
					if _, statErr := os.Lstat(priorPath); statErr == nil {
						if _, err := sqlite.DeletePublishedFileSet(s.cfg.StorageRoot, priorTenantShard, priorDatabaseID, &operation.OperationId); err != nil {
							return nil, checkpoint, err
						}
					}
				}
			}
		}
		if identityPreserving {
			s.Manager.MarkDeleting(newDatabaseID)
			_, closeReport, evictErr := s.Manager.EvictLifecycleReplacement(opCtx, newDatabaseID, "restore-replacement")
			if evictErr != nil && !core.IsCode(evictErr, core.ErrorCodeOwnerNotFound) && !core.IsCode(evictErr, core.ErrorCodeDatabaseClosed) {
				return nil, checkpoint, evictErr
			}
			if closeReport.DatabaseID != "" && !closeReport.CloseVerified {
				return nil, checkpoint, core.NewError(core.ErrorCodeDatabaseClosed, opName, "pre-restore database close was not verified", false)
			}
		}
		if checkpointString(checkpoint, "published") != "true" {
			if identityPreserving {
				if _, err := os.Lstat(finalPath); err == nil {
					if _, err := sqlite.DeletePublishedFileSet(s.cfg.StorageRoot, shardID, newDatabaseID, &operation.OperationId); err != nil {
						return nil, checkpoint, err
					}
				}
			}
			if err := sqlite.PublishStagedDatabase(opCtx, staging, finalPath); err != nil {
				return nil, checkpoint, err
			}
			checkpoint = putCheckpointString(checkpoint, "published", "true")
			if err := s.updateLifecycleCheckpoint(opCtx, operation.OperationId, checkpoint); err != nil {
				return nil, checkpoint, err
			}
		}
		if err := s.reconcileRestoredSchemaBeforeActivation(opCtx, newDatabaseID, shardID, targetIdentity, ownerEpoch, schemaUnitID, schemaState, options); err != nil {
			return nil, checkpoint, err
		}
		if checkpointString(checkpoint, "schemaReconciled") != "true" {
			checkpoint = putCheckpointString(checkpoint, "schemaReconciled", "true")
			if err := s.updateLifecycleCheckpoint(opCtx, operation.OperationId, checkpoint); err != nil {
				return nil, checkpoint, err
			}
		}
		if manifest.TenantKey != nil {
			if err := s.checkErasureSuppression(opCtx, *manifest.TenantKey, artifactRecord.CreatedAt); err != nil {
				return nil, checkpoint, err
			}
		}
		if err := s.checkErasureSuppression(opCtx, tenant.TenantKey, artifactRecord.CreatedAt); err != nil {
			return nil, checkpoint, err
		}
		if placement != nil && placement.State != core.PlacementActive {
			currentPlacement, placementErr := s.Store.GetPlacement(opCtx, newDatabaseID)
			if placementErr != nil {
				return nil, checkpoint, placementErr
			}
			if currentPlacement.OwnerEpoch != ownerEpoch {
				return nil, checkpoint, core.NewError(core.ErrorCodeStaleEpoch, opName, "restore placement owner epoch changed before activation", false)
			}
			updatedPlacement, casErr := s.Store.CompareAndSwapPlacement(opCtx, newDatabaseID, currentPlacement.RecordVersion, core.Transition{
				TargetState: string(core.PlacementActive), Evidence: map[string]any{"dataReadiness": string(core.DataReadinessRestoreVerified), "storageUri": "file://" + finalPath},
			})
			if casErr != nil {
				if core.IsCrashFault(casErr) {
					return nil, checkpoint, casErr
				}
				reloaded, loadErr := s.Store.GetPlacement(opCtx, newDatabaseID)
				if loadErr != nil || reloaded.State != core.PlacementActive || reloaded.OwnerEpoch != ownerEpoch {
					return nil, checkpoint, casErr
				}
				updatedPlacement = reloaded
			}
			placement = updatedPlacement
		}
		latest, err := s.Store.GetTenantByKey(opCtx, tenant.TenantKey)
		if err != nil {
			return nil, checkpoint, err
		}
		if latest.State == core.TenantRestoring || latest.State == core.TenantArchived {
			latest, err = s.Store.CompareAndSwapTenant(opCtx, tenant.TenantKey, latest.RecordVersion, core.Transition{
				TargetState: string(core.TenantActive), Evidence: map[string]any{"databaseId": string(newDatabaseID), "schemaUnitId": string(schemaUnitID)},
			})
			if err != nil {
				return nil, checkpoint, err
			}
		}
		resultTenant = latest
		resultDatabase = newDatabaseID
		resultPath = finalPath
		_ = s.emitAudit(opCtx, "tenant.restore.completed", operation.ActorRef, core.AuditOutcomeSuccess, core.AuditPrivacyControlPlaneConfidential, map[string]any{"operationId": string(operation.OperationId), "tenantKey": string(latest.TenantKey)})
		return []core.ArtifactId{options.ArtifactID}, checkpoint, nil
	})
	if runErr != nil {
		return nil, runErr
	}
	if resultTenant == nil && options.Kind != core.RestoreKindRestoreTest {
		targetKeyText := checkpointString(finalOperation.Checkpoint, "targetTenantKey")
		if targetKeyText == "" && options.TargetTenantKey != nil {
			targetKeyText = string(*options.TargetTenantKey)
		}
		if targetKeyText != "" {
			if tenant, loadErr := s.Store.GetTenantByKey(ctx, core.TenantKey(targetKeyText)); loadErr == nil {
				resultTenant = tenant
			}
		}
	}
	if resultDatabase == "" {
		resultDatabase = core.DatabaseId(checkpointString(finalOperation.Checkpoint, "targetDatabaseId"))
	}
	if resultPath == "" && resultTenant != nil && resultTenant.ShardId != nil && resultDatabase != "" {
		resultPath, _ = sqlite.CanonicalDatabasePath(s.cfg.StorageRoot, *resultTenant.ShardId, resultDatabase)
	}
	return &RestoreResult{Operation: *finalOperation, Tenant: resultTenant, Path: resultPath, Database: resultDatabase}, nil
}

func (s *Standalone) ensureRestoreSchemaUnit(ctx context.Context, schemaUnitID core.SchemaUnitId, databaseID core.DatabaseId, tenantKey core.TenantKey, schemaState sqlite.SchemaStateMetadata, options RestoreOptions, now time.Time) error {
	target := options.TargetSchemaVersion
	if target == 0 {
		target = schemaState.TargetSchemaVersion
	}
	minimum := options.MinimumToleratedVersion
	if minimum == 0 {
		minimum = schemaState.MinimumToleratedSchemaVersion
	}
	existing, err := s.Store.GetSchemaUnit(ctx, schemaUnitID)
	if err == nil {
		if existing.DatabaseId == nil || *existing.DatabaseId != databaseID || existing.TenantKey == nil || *existing.TenantKey != tenantKey {
			return core.NewError(core.ErrorCodeLifecycleOperationConflict, "controlplane.restore.schemaunit", "restore schema unit belongs to a different incarnation", false)
		}
		return nil
	}
	record := core.SchemaUnitRecord{
		SchemaUnitId: schemaUnitID, Engine: core.EngineSQLite, Scope: core.SchemaUnitScopeSQLiteDatabase,
		DatabaseId: &databaseID, TenantKey: &tenantKey, TargetSchemaVersion: target, MinimumToleratedSchemaVersion: minimum,
		State: core.SchemaUnitPending, UpdatedAt: now, RecordVersion: 1,
	}
	_, err = s.Store.PutSchemaUnit(ctx, record)
	return err
}

// reconcileRestoredSchemaBeforeActivation performs compatibility evaluation and
// any required reconciliation while the tenant remains restoring. Activation is
// therefore impossible for an incompatible or unreconciled image.
func (s *Standalone) reconcileRestoredSchemaBeforeActivation(ctx context.Context, databaseID core.DatabaseId, shardID uint32, identity sqlite.IdentityMetadata, ownerEpoch int64, schemaUnitID core.SchemaUnitId, sourceSchema sqlite.SchemaStateMetadata, options RestoreOptions) error {
	target := options.TargetSchemaVersion
	if target == 0 {
		target = sourceSchema.TargetSchemaVersion
	}
	minimum := options.MinimumToleratedVersion
	if minimum == 0 {
		minimum = sourceSchema.MinimumToleratedSchemaVersion
	}
	_, currentSchema, err := sqlite.ReadMetadataFile(ctx, sqlitePathForValidation(s.cfg.StorageRoot, shardID, databaseID), s.Manager.Config())
	if err != nil {
		return err
	}
	applied := int64(0)
	if currentSchema.AppliedSchemaVersion != nil {
		applied = *currentSchema.AppliedSchemaVersion
	}
	needsReconcile := options.DesiredSchemaSQL != "" && (applied != target || currentSchema.SchemaFingerprint == nil)
	if target == 0 && minimum == 0 && !needsReconcile {
		return core.NewError(core.ErrorCodeMigrationFailed, "controlplane.restore.schema", "restored schema has no declared compatibility window", false)
	}
	compatible := target != 0 && applied >= minimum && applied <= target
	if !compatible && !needsReconcile {
		return core.NewError(core.ErrorCodeMigrationFailed, "controlplane.restore.schema", "restored schema is outside the declared compatibility window", false)
	}
	if !needsReconcile {
		if currentSchema.SchemaUnitID == schemaUnitID {
			return nil
		}
		// Metadata schema-unit rewrite is already complete. With no application
		// reconciliation required there is nothing else to converge.
		return nil
	}
	if options.DesiredSchemaSQL == "" {
		return core.NewError(core.ErrorCodeMigrationFailed, "controlplane.restore.schema", "restore requires schema reconciliation SQL before activation", false)
	}
	validator := sqlite.AccessValidatorFunc(func(ctx context.Context, id core.DatabaseId, epoch int64) error {
		if id != databaseID || epoch != ownerEpoch {
			return core.NewError(core.ErrorCodeStaleEpoch, "controlplane.restore.schema.validate", "restore schema handle is stale", false)
		}
		return nil
	})
	db, err := sqlite.OpenDatabase(ctx, s.Manager, sqlite.AcquireRequest{
		DatabaseID: databaseID, ShardID: shardID, Type: sqlite.LeaseRestore, ExpectedIdentity: &identity,
		OwnerEpoch: ownerEpoch, Validator: validator,
	})
	if err != nil {
		return err
	}
	result, reconcileErr := db.ReconcileSchema(ctx, sqlite.SchemaReconcileRequest{
		SchemaUnitID: schemaUnitID, DesiredSQL: options.DesiredSchemaSQL, TargetSchemaVersion: target,
		MinimumToleratedSchemaVersion: minimum, ReplicationAdapter: s.cfg.ReplicationAdapter, ReplicaTechnologyVersion: s.cfg.ReplicaTechnologyVersion,
	})
	closeErr := db.Close()
	if reconcileErr != nil {
		return errors.Join(core.NewError(core.ErrorCodeMigrationFailed, "controlplane.restore.schema", "restore schema reconciliation failed", false), reconcileErr, closeErr)
	}
	if closeErr != nil {
		return closeErr
	}
	unit, err := s.Store.GetSchemaUnit(ctx, schemaUnitID)
	if err != nil {
		return err
	}
	evidence := map[string]any{"appliedSchemaVersion": target}
	if result != nil && result.SchemaFingerprint != "" {
		evidence["schemaFingerprint"] = string(result.SchemaFingerprint)
	}
	_, err = s.Store.CompareAndSwapSchemaUnit(ctx, schemaUnitID, unit.RecordVersion, core.Transition{TargetState: string(core.SchemaUnitCurrent), Evidence: evidence})
	return err
}

func copyFileAtomicallyStaging(sourcePath, targetPath string) error {
	in, err := os.Open(sourcePath)
	if err != nil {
		return err
	}
	out, err := os.OpenFile(targetPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		_ = in.Close()
		return err
	}
	_, copyErr := io.Copy(out, in)
	syncErr := error(nil)
	if copyErr == nil {
		syncErr = out.Sync()
	}
	closeOutErr := out.Close()
	closeInErr := in.Close()
	if copyErr != nil || syncErr != nil || closeOutErr != nil || closeInErr != nil {
		_ = os.Remove(targetPath)
		return firstErr(copyErr, syncErr, closeOutErr, closeInErr)
	}
	return nil
}

func sqlitePathForValidation(storageRoot string, shardID uint32, databaseID core.DatabaseId) string {
	path, _ := sqlite.CanonicalDatabasePath(storageRoot, shardID, databaseID)
	return path
}

// UnarchiveTenant is the tenant-facing archive-restore workflow. Archive
// restoration is non-mutating for the archive artifact and reactivates the
// tenant through the ordinary restore kind matrix.
func (s *Standalone) UnarchiveTenant(ctx context.Context, tenantKey core.TenantKey, artifactID core.ArtifactId, idempotencyKey string) (*RestoreResult, error) {
	return s.RestoreArtifact(ctx, RestoreOptions{ArtifactID: artifactID, Kind: core.RestoreKindArchiveRestore, TargetTenantKey: &tenantKey}, idempotencyKey)
}
