package controlplane

import (
	"context"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
)

// BackupTenantOptions controls operational backup artifact production. Backup
// is a hot consistent artifact operation, not a tenant lifecycle state transition.
type BackupTenantOptions struct {
	Method         sqlite.BackupMethod
	IntegrityLevel sqlite.IntegrityLevel
	Compression    core.ArtifactCompression
	KeyID          string
	RetentionClass string
	ActorRef       string
}

type BackupTenantResult struct {
	Artifact core.ArtifactRecord
	Backup   sqlite.BackupReport
}

// BackupTenant creates a validated owner-scoped consistent SQLite image,
// envelopes it immutably as purpose=backup, verifies transport evidence, and
// catalogs it. Backup does not suspend or transition the tenant and never copies
// raw live .db/-wal bytes.
func (s *Standalone) BackupTenant(ctx context.Context, tenantKey core.TenantKey, options BackupTenantOptions) (*BackupTenantResult, error) {
	opName := "controlplane.backup"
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
	if tenant.Isolation != core.IsolationSQLiteDatabase || tenant.DatabaseId == nil {
		return nil, core.NewError(core.ErrorCodeTenantStateConflict, opName, "backup requires a sqlite-database tenant", false)
	}
	if tenant.State != core.TenantActive && tenant.State != core.TenantSuspended {
		return nil, lifecycleError(opName, tenant.State)
	}
	db, _, _, err := s.openMaintenanceDatabase(ctx, tenant, sqlite.LeaseMaintenance)
	if err != nil {
		return nil, err
	}
	operationID, err := core.NewOperationId()
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	staging, err := sqlite.CanonicalStagingDatabasePath(s.cfg.StorageRoot, "backup", operationID, *tenant.DatabaseId)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	report, err := db.BackupToStaging(ctx, staging, sqlite.BackupOptions{Method: options.Method, IntegrityLevel: options.IntegrityLevel})
	closeErr := db.Close()
	if err != nil {
		return nil, err
	}
	if closeErr != nil {
		return nil, closeErr
	}
	artifactID, err := newUUIDType[core.ArtifactId]()
	if err != nil {
		return nil, err
	}
	base, err := databaseArtifactBase(tenant, artifactID, core.ArtifactPurposeBackup, core.ArtifactKindSQLiteDatabaseImage, core.ArtifactCoverageConsistentSnapshot, options.Compression, time.Now().UTC())
	if err != nil {
		return nil, err
	}
	base = applySchemaEvidenceToManifest(base, report.SchemaState)
	_, cataloged, err := s.publishPayloadArtifact(ctx, base, staging, options.RetentionClass, options.KeyID, options.KeyID != "")
	if err != nil {
		return nil, err
	}
	_ = s.emitAudit(ctx, "tenant.backup.completed", options.ActorRef, core.AuditOutcomeSuccess, core.AuditPrivacyControlPlaneConfidential, map[string]any{"tenantKey": string(tenantKey)})
	return &BackupTenantResult{Artifact: *cataloged, Backup: *report}, nil
}
