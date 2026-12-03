package controlplane

import (
	"context"
	"io"
	"testing"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func provisionPhase2Tenant(t *testing.T, standalone *Standalone, tenantID core.TenantId) *ProvisionResult {
	t.Helper()
	provisioned, err := standalone.ProvisionTenant(context.Background(), ProvisionRequest{
		TenantID: tenantID, TargetSchemaVersion: 1, IdempotencyKey: "provision-" + string(tenantID),
	})
	if err != nil {
		t.Fatalf("provision: %v", err)
	}
	db, err := standalone.OpenTenantDatabase(context.Background(), provisioned.Tenant.TenantKey)
	if err != nil {
		t.Fatalf("open provisioned tenant: %v", err)
	}
	if _, err := db.Exec(context.Background(), `CREATE TABLE items(id INTEGER PRIMARY KEY, value TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(context.Background(), `INSERT INTO items(value) VALUES('alpha')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	return provisioned
}

func TestPhase2ArchiveExportDownloadAndRestoreSmoke(t *testing.T) {
	ctx := context.Background()
	standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer standalone.Close(context.Background())
	provisioned := provisionPhase2Tenant(t, standalone, "tenant-phase2")

	exported, err := standalone.ExportTenant(ctx, provisioned.Tenant.TenantKey, ExportOptions{Compression: core.ArtifactCompressionNone}, "export-1")
	if err != nil {
		t.Fatalf("export: %v", err)
	}
	if exported.Artifact.State != core.ArtifactStateAvailable || exported.Operation.State != core.LifecycleOperationCompleted {
		t.Fatalf("export incomplete: %+v %+v", exported.Artifact, exported.Operation)
	}
	grant, err := standalone.CreateDownloadGrant(ctx, exported.Artifact.ArtifactId, DownloadGrantOptions{RequesterRef: "tester", MaxDownloads: 1}, "grant-1")
	if err != nil {
		t.Fatalf("create grant: %v", err)
	}
	manifest, stream, err := standalone.OpenArtifactDownload(ctx, grant.GrantId)
	if err != nil {
		t.Fatalf("open download: %v", err)
	}
	if manifest.ArtifactId != exported.Artifact.ArtifactId {
		t.Fatalf("download artifact mismatch")
	}
	_, _ = io.Copy(io.Discard, stream)
	_ = stream.Close()
	if _, _, err := standalone.OpenArtifactDownload(ctx, grant.GrantId); !core.IsCode(err, core.ErrorCodeArtifactAccessDenied) {
		t.Fatalf("exhausted grant error=%v", err)
	}

	archived, err := standalone.ArchiveTenant(ctx, provisioned.Tenant.TenantKey, ArchiveOptions{Compression: core.ArtifactCompressionNone, PrimaryPolicy: "retain-primary"}, "archive-1")
	if err != nil {
		t.Fatalf("archive: %v", err)
	}
	if archived.Tenant.State != core.TenantArchived || archived.Artifact.State != core.ArtifactStateAvailable {
		t.Fatalf("archive incomplete: %+v %+v", archived.Tenant, archived.Artifact)
	}
	if _, err := standalone.OpenTenantDatabase(ctx, provisioned.Tenant.TenantKey); !core.IsCode(err, core.ErrorCodeTenantArchived) {
		t.Fatalf("archived open error=%v", err)
	}

	restored, err := standalone.RestoreArtifact(ctx, RestoreOptions{ArtifactID: archived.Artifact.ArtifactId, Kind: core.RestoreKindArchiveRestore, TargetTenantKey: &provisioned.Tenant.TenantKey}, "restore-1")
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	if restored.Tenant == nil || restored.Tenant.State != core.TenantActive {
		t.Fatalf("restore inactive: %+v", restored)
	}
	db, err := standalone.OpenTenantDatabase(ctx, provisioned.Tenant.TenantKey)
	if err != nil {
		t.Fatalf("open restored: %v", err)
	}
	defer db.Close()
}

func TestPhase2ExportImportReconcilesSchemaBeforeActivation(t *testing.T) {
	ctx := context.Background()
	standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer standalone.Close(context.Background())
	provisioned, err := standalone.ProvisionTenant(ctx, ProvisionRequest{TenantID: "tenant-export-source", TargetSchemaVersion: 1, IdempotencyKey: "provision-export-source"})
	if err != nil {
		t.Fatal(err)
	}
	exported, err := standalone.ExportTenant(ctx, provisioned.Tenant.TenantKey, ExportOptions{Compression: core.ArtifactCompressionNone}, "export-schema-restore")
	if err != nil {
		t.Fatal(err)
	}
	restored, err := standalone.RestoreArtifact(ctx, RestoreOptions{
		ArtifactID: exported.Artifact.ArtifactId, Kind: core.RestoreKindExportImport, TenantID: "tenant-export-copy",
		TargetSchemaVersion: 1, MinimumToleratedVersion: 0, DesiredSchemaSQL: `CREATE TABLE restored_schema(id INTEGER PRIMARY KEY, value TEXT);`,
	}, "restore-schema-copy")
	if err != nil {
		t.Fatalf("schema restore: %v", err)
	}
	if restored.Tenant == nil || restored.Tenant.State != core.TenantActive {
		t.Fatalf("restore not active: %+v", restored)
	}
	unit, err := standalone.Store.GetSchemaUnit(ctx, *restored.Tenant.SchemaUnitId)
	if err != nil {
		t.Fatal(err)
	}
	if unit.State != core.SchemaUnitCurrent || unit.AppliedSchemaVersion == nil || *unit.AppliedSchemaVersion != 1 {
		t.Fatalf("schema unit not reconciled before activation: %+v", unit)
	}
	db, err := standalone.OpenTenantDatabase(ctx, restored.Tenant.TenantKey)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(ctx, `INSERT INTO restored_schema(value) VALUES('ready')`); err != nil {
		t.Fatalf("restored schema is not usable: %v", err)
	}
}

func TestPhase2SameOwnerRestoreFromBackupArtifact(t *testing.T) {
	ctx := context.Background()
	standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer standalone.Close(context.Background())
	provisioned := provisionPhase2Tenant(t, standalone, "tenant-owner-restore")
	backup, err := standalone.BackupTenant(ctx, provisioned.Tenant.TenantKey, BackupTenantOptions{Compression: core.ArtifactCompressionNone})
	if err != nil {
		t.Fatalf("backup artifact: %v", err)
	}
	if backup.Artifact.Purpose != core.ArtifactPurposeBackup {
		t.Fatalf("wrong artifact purpose: %+v", backup.Artifact)
	}
	restored, err := standalone.RestoreArtifact(ctx, RestoreOptions{ArtifactID: backup.Artifact.ArtifactId, Kind: core.RestoreKindSameOwnerRepair, TargetTenantKey: &provisioned.Tenant.TenantKey}, "same-owner-restore")
	if err != nil {
		t.Fatalf("same-owner restore: %v", err)
	}
	if restored.Tenant == nil || restored.Tenant.State != core.TenantActive || restored.Database != *provisioned.Tenant.DatabaseId {
		t.Fatalf("same-owner restore incorrect: %+v", restored)
	}
	db, err := standalone.OpenTenantDatabase(ctx, provisioned.Tenant.TenantKey)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
}

func TestPhase2DownloadGrantCompletesOnlyAfterAuthenticatedEOF(t *testing.T) {
	ctx := context.Background()
	standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer standalone.Close(context.Background())
	provisioned := provisionPhase2Tenant(t, standalone, "tenant-download-eof")
	exported, err := standalone.ExportTenant(ctx, provisioned.Tenant.TenantKey, ExportOptions{Compression: core.ArtifactCompressionNone}, "export-download-eof")
	if err != nil {
		t.Fatal(err)
	}
	grant, err := standalone.CreateDownloadGrant(ctx, exported.Artifact.ArtifactId, DownloadGrantOptions{RequesterRef: "tester", MaxDownloads: 1}, "grant-download-eof")
	if err != nil {
		t.Fatal(err)
	}
	_, stream, err := standalone.OpenArtifactDownload(ctx, grant.GrantId)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 7)
	if _, err := stream.Read(buf); err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	partial, err := standalone.Store.GetDownloadGrant(ctx, grant.GrantId)
	if err != nil {
		t.Fatal(err)
	}
	if partial.DownloadCount != 0 || partial.State != core.DownloadGrantActive {
		t.Fatalf("abandoned partial download consumed grant: %+v", partial)
	}
	_, stream, err = standalone.OpenArtifactDownload(ctx, grant.GrantId)
	if err != nil {
		t.Fatalf("active grant reopen after partial close: %v", err)
	}
	if _, err := io.Copy(io.Discard, stream); err != nil {
		t.Fatalf("authenticated download EOF: %v", err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	completed, err := standalone.Store.GetDownloadGrant(ctx, grant.GrantId)
	if err != nil {
		t.Fatal(err)
	}
	if completed.DownloadCount != 1 || completed.State != core.DownloadGrantExhausted {
		t.Fatalf("successful download did not complete exactly once: %+v", completed)
	}
}
