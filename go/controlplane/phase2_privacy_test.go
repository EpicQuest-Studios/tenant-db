package controlplane

import (
	"bytes"
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func TestPhase2TenantErasurePropagatesAndSuppressesRestore(t *testing.T) {
	ctx := context.Background()
	standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer standalone.Close(context.Background())
	provisioned := provisionPhase2Tenant(t, standalone, "tenant-erasure")
	exported, err := standalone.ExportTenant(ctx, provisioned.Tenant.TenantKey, ExportOptions{Compression: core.ArtifactCompressionNone}, "export-erasure")
	if err != nil {
		t.Fatalf("export before erasure: %v", err)
	}
	artifactPath := ""
	if local, ok := standalone.Artifacts.(interface {
		LocatorForArtifact(core.ArtifactId) (core.ArtifactLocator, error)
	}); ok {
		locator, _ := local.LocatorForArtifact(exported.Artifact.ArtifactId)
		artifactPath = locator["path"].(string)
	}
	result, err := standalone.RequestErasure(ctx, provisioned.Tenant.TenantKey, ErasureOptions{Scope: core.ErasureScopeTenant}, "erase-1")
	if err != nil {
		t.Fatalf("tenant erasure: %v", err)
	}
	if result.Erasure.State != core.ErasureCompleted || result.Erasure.EvidenceHash == nil {
		t.Fatalf("erasure incomplete: %+v", result.Erasure)
	}
	tenant, err := standalone.Store.GetTenantByKey(ctx, provisioned.Tenant.TenantKey)
	if err != nil {
		t.Fatal(err)
	}
	if tenant.State != core.TenantErased || tenant.TenantId != nil {
		t.Fatalf("tenant tombstone not minimized: %+v", tenant)
	}
	if _, err := os.Stat(provisioned.Path); !os.IsNotExist(err) {
		t.Fatalf("primary database still exists: %v", err)
	}
	artifact, err := standalone.Store.GetArtifactRecord(ctx, exported.Artifact.ArtifactId)
	if err != nil {
		t.Fatal(err)
	}
	if artifact.State != core.ArtifactStatePurged {
		t.Fatalf("artifact not purged: %+v", artifact)
	}
	_ = artifactPath
	if _, err := standalone.RestoreArtifact(ctx, RestoreOptions{ArtifactID: exported.Artifact.ArtifactId, Kind: core.RestoreKindExportImport, TenantID: "restored-copy"}, "restore-erased"); !core.IsCode(err, core.ErrorCodeRestoreAfterErasure) {
		t.Fatalf("restore after erasure error=%v", err)
	}
}

func TestPhase2DataSubjectErasureDeletesRows(t *testing.T) {
	ctx := context.Background()
	standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer standalone.Close(context.Background())
	provisioned, err := standalone.ProvisionTenant(ctx, ProvisionRequest{TenantID: "tenant-subject", TargetSchemaVersion: 1, IdempotencyKey: "provision-subject"})
	if err != nil {
		t.Fatal(err)
	}
	db, err := standalone.OpenTenantDatabase(ctx, provisioned.Tenant.TenantKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `CREATE TABLE people(subject_id TEXT, body TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO people(subject_id,body) VALUES('subject-a','erase-me'),('subject-b','keep-me')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	inventory := core.TenantDataInventory{InventoryVersion: "v1", Tables: []core.TenantDataInventoryTable{{Table: "people", TenantKeyColumn: "subject_id", Ownership: core.InventoryOwnershipTenant, IncludeInTenantExport: true, ExportOrder: 1, EraseOrder: 1, PIIColumns: []string{"body"}}}}
	result, err := standalone.RequestErasure(ctx, provisioned.Tenant.TenantKey, ErasureOptions{Scope: core.ErasureScopeDataSubject, DataSubjectRef: "subject-a", Inventory: &inventory, SubjectColumns: map[string]string{"people": "subject_id"}}, "erase-subject")
	if err != nil {
		t.Fatalf("data-subject erasure: %v", err)
	}
	if result.Erasure.Scope != core.ErasureScopeDataSubject || result.Erasure.State != core.ErasureCompleted {
		t.Fatalf("data subject erasure incomplete: %+v", result.Erasure)
	}
	db, err = standalone.OpenTenantDatabase(ctx, provisioned.Tenant.TenantKey)
	if err != nil {
		t.Fatalf("tenant should remain active after subject erasure: %v", err)
	}
	var remaining []string
	// Use a direct sqlite connection for row evidence; the tenant database handle's
	// streaming Rows abstraction is intentionally exercised elsewhere.
	_ = db.Close()
	sqlDB, err := sql.Open("sqlite", provisioned.Path)
	if err != nil {
		t.Fatal(err)
	}
	defer sqlDB.Close()
	rows, err := sqlDB.Query(`SELECT body FROM people`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var body string
		if err := rows.Scan(&body); err != nil {
			t.Fatal(err)
		}
		remaining = append(remaining, body)
	}
	_ = rows.Close()
	if len(remaining) != 1 || remaining[0] != "keep-me" {
		t.Fatalf("data-subject rows incorrect: %#v", remaining)
	}
}

func TestPhase2DataSubjectExportContainsOnlySubjectRows(t *testing.T) {
	ctx := context.Background()
	standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer standalone.Close(context.Background())
	provisioned, err := standalone.ProvisionTenant(ctx, ProvisionRequest{TenantID: "tenant-subject-export", TargetSchemaVersion: 1, IdempotencyKey: "provision-subject-export"})
	if err != nil {
		t.Fatal(err)
	}
	db, err := standalone.OpenTenantDatabase(ctx, provisioned.Tenant.TenantKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `CREATE TABLE people(subject_id TEXT, body TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO people(subject_id,body) VALUES('subject-a','a-body'),('subject-b','b-secret')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	inventory := core.TenantDataInventory{InventoryVersion: "v1", Tables: []core.TenantDataInventoryTable{{Table: "people", TenantKeyColumn: "subject_id", Ownership: core.InventoryOwnershipTenant, IncludeInTenantExport: true, ExportOrder: 1, EraseOrder: 1, PIIColumns: []string{"body"}}}}
	exported, err := standalone.ExportTenant(ctx, provisioned.Tenant.TenantKey, ExportOptions{Compression: core.ArtifactCompressionNone, DataSubjectRef: "subject-a", Inventory: &inventory, SubjectColumns: map[string]string{"people": "subject_id"}}, "subject-export")
	if err != nil {
		t.Fatalf("subject export: %v", err)
	}
	artifact, err := standalone.Store.GetArtifactRecord(ctx, exported.Artifact.ArtifactId)
	if err != nil {
		t.Fatal(err)
	}
	_, stream, err := standalone.Artifacts.GetArtifact(ctx, artifact.Locator)
	if err != nil {
		t.Fatal(err)
	}
	payload := filepath.Join(t.TempDir(), "subject.db")
	out, err := os.Create(payload)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := core.ReadEnvelope(ctx, stream, out, core.EnvelopeReadOptions{}); err != nil {
		t.Fatal(err)
	}
	_ = out.Close()
	_ = stream.Close()
	payloadBytes, err := os.ReadFile(payload)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(payloadBytes, []byte("b-secret")) {
		t.Fatal("data-subject export artifact retains deleted subject bytes")
	}
	sqlDB, err := sql.Open("sqlite", payload)
	if err != nil {
		t.Fatal(err)
	}
	defer sqlDB.Close()
	rows, err := sqlDB.Query(`SELECT body FROM people`)
	if err != nil {
		t.Fatal(err)
	}
	bodies := []string{}
	for rows.Next() {
		var body string
		if err := rows.Scan(&body); err != nil {
			t.Fatal(err)
		}
		bodies = append(bodies, body)
	}
	_ = rows.Close()
	if len(bodies) != 1 || bodies[0] != "a-body" {
		t.Fatalf("subject export isolation violated: %#v", bodies)
	}
}
