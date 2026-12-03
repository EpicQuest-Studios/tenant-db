package controlplane

import (
	"archive/tar"
	"context"
	"database/sql"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
)

func TestPhase2QueryLogicalExportIsolation(t *testing.T) {
	ctx := context.Background()
	standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer standalone.Close(context.Background())
	ids := make([]core.TenantId, 0, 2)
	byPhysical := make(map[uint32]core.TenantId)
	for i := 0; len(ids) < 2 && i < 500; i++ {
		candidate := core.TenantId("query-candidate-" + string(rune('a'+i)))
		shard, err := core.ComputeVirtualShard(candidate, 1024)
		if err != nil {
			t.Fatal(err)
		}
		physical := shard / 4
		if other, exists := byPhysical[physical]; exists {
			ids = append(ids, other, candidate)
			break
		}
		byPhysical[physical] = candidate
	}
	if len(ids) != 2 {
		t.Fatal("could not find two tenants in one physical query shard")
	}
	first, err := standalone.ProvisionQueryTenant(ctx, QueryProvisionRequest{TenantID: ids[0], GroupSize: 4})
	if err != nil {
		t.Fatalf("provision query a: %v", err)
	}
	second, err := standalone.ProvisionQueryTenant(ctx, QueryProvisionRequest{TenantID: ids[1], GroupSize: 4})
	if err != nil {
		t.Fatalf("provision query b: %v", err)
	}
	if first.SharedDatabase != second.SharedDatabase {
		t.Fatalf("test tenants must share physical shard: %s %s", first.SharedDatabase, second.SharedDatabase)
	}
	db, err := standalone.openQueryTenantDatabase(ctx, &first.Tenant, sqlite.LeaseOperation)
	if err != nil {
		t.Fatalf("open shared query shard: %v", err)
	}
	if _, err := db.Exec(ctx, `CREATE TABLE notes(tenant_key TEXT NOT NULL, id INTEGER PRIMARY KEY, body TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO notes(tenant_key,body) VALUES(?,?),(?,?)`, string(first.Tenant.TenantKey), "first-only", string(second.Tenant.TenantKey), "second-secret"); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	inventory := core.TenantDataInventory{InventoryVersion: "v1", Tables: []core.TenantDataInventoryTable{{Table: "notes", TenantKeyColumn: "tenant_key", Ownership: core.InventoryOwnershipTenant, IncludeInTenantExport: true, ExportOrder: 1, EraseOrder: 1}}}
	exported, err := standalone.ExportTenant(ctx, first.Tenant.TenantKey, ExportOptions{Compression: core.ArtifactCompressionNone, Inventory: &inventory}, "query-export-1")
	if err != nil {
		t.Fatalf("query export: %v", err)
	}
	artifact, err := standalone.Store.GetArtifactRecord(ctx, exported.Artifact.ArtifactId)
	if err != nil {
		t.Fatal(err)
	}
	_, stream, err := standalone.Artifacts.GetArtifact(ctx, artifact.Locator)
	if err != nil {
		t.Fatal(err)
	}
	payload := filepath.Join(t.TempDir(), "payload.tar")
	out, err := os.Create(payload)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := core.ReadEnvelope(ctx, stream, out, core.EnvelopeReadOptions{}); err != nil {
		t.Fatalf("read export envelope: %v", err)
	}
	_ = out.Close()
	_ = stream.Close()
	payloadFile, err := os.Open(payload)
	if err != nil {
		t.Fatal(err)
	}
	defer payloadFile.Close()
	tarReader := tar.NewReader(payloadFile)
	var tableCSV, manifest string
	for {
		header, err := tarReader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		contents, err := io.ReadAll(tarReader)
		if err != nil {
			t.Fatal(err)
		}
		if strings.HasPrefix(header.Name, "tables/") {
			tableCSV = string(contents)
		}
		if header.Name == "manifest.json" {
			manifest = string(contents)
		}
	}
	if manifest == "" || !strings.Contains(manifest, "tdbtar1") {
		t.Fatalf("missing logical tar manifest: %q", manifest)
	}
	if !strings.Contains(tableCSV, "first-only") || strings.Contains(tableCSV, "second-secret") {
		t.Fatalf("logical export isolation violated: %q", tableCSV)
	}
	deleted, err := standalone.DeleteQueryTenantRows(ctx, first.Tenant.TenantKey, inventory)
	if err != nil {
		t.Fatalf("query row deletion: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("deleted %d rows", deleted)
	}
	sharedPath := first.Placement.StorageUri[len("file://"):]
	sharedSQL, err := sql.Open("sqlite", sharedPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sharedSQL.Close()
	var count int
	if err := sharedSQL.QueryRow(`SELECT COUNT(*) FROM notes`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("other tenant row was deleted: count=%d", count)
	}
}

func TestPhase2QueryProvisionAppliesDesiredSharedSchema(t *testing.T) {
	ctx := context.Background()
	standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer standalone.Close(context.Background())
	provisioned, err := standalone.ProvisionQueryTenant(ctx, QueryProvisionRequest{
		TenantID: "query-schema-tenant", GroupSize: 4, DesiredSchemaSQL: "CREATE TABLE app_items(tenant_key TEXT NOT NULL, value TEXT);",
		TargetSchemaVersion: 3, MinimumToleratedVersion: 2,
	})
	if err != nil {
		t.Fatalf("query schema provision: %v", err)
	}
	db, err := standalone.openQueryTenantDatabase(ctx, &provisioned.Tenant, sqlite.LeaseOperation)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var count int
	if err := db.Query(ctx, "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='app_items'", nil, func(rows *sqlite.Rows) error {
		if rows.Next() {
			return rows.Scan(&count)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("desired schema was not applied")
	}
}

func TestQueryErasureCopyPropagationIsHonest(t *testing.T) {
	now := time.Now().UTC()
	initial := initialCopyPropagation(now)
	for _, class := range []core.CopyClass{
		core.CopyClassPrimary, core.CopyClassQuarantine, core.CopyClassTransferArtifact,
		core.CopyClassBackupArtifact, core.CopyClassArchiveArtifact, core.CopyClassExportArtifact,
		core.CopyClassDownloadCache, core.CopyClassReplica, core.CopyClassObjectVersion,
		core.CopyClassControlPlane, core.CopyClassControlPlaneBackup, core.CopyClassLogTrace, core.CopyClassDeliveredCopy,
	} {
		if _, ok := initial[string(class)]; !ok {
			t.Fatalf("copy propagation omits mandated class %s", class)
		}
	}
	final := finalCopyPropagation(initial, core.IsolationSQLiteQuery, core.ErasureScopeTenant, now, []core.ArtifactRecord{{Purpose: core.ArtifactPurposeExport}}, false, nil)
	primary := final[string(core.CopyClassPrimary)].(map[string]any)
	if primary["state"] == string(core.CopyPropagationCompleted) {
		t.Fatalf("shared-file query primary bit-erasure falsely completed: %#v", primary)
	}
	if primary["state"] != string(core.CopyPropagationBlocked) {
		t.Fatalf("shared-file query primary propagation state=%v", primary["state"])
	}
	exportArtifact := final[string(core.CopyClassExportArtifact)].(map[string]any)
	if exportArtifact["state"] != string(core.CopyPropagationCompleted) {
		t.Fatalf("purged export artifact propagation state=%v", exportArtifact["state"])
	}
}
