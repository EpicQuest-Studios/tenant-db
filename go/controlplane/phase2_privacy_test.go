package controlplane

import (
	"bytes"
	"context"
	"database/sql"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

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

func TestDataSubjectErasureTombstoneUsesArtifactRequestedAtCutoff(t *testing.T) {
	ctx := context.Background()
	standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer standalone.Close(context.Background())
	tenantKey, err := core.NewTenantKey()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	record := core.ErasureRecord{
		ErasureId: core.ErasureId(core.MustNewUUIDv7()), TenantKey: &tenantKey, DataSubjectRef: ptr("subject-a"),
		Scope: core.ErasureScopeDataSubject, State: core.ErasureCompleted, RequestedAt: now, DueAt: now,
		CopyPropagation: initialCopyPropagation(now), SuppressionRequiredUntil: now.Add(24 * time.Hour), RecordVersion: 1,
	}
	if _, err := standalone.Store.PutErasureRecord(ctx, record, "subject-tombstone-cutoff"); err != nil {
		t.Fatal(err)
	}
	if err := standalone.checkErasureSuppression(ctx, tenantKey, now.Add(-time.Millisecond)); !core.IsCode(err, core.ErrorCodeRestoreAfterErasure) {
		t.Fatalf("pre-erasure artifact suppression error=%v", err)
	}
	if err := standalone.checkErasureSuppression(ctx, tenantKey, now.Add(time.Millisecond)); err != nil {
		t.Fatalf("post-erasure artifact should pass the data-subject cutoff: %v", err)
	}
	expired, err := standalone.Store.GetErasureRecord(ctx, record.ErasureId)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := standalone.Store.CompareAndSwapErasure(ctx, record.ErasureId, expired.RecordVersion, core.Transition{Evidence: map[string]any{"suppressionRequiredUntil": now.Add(-time.Millisecond)}}); err != nil {
		t.Fatal(err)
	}
	if err := standalone.checkErasureSuppression(ctx, tenantKey, now.Add(-time.Millisecond)); err != nil {
		t.Fatalf("expired suppression should not block restore: %v", err)
	}
}

func readArtifactBytesForTest(t *testing.T, standalone *Standalone, artifact core.ArtifactRecord) []byte {
	t.Helper()
	_, stream, err := standalone.Artifacts.GetArtifact(context.Background(), artifact.Locator)
	if err != nil {
		t.Fatalf("open artifact bytes: %v", err)
	}
	defer stream.Close()
	data, err := io.ReadAll(stream)
	if err != nil {
		t.Fatalf("read artifact bytes: %v", err)
	}
	return data
}

func TestTenantErasureDanglingArtifactLegalHoldFailsClosed(t *testing.T) {
	for _, tc := range []struct {
		name    string
		corrupt bool
	}{
		{name: "missing"},
		{name: "unreadable", corrupt: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			root := t.TempDir()
			standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: root})
			if err != nil {
				t.Fatal(err)
			}
			defer standalone.Close(context.Background())
			provisioned := provisionPhase2Tenant(t, standalone, core.TenantId("tenant-dangling-hold-"+tc.name))
			exported, err := standalone.ExportTenant(ctx, provisioned.Tenant.TenantKey, ExportOptions{Compression: core.ArtifactCompressionNone}, "export-dangling-hold")
			if err != nil {
				t.Fatalf("export before erasure: %v", err)
			}
			bytesBefore := readArtifactBytesForTest(t, standalone, exported.Artifact)
			legalHoldID := "dangling-hold-" + tc.name
			if tc.corrupt {
				now := time.Now().UTC().Truncate(time.Millisecond)
				if _, err := standalone.Store.PutLegalHold(ctx, core.LegalHold{
					LegalHoldId: legalHoldID, Scope: "artifact", AuthorityRef: "authority/test", Reason: "corrupt-row",
					CreatedAt: now, ExpiresAt: now.Add(time.Hour), State: core.LegalHoldActive, RecordVersion: 1,
				}); err != nil {
					t.Fatalf("put legal hold before corruption: %v", err)
				}
				registry, err := sql.Open("sqlite", filepath.Join(root, "controlplane", "registry.db"))
				if err != nil {
					t.Fatalf("open registry for corruption injection: %v", err)
				}
				result, err := registry.Exec(`UPDATE legal_holds SET record_json = ? WHERE record_key = ?`, `{"legalHoldId":`, legalHoldID)
				closeErr := registry.Close()
				if err != nil {
					t.Fatalf("corrupt legal hold row: %v", err)
				}
				if closeErr != nil {
					t.Fatalf("close corruption injection registry: %v", closeErr)
				}
				if affected, err := result.RowsAffected(); err != nil || affected != 1 {
					t.Fatalf("corruption injection affected rows=%d err=%v", affected, err)
				}
			}
			artifact, err := standalone.Store.GetArtifactRecord(ctx, exported.Artifact.ArtifactId)
			if err != nil {
				t.Fatal(err)
			}
			artifact, err = standalone.Store.CompareAndSwapArtifact(ctx, artifact.ArtifactId, artifact.RecordVersion, core.Transition{Evidence: map[string]any{"legalHoldId": legalHoldID}})
			if err != nil {
				t.Fatalf("attach dangling legal hold: %v", err)
			}
			if artifact.LegalHoldId == nil || *artifact.LegalHoldId != legalHoldID {
				t.Fatalf("dangling legal hold was not cataloged: %+v", artifact)
			}

			result, err := standalone.RequestErasure(ctx, provisioned.Tenant.TenantKey, ErasureOptions{Scope: core.ErasureScopeTenant}, "erase-dangling-hold")
			if err != nil {
				t.Fatalf("tenant erasure with dangling legal hold: %v", err)
			}
			if result.Erasure.State == core.ErasureCompleted {
				t.Fatalf("dangling legal hold erasure reported completed: %+v", result.Erasure)
			}
			if result.Erasure.State != core.ErasureBlocked {
				t.Fatalf("dangling legal hold erasure state=%s, want blocked: %+v", result.Erasure.State, result.Erasure)
			}
			for _, class := range []core.CopyClass{core.CopyClassExportArtifact, core.CopyClassObjectVersion} {
				entry, ok := result.Erasure.CopyPropagation[string(class)].(map[string]any)
				if !ok {
					t.Fatalf("%s propagation entry missing or malformed: %#v", class, result.Erasure.CopyPropagation[string(class)])
				}
				if entry["state"] != string(core.CopyPropagationRetentionException) || entry["evidenceRef"] != "legal-hold:"+legalHoldID {
					t.Fatalf("%s propagation did not fail closed as a legal-hold retention exception: %#v", class, entry)
				}
				if expiresAt, _ := entry["retentionExceptionExpiresAt"].(string); expiresAt == "" {
					t.Fatalf("%s retention exception lacks the required absolute expiry: %#v", class, entry)
				}
			}
			after, err := standalone.Store.GetArtifactRecord(ctx, exported.Artifact.ArtifactId)
			if err != nil {
				t.Fatal(err)
			}
			if after.State != core.ArtifactStateAvailable || after.PurgedAt != nil || after.LegalHoldId == nil || *after.LegalHoldId != legalHoldID {
				t.Fatalf("artifact catalog state was not preserved under dangling legal hold: %+v", after)
			}
			if bytesAfter := readArtifactBytesForTest(t, standalone, *after); !bytes.Equal(bytesBefore, bytesAfter) {
				t.Fatal("artifact bytes changed under dangling legal hold")
			}
		})
	}
}

func TestTenantErasureCanQuarantineTimeBoundEvidence(t *testing.T) {
	ctx := context.Background()
	standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer standalone.Close(context.Background())
	provisioned := provisionPhase2Tenant(t, standalone, "tenant-erasure-quarantine")
	result, err := standalone.RequestErasure(ctx, provisioned.Tenant.TenantKey, ErasureOptions{Scope: core.ErasureScopeTenant, QuarantineEvidence: true}, "erase-quarantined")
	if err != nil {
		t.Fatalf("quarantine-evidence erasure: %v", err)
	}
	if _, err := os.Stat(provisioned.Path); !os.IsNotExist(err) {
		t.Fatalf("canonical database still exists: %v", err)
	}
	quarantineRoot := filepath.Join(standalone.cfg.StorageRoot, "sqlite", "quarantine", string(*provisioned.Tenant.DatabaseId))
	entries, err := os.ReadDir(quarantineRoot)
	if err != nil || len(entries) == 0 {
		t.Fatalf("quarantined evidence file-set missing: entries=%v err=%v", entries, err)
	}
	quarantine := result.Erasure.CopyPropagation[string(core.CopyClassQuarantine)].(map[string]any)
	if quarantine["state"] != string(core.CopyPropagationRetentionException) || quarantine["retentionExceptionExpiresAt"] == "" || quarantine["evidenceRef"] != "operator-requested-quarantine-evidence" {
		t.Fatalf("quarantine evidence propagation incorrect: %#v", quarantine)
	}
	objectVersion := result.Erasure.CopyPropagation[string(core.CopyClassObjectVersion)].(map[string]any)
	if objectVersion["state"] != string(core.CopyPropagationNotApplicable) {
		t.Fatalf("local filesystem deletion falsely claims object-version erasure: %#v", objectVersion)
	}
	if result.Erasure.State != core.ErasureCompleted {
		t.Fatalf("explicitly time-bound retained evidence should match the TypeScript completed terminal state: %+v", result.Erasure)
	}
}
