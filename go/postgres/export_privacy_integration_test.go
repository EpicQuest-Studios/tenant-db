package postgres

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func TestQueryExportRestoreMatrixAndPrivacyErasure(t *testing.T) {
	cluster := openTestCluster(t, core.IsolationPostgresQuery)
	reconcileSharedQuerySchema(t, cluster)
	inventory := queryTestInventory()
	tenant := provisionQueryTenant(t, cluster, "export-tenant")
	ctx := context.Background()
	if err := cluster.Runtime().Transaction(ctx, TenantReference{TenantKey: tenant.TenantKey}, TenantTxOptions{}, func(tx *Tx) error {
		for _, row := range []struct {
			id            int64
			body, subject string
		}{{1, "alpha,quoted", "subject-a"}, {2, "unicode-✓", "subject-b"}} {
			if _, err := tx.Exec(ctx, `INSERT INTO tenant_entries(tenant_id,id,body,subject_ref) VALUES($1,$2,$3,$4)`, string(tenant.TenantKey), row.id, row.body, row.subject); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var artifact bytes.Buffer
	exported, err := cluster.ControlPlane().ExportQueryTenant(ctx, tenant.TenantKey, &artifact, QueryExportOptions{Inventory: inventory})
	if err != nil {
		t.Fatalf("export query tenant: %v", err)
	}
	if exported.RowCount != 2 || len(exported.Bundle.Tables) != 1 || exported.Bundle.Tables[0].RowCount != 2 || exported.Bundle.SnapshotID == "" {
		t.Fatalf("bad export evidence: %+v", exported)
	}
	if artifact.Len() == 0 {
		t.Fatal("artifact is empty")
	}
	// Import-as-new creates a new tenant incarnation rather than reusing erased identity.
	copyBytes := append([]byte(nil), artifact.Bytes()...)
	restored, err := cluster.ControlPlane().RestoreQueryTenant(ctx, bytes.NewReader(copyBytes), QueryRestoreOptions{Policy: RestoreImportAsNewTenant, Inventory: inventory, TargetTenantID: "restored-tenant"})
	if err != nil {
		t.Fatalf("import-as-new restore: %v", err)
	}
	if restored.TargetTenantKey == tenant.TenantKey || restored.RowsRestored != 2 {
		t.Fatalf("bad restore result: %+v", restored)
	}
	if err := cluster.Runtime().Transaction(ctx, TenantReference{TenantKey: restored.TargetTenantKey}, TenantTxOptions{ReadOnly: true}, func(tx *Tx) error {
		var n int64
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM tenant_entries`, nil, &n); err != nil {
			return err
		}
		if n != 2 {
			return errors.New("restored rows are missing")
		}
		return nil
	}); err != nil {
		t.Fatalf("restored tenant visibility: %v", err)
	}
	// fail-on-existing is explicit and does not overwrite rows.
	copy2 := append([]byte(nil), artifact.Bytes()...)
	if _, err := cluster.ControlPlane().RestoreQueryTenant(ctx, bytes.NewReader(copy2), QueryRestoreOptions{Policy: RestoreFailOnExisting, Inventory: inventory}); !core.IsCode(err, core.ErrorCodeTenantStateConflict) {
		t.Fatalf("fail-on-existing restore did not fail closed: %v", err)
	}
	// Inventory-driven erasure checkpoints, residual validation, tombstone and audit evidence.
	erased, err := cluster.ControlPlane().EraseTenant(ctx, ErasureOptions{TenantKey: tenant.TenantKey, Inventory: inventory, SuppressionRequiredUntil: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatalf("tenant erasure: %v", err)
	}
	if erased.RowsDeleted != 2 || erased.EvidenceHash == "" || erased.Receipt.Validate() != nil {
		t.Fatalf("bad erasure result: %+v", erased)
	}
	var checkpoints, tombstones, audits int
	if err := cluster.control.pool.QueryRow(ctx, `SELECT count(*) FROM tenantdb_control.erasure_checkpoint WHERE erasure_id=$1::uuid`, erased.ErasureID).Scan(&checkpoints); err != nil {
		t.Fatal(err)
	}
	if err := cluster.control.pool.QueryRow(ctx, `SELECT count(*) FROM tenantdb_control.privacy_tombstone WHERE erasure_id=$1::uuid`, erased.ErasureID).Scan(&tombstones); err != nil {
		t.Fatal(err)
	}
	if err := cluster.control.pool.QueryRow(ctx, `SELECT count(*) FROM tenantdb_control.control_audit_event WHERE event_id=$1`, erased.ErasureID).Scan(&audits); err != nil {
		t.Fatal(err)
	}
	if checkpoints != 1 || tombstones != 1 || audits != 1 {
		t.Fatalf("checkpoint/tombstone/audit counts %d/%d/%d", checkpoints, tombstones, audits)
	}
	// Original incarnation is suppressed even though bytes remain in a backup artifact.
	copy3 := append([]byte(nil), artifact.Bytes()...)
	if _, err := cluster.ControlPlane().RestoreQueryTenant(ctx, bytes.NewReader(copy3), QueryRestoreOptions{Policy: RestoreReplaceAfterQuiescence, Inventory: inventory}); !core.IsCode(err, core.ErrorCodeRestoreAfterErasure) {
		t.Fatalf("erasure suppression did not block backup restore: %v", err)
	}
	// Data-subject erasure requires explicit application inventory hooks and stores only pseudonymous hashes.
	subject, err := cluster.ControlPlane().EraseDataSubject(ctx, DataSubjectErasureOptions{TenantKey: restored.TargetTenantKey, DataSubjectRef: "subject-a", Inventory: inventory, Rules: []DataSubjectErasureRule{{Table: "tenant_entries", SubjectColumn: "subject_ref"}}})
	if err != nil {
		t.Fatalf("data-subject erasure: %v", err)
	}
	if subject.RowsDeleted != 1 || subject.EvidenceHash == "" {
		t.Fatalf("bad data-subject result: %+v", subject)
	}
	if _, err := cluster.ControlPlane().EraseDataSubject(ctx, DataSubjectErasureOptions{TenantKey: restored.TargetTenantKey, DataSubjectRef: "x", Inventory: inventory}); !core.IsCode(err, core.ErrorCodePrivacyInventoryMissing) {
		t.Fatalf("missing inventory hooks did not fail closed: %v", err)
	}
	if redacted := RedactAuditText("select * where tenant_id='raw'\nsecret"); strings.Contains(redacted, "\n") || len(redacted) > 160 {
		t.Fatalf("bad redaction %q", redacted)
	}
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
