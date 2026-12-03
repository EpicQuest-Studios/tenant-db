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
	retainUntil := time.Now().UTC().Add(time.Hour)
	exported, err := cluster.ControlPlane().ExportQueryTenant(ctx, tenant.TenantKey, &artifact, QueryExportOptions{Inventory: inventory, RetentionClass: "test-retention", RetainUntil: &retainUntil})
	if err != nil {
		t.Fatalf("export query tenant: %v", err)
	}
	if exported.RowCount != 2 || len(exported.Bundle.Tables) != 1 || exported.Bundle.Tables[0].RowCount != 2 || exported.Bundle.SnapshotID == "" {
		t.Fatalf("bad export evidence: %+v", exported)
	}
	if artifact.Len() == 0 {
		t.Fatal("artifact is empty")
	}
	var exportCataloged, exportAudits int
	if err := cluster.control.pool.QueryRow(ctx, `SELECT count(*) FROM tenantdb_control.artifact_catalog WHERE artifact_id=$1 AND purpose='export'`, string(exported.Manifest.ArtifactId)).Scan(&exportCataloged); err != nil {
		t.Fatal(err)
	}
	if err := cluster.control.pool.QueryRow(ctx, `SELECT count(*) FROM tenantdb_control.control_audit_event WHERE artifact_id=$1 AND event_type='postgres.export.copy-bundle'`, string(exported.Manifest.ArtifactId)).Scan(&exportAudits); err != nil {
		t.Fatal(err)
	}
	if exportCataloged != 1 || exportAudits != 1 {
		t.Fatalf("query export catalog/audit counts %d/%d", exportCataloged, exportAudits)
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
	if restored.Kind != core.RestoreKindExportImport || restored.TargetTenantState != core.TenantActive {
		t.Fatalf("legacy restore kind/state were not normalized: %+v", restored)
	}
	suspendedCopy := append([]byte(nil), artifact.Bytes()...)
	suspendedRestore, err := cluster.ControlPlane().RestoreQueryTenant(ctx, bytes.NewReader(suspendedCopy), QueryRestoreOptions{Policy: RestoreImportAsNewTenant, Kind: core.RestoreKindExportImport, TargetTenantState: core.TenantSuspended, Inventory: inventory, TargetTenantID: "restored-suspended-tenant"})
	if err != nil {
		t.Fatalf("suspended export-import restore: %v", err)
	}
	if suspendedRestore.TargetTenantState != core.TenantSuspended {
		t.Fatalf("suspended restore result state %q", suspendedRestore.TargetTenantState)
	}
	var publishedState string
	if err := cluster.control.pool.QueryRow(ctx, `SELECT state FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid`, string(suspendedRestore.TargetTenantKey)).Scan(&publishedState); err != nil {
		t.Fatal(err)
	}
	if publishedState != string(core.TenantSuspended) {
		t.Fatalf("restore published lifecycle state %q", publishedState)
	}
	invalidCopy := append([]byte(nil), artifact.Bytes()...)
	if _, err := cluster.ControlPlane().RestoreQueryTenant(ctx, bytes.NewReader(invalidCopy), QueryRestoreOptions{Policy: RestoreImportAsNewTenant, Kind: core.RestoreKindExportImport, TargetTenantState: core.TenantArchived, Inventory: inventory, TargetTenantID: "invalid-archived-import"}); !core.IsCode(err, core.ErrorCodeTenantStateConflict) {
		t.Fatalf("archived export-import was not rejected: %v", err)
	}
	if _, err := cluster.ControlPlane().RestoreQueryTenant(ctx, bytes.NewReader(append([]byte(nil), artifact.Bytes()...)), QueryRestoreOptions{Policy: RestoreReplaceAfterQuiescence, Kind: core.RestoreKindSameOwnerRepair, TargetTenantState: core.TenantArchived, Inventory: inventory}); !core.IsCode(err, core.ErrorCodeTenantStateConflict) {
		t.Fatalf("archived same-owner repair was not rejected: %v", err)
	}
	restoreTest, err := cluster.ControlPlane().RestoreQueryTenant(ctx, bytes.NewReader(append([]byte(nil), artifact.Bytes()...)), QueryRestoreOptions{Policy: RestoreImportAsNewTenant, Kind: core.RestoreKindRestoreTest, Inventory: inventory, TargetTenantID: "restore-test-tenant"})
	if err != nil {
		t.Fatalf("restore-test archived restore: %v", err)
	}
	if restoreTest.TargetTenantState != core.TenantArchived {
		t.Fatalf("restore-test publication state %q", restoreTest.TargetTenantState)
	}
	var restoreTestLifecycle string
	if err := cluster.control.pool.QueryRow(ctx, `SELECT state FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid`, string(restoreTest.TargetTenantKey)).Scan(&restoreTestLifecycle); err != nil {
		t.Fatal(err)
	}
	if restoreTestLifecycle != string(core.TenantArchived) {
		t.Fatalf("restore-test activated lifecycle state %q", restoreTestLifecycle)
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
	// A cataloged artifact without a receipt-verified purge or explicit time-bound
	// retention exception must prevent the terminal erased transition. Retrying the
	// same durable operation after recording the exception reuses checkpoints.
	erasureOperationID, err := core.NewUUIDv7()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cluster.control.pool.Exec(ctx, `UPDATE tenantdb_control.artifact_catalog SET retain_until=NULL WHERE tenant_key=$1::uuid`, string(tenant.TenantKey)); err != nil {
		t.Fatal(err)
	}
	if _, err := cluster.ControlPlane().EraseTenant(ctx, ErasureOptions{TenantKey: tenant.TenantKey, Inventory: inventory, SuppressionRequiredUntil: time.Now().Add(time.Hour), OperationID: erasureOperationID}); !core.IsCode(err, core.ErrorCodeTenantStateConflict) {
		t.Fatalf("unverified artifact propagation did not block erased transition: %v", err)
	}
	var blockedState string
	if err := cluster.control.pool.QueryRow(ctx, `SELECT state FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid`, string(tenant.TenantKey)).Scan(&blockedState); err != nil {
		t.Fatal(err)
	}
	if blockedState != string(core.TenantErasing) {
		t.Fatalf("blocked erasure changed lifecycle to %q", blockedState)
	}
	if _, err := cluster.control.pool.Exec(ctx, `UPDATE tenantdb_control.artifact_catalog SET retain_until=$2 WHERE tenant_key=$1::uuid`, string(tenant.TenantKey), retainUntil); err != nil {
		t.Fatal(err)
	}
	erased, err := cluster.ControlPlane().EraseTenant(ctx, ErasureOptions{TenantKey: tenant.TenantKey, Inventory: inventory, SuppressionRequiredUntil: time.Now().Add(time.Hour), OperationID: erasureOperationID})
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

func TestErasurePropagationSchedulerCompletion(t *testing.T) {
	cluster := openTestCluster(t, core.IsolationPostgresQuery)
	reconcileSharedQuerySchema(t, cluster)
	inventory := queryTestInventory()
	tenant := provisionQueryTenant(t, cluster, "erasure-scheduler-tenant")
	ctx := context.Background()
	var artifact bytes.Buffer
	if _, err := cluster.ControlPlane().ExportQueryTenant(ctx, tenant.TenantKey, &artifact, QueryExportOptions{Inventory: inventory}); err != nil {
		t.Fatalf("export scheduler tenant: %v", err)
	}
	erasureID, err := core.NewUUIDv7()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cluster.ControlPlane().EraseTenant(ctx, ErasureOptions{TenantKey: tenant.TenantKey, Inventory: inventory, OperationID: erasureID}); !core.IsCode(err, core.ErrorCodeTenantStateConflict) {
		t.Fatalf("remote artifact did not block initial erasure completion: %v", err)
	}
	firstPass, err := cluster.ControlPlane().ProcessErasureReceipts(ctx, erasureID)
	if err != nil {
		t.Fatalf("first propagation pass: %v", err)
	}
	if firstPass.Completed {
		t.Fatal("propagation pass completed before the export-artifact receipt")
	}
	if err := cluster.ControlPlane().RecordErasurePropagationReceipt(ctx, ErasurePropagationReceiptOptions{ErasureID: erasureID, TenantKey: tenant.TenantKey, CopyClass: core.CopyClassExportArtifact, State: core.CopyPropagationCompleted, EvidenceRef: "external-export-artifact-purge-verified"}); err != nil {
		t.Fatalf("record external artifact receipt: %v", err)
	}
	secondPass, err := cluster.ControlPlane().CompleteErasurePropagation(ctx, erasureID)
	if err != nil {
		t.Fatalf("second propagation pass: %v", err)
	}
	if !secondPass.Completed || secondPass.LifecycleState != core.TenantErased {
		t.Fatalf("propagation pass did not complete erasure: %+v", secondPass)
	}
	var lifecycle string
	if err := cluster.control.pool.QueryRow(ctx, `SELECT state FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid`, string(tenant.TenantKey)).Scan(&lifecycle); err != nil {
		t.Fatal(err)
	}
	if lifecycle != string(core.TenantErased) {
		t.Fatalf("final lifecycle %q", lifecycle)
	}
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
