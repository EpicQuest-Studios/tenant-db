package controlplane

import (
	"context"
	"os"
	"testing"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func TestStandaloneProvisionOpenDeleteLifecycle(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: root})
	if err != nil {
		t.Fatalf("open standalone: %v", err)
	}
	defer standalone.Close(context.Background())
	provisioned, err := standalone.ProvisionTenant(ctx, ProvisionRequest{
		TenantID: "tenant-a", TargetSchemaVersion: 1, IdempotencyKey: "provision-a", Reason: "test",
	})
	if err != nil {
		t.Fatalf("provision: %v", err)
	}
	if provisioned.Tenant.State != core.TenantActive || provisioned.Placement.State != core.PlacementActive {
		t.Fatalf("not activated: %+v %+v", provisioned.Tenant, provisioned.Placement)
	}
	if provisioned.Operation.State != core.LifecycleOperationCompleted || provisioned.Operation.CompletedAt == nil {
		t.Fatalf("provision operation not terminal: %+v", provisioned.Operation)
	}
	db, err := standalone.OpenTenantDatabase(ctx, provisioned.Tenant.TenantKey)
	if err != nil {
		t.Fatalf("open tenant database: %v", err)
	}
	if _, err := db.Exec(ctx, `CREATE TABLE tenant_data(id INTEGER PRIMARY KEY, value TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO tenant_data(value) VALUES('present')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	deleted, err := standalone.DeleteTenant(ctx, provisioned.Tenant.TenantKey, "test deletion")
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	if deleted.State != core.TenantDeleted {
		t.Fatalf("tenant not deleted: %+v", deleted)
	}
	if _, err := standalone.OpenTenantDatabase(ctx, provisioned.Tenant.TenantKey); !core.IsCode(err, core.ErrorCodeTenantDeleted) {
		t.Fatalf("post-delete open error=%v", err)
	}
	report := standalone.Manager.PoolReport()
	if report.VerifiedCloses < 1 {
		t.Fatalf("deletion did not verify close: %+v", report)
	}
}

func TestStandaloneLifecycleAdmissionAndEpochValidation(t *testing.T) {
	ctx := context.Background()
	standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer standalone.Close(context.Background())
	provisioned, err := standalone.ProvisionTenant(ctx, ProvisionRequest{TenantID: "tenant-b", TargetSchemaVersion: 1, IdempotencyKey: "provision-b"})
	if err != nil {
		t.Fatal(err)
	}
	// Simulate stale/foreign ownership by moving the placement epoch owner through the CAS authority.
	placement, err := standalone.Store.ResolvePlacement(ctx, provisioned.Placement.DatabaseId)
	if err != nil {
		t.Fatal(err)
	}
	other := core.InstanceId("other-instance")
	if _, err := standalone.Store.CompareAndSwapPlacement(ctx, placement.DatabaseId, placement.RecordVersion, core.Transition{Evidence: map[string]any{"ownerInstanceId": string(other), "ownerEpoch": int64(2)}}); err != nil {
		t.Fatalf("move placement: %v", err)
	}
	if _, err := standalone.OpenTenantDatabase(ctx, provisioned.Tenant.TenantKey); !core.IsCode(err, core.ErrorCodeOwnerMoved) {
		t.Fatalf("owner-moved open error=%v", err)
	}
	// Provisioning state admission is independently typed.
	tenant, err := standalone.Store.GetTenantByKey(ctx, provisioned.Tenant.TenantKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := standalone.Store.CompareAndSwapTenant(ctx, tenant.TenantKey, tenant.RecordVersion, core.Transition{TargetState: string(core.TenantSuspended)}); err != nil {
		t.Fatal(err)
	}
	if _, err := standalone.OpenTenantDatabase(ctx, tenant.TenantKey); !core.IsCode(err, core.ErrorCodeTenantSuspended) {
		t.Fatalf("suspended open error=%v", err)
	}
}

func TestStandaloneSchemaReconcileFreezeAndDeletionRace(t *testing.T) {
	ctx := context.Background()
	standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer standalone.Close(context.Background())
	provisioned, err := standalone.ProvisionTenant(ctx, ProvisionRequest{TenantID: "tenant-c", TargetSchemaVersion: 1, IdempotencyKey: "provision-c"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := standalone.ReconcileTenantSchema(ctx, provisioned.Tenant.TenantKey, `CREATE TABLE controlled_items(id INTEGER PRIMARY KEY, value TEXT);`)
	if err != nil {
		t.Fatalf("control-plane reconcile: %v", err)
	}
	if result.AppliedChanges == 0 {
		t.Fatalf("no schema changes applied: %+v", result)
	}
	unit, err := standalone.Store.GetSchemaUnit(ctx, *provisioned.Tenant.SchemaUnitId)
	if err != nil {
		t.Fatal(err)
	}
	if unit.State != core.SchemaUnitCurrent || unit.AppliedSchemaVersion == nil || *unit.AppliedSchemaVersion != 1 || unit.SchemaFingerprint == nil {
		t.Fatalf("schema unit not advanced: %+v", unit)
	}
	placement, err := standalone.Store.ResolvePlacement(ctx, provisioned.Placement.DatabaseId)
	if err != nil {
		t.Fatal(err)
	}
	fence, err := core.NewFenceId()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := standalone.Store.CompareAndSwapPlacement(ctx, placement.DatabaseId, placement.RecordVersion, core.Transition{Evidence: map[string]any{"schemaFreezeId": string(fence)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := standalone.ReconcileTenantSchema(ctx, provisioned.Tenant.TenantKey, `CREATE TABLE frozen_probe(id INTEGER PRIMARY KEY);`); !core.IsCode(err, core.ErrorCodeSchemaFrozen) {
		t.Fatalf("frozen reconcile error=%v", err)
	}
	// Clear the freeze before deletion; then hold a lease while deletion begins.
	placement, err = standalone.Store.ResolvePlacement(ctx, provisioned.Placement.DatabaseId)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := standalone.Store.CompareAndSwapPlacement(ctx, placement.DatabaseId, placement.RecordVersion, core.Transition{Evidence: map[string]any{"schemaFreezeId": nil}}); err != nil {
		t.Fatal(err)
	}
	db, err := standalone.OpenTenantDatabase(ctx, provisioned.Tenant.TenantKey)
	if err != nil {
		t.Fatal(err)
	}
	// Drive the exact deletion/admission ordering through the same CAS authority
	// used by DeleteTenant. This deterministic state transition replaces timing
	// sleeps: once the tombstone exists, both new admissions and existing
	// continuations must fail before the lease is released.
	tenant, err := standalone.Store.GetTenantByKey(ctx, provisioned.Tenant.TenantKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := standalone.Store.CompareAndSwapTenant(ctx, tenant.TenantKey, tenant.RecordVersion, core.Transition{TargetState: string(core.TenantDeleting)}); err != nil {
		t.Fatal(err)
	}
	if probe, openErr := standalone.OpenTenantDatabase(ctx, provisioned.Tenant.TenantKey); !core.IsCode(openErr, core.ErrorCodeTenantDeleting) {
		if probe != nil {
			_ = probe.Close()
		}
		t.Fatalf("deletion admission error=%v", openErr)
	}
	if _, err := db.Exec(ctx, `SELECT 1`); !core.IsCode(err, core.ErrorCodeDatabaseClosed) && !core.IsCode(err, core.ErrorCodeTenantDeleting) {
		t.Fatalf("lease continuation during deletion error=%v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := standalone.DeleteTenant(ctx, provisioned.Tenant.TenantKey, "deterministic deletion fencing"); err != nil {
		t.Fatalf("deleting fenced tenant: %v", err)
	}

}

func TestStandaloneProvisionRecoveryCompletesInterruptedIncarnation(t *testing.T) {
	ctx := context.Background()
	standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer standalone.Close(context.Background())
	req := ProvisionRequest{TenantID: "tenant-recover", TargetSchemaVersion: 1, IdempotencyKey: "provision-recover"}
	first, err := standalone.ProvisionTenant(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	tenant, err := standalone.Store.GetTenantByKey(ctx, first.Tenant.TenantKey)
	if err != nil {
		t.Fatal(err)
	}
	placement, err := standalone.Store.ResolvePlacement(ctx, first.Placement.DatabaseId)
	if err != nil {
		t.Fatal(err)
	}
	operation, err := standalone.Store.GetLifecycleOperation(ctx, first.Operation.OperationId)
	if err != nil {
		t.Fatal(err)
	}
	// Re-create the ambiguous post-publish/pre-activation crash shape. The bytes
	// remain canonical and complete; retrying the same idempotency key must verify
	// that incarnation and finish the CAS chain rather than provisioning anew.
	if _, err := standalone.Store.CompareAndSwapTenant(ctx, tenant.TenantKey, tenant.RecordVersion, core.Transition{TargetState: string(core.TenantProvisioning)}); err != nil {
		t.Fatal(err)
	}
	if _, err := standalone.Store.CompareAndSwapPlacement(ctx, placement.DatabaseId, placement.RecordVersion, core.Transition{TargetState: string(core.PlacementActivating)}); err != nil {
		t.Fatal(err)
	}
	if _, err := standalone.Store.CompareAndSwapLifecycleOperation(ctx, operation.OperationId, operation.RecordVersion, core.Transition{TargetState: string(core.LifecycleOperationRunning)}); err != nil {
		t.Fatal(err)
	}
	second, err := standalone.ProvisionTenant(ctx, req)
	if err != nil {
		t.Fatalf("recovery provision: %v", err)
	}
	if second.Tenant.DatabaseId == nil || *second.Tenant.DatabaseId != first.Placement.DatabaseId || second.Operation.OperationId != first.Operation.OperationId {
		t.Fatalf("recovery changed incarnation/operation: %+v %+v", first, second)
	}
	if second.Tenant.State != core.TenantActive || second.Placement.State != core.PlacementActive || second.Operation.State != core.LifecycleOperationCompleted {
		t.Fatalf("recovery did not reach terminal active state: %+v", second)
	}
}

func TestStandaloneRejectsSwappedTenantFilesBeforeServing(t *testing.T) {
	ctx := context.Background()
	standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer standalone.Close(context.Background())
	a, err := standalone.ProvisionTenant(ctx, ProvisionRequest{TenantID: "tenant-file-a", TargetSchemaVersion: 1, IdempotencyKey: "provision-file-a"})
	if err != nil {
		t.Fatal(err)
	}
	b, err := standalone.ProvisionTenant(ctx, ProvisionRequest{TenantID: "tenant-file-b", TargetSchemaVersion: 1, IdempotencyKey: "provision-file-b"})
	if err != nil {
		t.Fatal(err)
	}
	tmp := a.Path + ".swap-tmp"
	if err := os.Rename(a.Path, tmp); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(b.Path, a.Path); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, b.Path); err != nil {
		t.Fatal(err)
	}
	if _, err := standalone.OpenTenantDatabase(ctx, a.Tenant.TenantKey); !core.IsCode(err, core.ErrorCodeOwnerMoved) {
		t.Fatalf("swapped-file open error=%v", err)
	}
	if _, err := standalone.OpenTenantDatabase(ctx, b.Tenant.TenantKey); !core.IsCode(err, core.ErrorCodeOwnerMoved) {
		t.Fatalf("swapped-file reverse open error=%v", err)
	}
}

func TestStandaloneStaleEpochFailsContinuationsAndAdmissions(t *testing.T) {
	ctx := context.Background()
	standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer standalone.Close(context.Background())
	provisioned, err := standalone.ProvisionTenant(ctx, ProvisionRequest{TenantID: "tenant-epoch", TargetSchemaVersion: 1, IdempotencyKey: "provision-epoch"})
	if err != nil {
		t.Fatal(err)
	}
	db, err := standalone.OpenTenantDatabase(ctx, provisioned.Tenant.TenantKey)
	if err != nil {
		t.Fatal(err)
	}
	placement, err := standalone.Store.ResolvePlacement(ctx, provisioned.Placement.DatabaseId)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := standalone.Store.CompareAndSwapPlacement(ctx, placement.DatabaseId, placement.RecordVersion, core.Transition{Evidence: map[string]any{"ownerEpoch": int64(2)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `SELECT 1`); !core.IsCode(err, core.ErrorCodeStaleEpoch) {
		t.Fatalf("stale continuation error=%v", err)
	}
	if _, err := standalone.OpenTenantDatabase(ctx, provisioned.Tenant.TenantKey); !core.IsCode(err, core.ErrorCodeStaleEpoch) {
		t.Fatalf("stale admission error=%v", err)
	}
	_ = db.Close()
}
