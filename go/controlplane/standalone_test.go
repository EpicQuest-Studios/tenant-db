package controlplane

import (
	"context"
	"testing"
	"time"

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
	_ = time.Now()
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
	done := make(chan error, 1)
	go func() {
		_, err := standalone.DeleteTenant(ctx, provisioned.Tenant.TenantKey, "race test")
		done <- err
	}()
	deadline := time.Now().Add(2 * time.Second)
	for {
		probe, openErr := standalone.OpenTenantDatabase(ctx, provisioned.Tenant.TenantKey)
		if core.IsCode(openErr, core.ErrorCodeTenantDeleting) {
			break
		}
		if probe != nil {
			_ = probe.Close()
		}
		if time.Now().After(deadline) {
			t.Fatalf("deletion admission did not fence; last error=%v", openErr)
		}
		time.Sleep(time.Millisecond)
	}
	if _, err := db.Exec(ctx, `SELECT 1`); !core.IsCode(err, core.ErrorCodeDatabaseClosed) && !core.IsCode(err, core.ErrorCodeTenantDeleting) {
		t.Fatalf("lease continuation during deletion error=%v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("racing delete: %v", err)
	}
}
