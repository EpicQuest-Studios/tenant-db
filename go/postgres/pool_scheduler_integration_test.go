package postgres

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func TestPoolReleaseModesAndPoolerMatrix(t *testing.T) {
	cluster := openTestCluster(t, core.IsolationPostgresQuery)
	reconcileSharedQuerySchema(t, cluster)
	tenant := provisionQueryTenant(t, cluster, "pool-reset-tenant")
	ctx := context.Background()
	// Strict mode destroys dirty application state rather than leaking it.
	if err := cluster.Runtime().Transaction(ctx, TenantReference{TenantKey: tenant.TenantKey}, TenantTxOptions{}, func(tx *Tx) error {
		if _, err := tx.Exec(ctx, "SET application_name = 'polluted-tenant'"); err == nil {
			// SET without LOCAL is allowed for runtime but strict release must erase it.
		}
		return nil
	}); err != nil {
		t.Fatalf("strict pollution probe: %v", err)
	}
	conn, err := cluster.runtime.pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var app string
	if err := conn.QueryRow(ctx, "SHOW application_name").Scan(&app); err != nil {
		t.Fatal(err)
	}
	conn.Release()
	if app != "tenantdb-test-runtime" {
		t.Fatalf("strict release retained application_name %q", app)
	}
	if cluster.MetricsSnapshot()["runtime"].ResetCount == 0 {
		t.Fatal("strict reset telemetry did not increment")
	}
	// Controlled is explicit and rejects open profiles.
	base := testPGURL(t)
	cfg := Config{RuntimeURL: roleURL(t, base, "tenantdb_runtime", "runtimepass"), ControlURL: roleURL(t, base, "tenantdb_control", "controlpass"), MigratorURL: roleURL(t, base, "tenantdb_migrator", "migratorpass"), Isolation: core.IsolationPostgresQuery, ReleaseMode: ReleaseControlled, PoolerMode: PoolerDirect, MaxConns: 1, ApplicationName: "bad-controlled"}
	if _, err := OpenCluster(ctx, cfg); err == nil {
		t.Fatal("open-profile controlled release was accepted")
	}
	cfg.ClosedProfileProof = true
	cfg.PoolerMode = PoolerTransaction
	if _, err := OpenCluster(ctx, cfg); err == nil || !strings.Contains(err.Error(), "transaction pooling") {
		t.Fatalf("migrator transaction pooling was not rejected: %v", err)
	}
	if err := ValidateMigratorPooler(PoolerSession); err != nil {
		t.Fatalf("session pooling should be legal for migrator: %v", err)
	}
	matrix := PoolerCompatibilityMatrix()
	if len(matrix) != 3 {
		t.Fatalf("pooler matrix incomplete: %+v", matrix)
	}
	if matrix[PoolerTransaction].ArbitrarySQLSupported {
		t.Fatal("matrix incorrectly permits arbitrary SQL over transaction pooling")
	}
}

func TestConnectionBudgetDeclarationValidationAndTelemetry(t *testing.T) {
	cluster := openTestCluster(t, core.IsolationPostgresQuery)
	telemetry, err := cluster.ConnectionBudgetTelemetry(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if telemetry.MaxConnections < 1 || telemetry.RequiredServerConnections < 0 || telemetry.RuntimePoolMax < 1 {
		t.Fatalf("invalid telemetry: %+v", telemetry)
	}
	tooLarge := ConnectionBudget{Version: 1, Pools: []PoolConnectionDeclaration{{Application: "app", Pool: "runtime", Instances: 1000, MaxServerConnections: 1000}}, Headroom: 1}
	if err := tooLarge.ValidateAgainstServer(telemetry.MaxConnections, telemetry.SuperuserReserved); err == nil {
		t.Fatal("oversized static budget accepted")
	}
}

func TestFleetSchedulerClaimsLeasesRecoveryAndVersionSkipping(t *testing.T) {
	cluster := openTestCluster(t, core.IsolationPostgresQuery)
	ctx := context.Background()
	inventory := queryTestInventory()
	req := SchemaReconcileRequest{SchemaUnitID: "postgres-query/tenantdb", Scope: core.SchemaUnitScopePostgresQueryShared, SchemaName: "public", DesiredSQL: `CREATE TABLE tenant_entries (
		tenant_id uuid NOT NULL, id bigint NOT NULL, body text, subject_ref text, PRIMARY KEY (tenant_id, id)
	)`, TargetSchemaVersion: 2, Inventory: &inventory}
	if err := cluster.ControlPlane().UpsertSchemaUnit(ctx, req); err != nil {
		t.Fatal(err)
	}
	s1, err := cluster.ControlPlane().NewSchemaScheduler(SchemaSchedulerConfig{WorkerID: "worker-1", LeaseDuration: 150 * time.Millisecond, MaximumRunTime: 2 * time.Second, RetryBackoff: 10 * time.Millisecond, PermitCount: 1, InventoryBySchemaUnit: map[core.SchemaUnitId]core.TenantDataInventory{req.SchemaUnitID: inventory}})
	if err != nil {
		t.Fatal(err)
	}
	s2, err := cluster.ControlPlane().NewSchemaScheduler(SchemaSchedulerConfig{WorkerID: "worker-2", LeaseDuration: 150 * time.Millisecond, MaximumRunTime: 2 * time.Second, RetryBackoff: 10 * time.Millisecond, PermitCount: 1, InventoryBySchemaUnit: map[core.SchemaUnitId]core.TenantDataInventory{req.SchemaUnitID: inventory}})
	if err != nil {
		t.Fatal(err)
	}
	claim1, err := s1.claimOne(ctx)
	if err != nil || claim1 == nil {
		t.Fatalf("first claim missing: %v", err)
	}
	claim2, err := s2.claimOne(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if claim2 != nil {
		t.Fatal("two workers mutually claimed the same schema unit")
	}
	ok, err := s1.RenewClaim(ctx, core.SchemaUnitId(claim1.Row.SchemaUnitID), claim1.Token)
	if err != nil || !ok {
		t.Fatalf("owner renewal failed ok=%v err=%v", ok, err)
	}
	ok, err = s2.RenewClaim(ctx, core.SchemaUnitId(claim1.Row.SchemaUnitID), claim1.Token)
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("foreign worker renewal CAS succeeded")
	}
	// Simulate worker death by expiring the lease; recovery can claim exactly once.
	if _, err := cluster.control.pool.Exec(ctx, `UPDATE tenantdb_control.tenant_schema_state SET claim_expires_at=now()-interval '1 millisecond' WHERE schema_unit_id=$1`, claim1.Row.SchemaUnitID); err != nil {
		t.Fatal(err)
	}
	recovered, err := s2.claimOne(ctx)
	if err != nil || recovered == nil {
		t.Fatalf("expired claim was not recovered: %v", err)
	}
	if recovered.Token == claim1.Token {
		t.Fatal("crash recovery reused a fencing token")
	}
	if err := s2.finishClaim(ctx, core.SchemaUnitId(recovered.Row.SchemaUnitID), recovered.Token, true, 2, "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", nil); err != nil {
		t.Fatal(err)
	}
	// current/applied versions skip execution.
	req.TargetSchemaVersion = 2
	result, err := cluster.ControlPlane().ReconcileSchemaUnit(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Skipped {
		t.Fatalf("equal target version was not skipped: %+v", result)
	}
	ran, err := s1.RunOnce(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if ran {
		t.Fatal("scheduler reran a current schema unit")
	}
	// A newer target is claimed, reconciled, lease-renewed and finished by the
	// asynchronous worker path rather than by the synchronous provisioning API.
	req.TargetSchemaVersion = 3
	if err := cluster.ControlPlane().UpsertSchemaUnit(ctx, req); err != nil {
		t.Fatal(err)
	}
	ran, err = s1.RunOnce(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !ran {
		t.Fatal("scheduler did not claim a newer pending schema version")
	}
	var state string
	if err := cluster.control.pool.QueryRow(ctx, `SELECT status FROM tenantdb_control.tenant_schema_state WHERE schema_unit_id=$1`, string(req.SchemaUnitID)).Scan(&state); err != nil {
		t.Fatal(err)
	}
	if state != "current" {
		t.Fatalf("terminal state %q", state)
	}
}
