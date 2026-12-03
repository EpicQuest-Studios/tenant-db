package postgres

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/jackc/pgx/v5"
)

// postgresPackageTestLockKey intentionally matches the advisory lock used by
// go/tck PostgreSQL conformance execution. Go runs package test binaries
// concurrently; integration tests in this package bootstrap destructive shared
// database state, so the whole package holds this session lock while it runs.
const postgresPackageTestLockKey int64 = 819348327420198313

func TestMain(m *testing.M) {
	rawURL := os.Getenv("TENANTDB_PG_URL")
	if rawURL == "" {
		os.Exit(m.Run())
	}
	parsedURL, parseErr := url.Parse(rawURL)
	if parseErr != nil || !isLoopbackPostgresHost(parsedURL.Hostname()) {
		// Integration tests are destructive. They may use any explicitly supplied
		// loopback endpoint, but never a remote/non-loopback database.
		os.Exit(m.Run())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	conn, err := pgx.Connect(ctx, rawURL)
	cancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "postgres integration test serialization lock connect: %v\n", err)
		os.Exit(1)
	}
	// Another package's PostgreSQL suite can legitimately hold the lock for
	// minutes. Do not use the short connect timeout here; otherwise whichever
	// package starts second would be flaky under `go test ./...` concurrency.
	ctx, cancel = context.WithTimeout(context.Background(), 3*time.Second)
	var dbComment string
	commentErr := conn.QueryRow(ctx, `SELECT coalesce(shobj_description(oid,'pg_database'),'') FROM pg_database WHERE datname=current_database()`).Scan(&dbComment)
	cancel()
	destructiveOK := os.Getenv("TENANTDB_PG_DESTRUCTIVE") == "1" || strings.Contains(dbComment, "tenantdb-isolated-destructive-test")
	if commentErr != nil || !destructiveOK {
		_ = conn.Close(context.Background())
		fmt.Fprintf(os.Stderr, "postgres integration tests require an explicit tenantdb-isolated-destructive-test database marker or TENANTDB_PG_DESTRUCTIVE=1\n")
		os.Exit(1)
	}
	if os.Getenv("TENANTDB_PG_SCHED_CHILD") == "1" {
		code := m.Run()
		_ = conn.Close(context.Background())
		os.Exit(code)
	}
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Minute)
	_, err = conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, postgresPackageTestLockKey)
	cancel()
	if err != nil {
		_ = conn.Close(context.Background())
		fmt.Fprintf(os.Stderr, "postgres integration test serialization lock acquire: %v\n", err)
		os.Exit(1)
	}
	code := m.Run()
	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	_, _ = conn.Exec(ctx, `SELECT pg_advisory_unlock($1)`, postgresPackageTestLockKey)
	cancel()
	_ = conn.Close(context.Background())
	os.Exit(code)
}

func testPGURL(t *testing.T) string {
	t.Helper()
	value := os.Getenv("TENANTDB_PG_URL")
	if value == "" {
		t.Skip("TENANTDB_PG_URL is not set")
	}
	u, err := url.Parse(value)
	if err != nil || !isLoopbackPostgresHost(u.Hostname()) {
		t.Fatalf("TENANTDB_PG_URL must be an isolated loopback PostgreSQL 18 endpoint: %q", value)
	}
	return value
}

func isLoopbackPostgresHost(host string) bool {
	return host == "localhost" || host == "127.0.0.1" || host == "::1" || host == "[::1]"
}

func roleURL(t *testing.T, base, user, password string) string {
	t.Helper()
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword(user, password)
	return u.String()
}

var bootstrapOnce sync.Once

func bootstrapPostgresTestCluster(t *testing.T) {
	t.Helper()
	base := testPGURL(t)
	bootstrapOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		conn, err := pgx.Connect(ctx, base)
		if err != nil {
			panic(err)
		}
		defer conn.Close(context.Background())
		statements := []string{
			`DROP SCHEMA IF EXISTS tenantdb_control CASCADE`,
			`DROP SCHEMA IF EXISTS public CASCADE`,
			`CREATE SCHEMA public`,
			`GRANT USAGE ON SCHEMA public TO PUBLIC`,
		}
		rows, err := conn.Query(ctx, `SELECT nspname FROM pg_namespace WHERE nspname ~ '^t_[0-9a-f]{32}$' OR nspname LIKE 'tdb_restore_%' OR nspname LIKE 'tdb_stage_%'`)
		if err != nil {
			panic(err)
		}
		schemas := []string{}
		for rows.Next() {
			var s string
			if rows.Scan(&s) == nil {
				schemas = append(schemas, s)
			}
		}
		rows.Close()
		for _, s := range schemas {
			q, err := QuoteIdentifier(s)
			if err != nil {
				panic(err)
			}
			statements = append(statements, "DROP SCHEMA IF EXISTS "+q+" CASCADE")
		}
		for _, statement := range statements {
			if _, err := conn.Exec(ctx, statement); err != nil {
				panic(fmt.Sprintf("%s: %v", statement, err))
			}
		}
		if err := BootstrapPostgreSQL(ctx, base); err != nil {
			panic(err)
		}
		for _, statement := range []string{
			`ALTER ROLE tenantdb_migrator PASSWORD 'migratorpass'`,
			`ALTER ROLE tenantdb_runtime PASSWORD 'runtimepass'`,
			`ALTER ROLE tenantdb_control PASSWORD 'controlpass'`,
			`ALTER ROLE tenantdb_auditor PASSWORD 'auditorpass'`,
			`GRANT CREATE ON DATABASE tenantdb TO tenantdb_migrator`,
			`GRANT CREATE, USAGE ON SCHEMA public TO tenantdb_owner`,
			`GRANT USAGE ON SCHEMA public TO tenantdb_runtime, tenantdb_control`,
		} {
			if _, err := conn.Exec(ctx, statement); err != nil {
				panic(fmt.Sprintf("%s: %v", statement, err))
			}
		}
	})
}

func openTestCluster(t *testing.T, isolation core.IsolationMode) *Cluster {
	t.Helper()
	return openTestClusterWithBootstrap(t, isolation, true)
}

func openTestClusterWithBootstrap(t *testing.T, isolation core.IsolationMode, bootstrap bool) *Cluster {
	t.Helper()
	base := testPGURL(t)
	if bootstrap {
		bootstrapPostgresTestCluster(t)
	}
	cfg := Config{
		RuntimeURL:                      roleURL(t, base, "tenantdb_runtime", "runtimepass"),
		ControlURL:                      roleURL(t, base, "tenantdb_control", "controlpass"),
		MigratorURL:                     roleURL(t, base, "tenantdb_migrator", "migratorpass"),
		AdminURL:                        base,
		Isolation:                       isolation,
		ReleaseMode:                     ReleaseStrict,
		PoolerMode:                      PoolerDirect,
		ApplicationName:                 "tenantdb-test",
		MaxConns:                        2,
		StatementTimeout:                5 * time.Second,
		LockTimeout:                     300 * time.Millisecond,
		IdleInTransactionSessionTimeout: 5 * time.Second,
		ConnectTimeout:                  3 * time.Second,
	}
	cluster, err := OpenCluster(context.Background(), cfg)
	if err != nil {
		t.Fatalf("open cluster: %v", err)
	}
	t.Cleanup(func() { _ = cluster.Close() })
	return cluster
}

func queryTestInventory() core.TenantDataInventory {
	return core.TenantDataInventory{InventoryVersion: "inventory-v1", Tables: []core.TenantDataInventoryTable{{
		Table: "tenant_entries", TenantKeyColumn: "tenant_id", Ownership: core.InventoryOwnershipTenant,
		IncludeInTenantExport: true, ExportOrder: 1, EraseOrder: 1, PIIColumns: []string{"body", "subject_ref"},
	}}}
}

func provisionQueryTenant(t *testing.T, cluster *Cluster, tenantID core.TenantId) *Tenant {
	t.Helper()
	inventory := queryTestInventory()
	tenant, err := cluster.ControlPlane().ProvisionTenant(context.Background(), ProvisionRequest{
		TenantID: tenantID, Isolation: core.IsolationPostgresQuery,
		DesiredSchemaSQL: `CREATE TABLE tenant_entries (
			tenant_id uuid NOT NULL,
			id bigint NOT NULL,
			body text,
			subject_ref text,
			PRIMARY KEY (tenant_id, id)
		)`,
		TargetSchemaVersion: 1, ClusterDatabaseRef: "tenantdb", Inventory: &inventory,
	})
	if err != nil {
		for current := err; current != nil; current = errors.Unwrap(current) {
			t.Logf("provision error layer: %#v", current)
		}
		t.Fatalf("provision query tenant: %v", err)
	}
	return tenant
}

func reconcileSharedQuerySchema(t *testing.T, cluster *Cluster) {
	t.Helper()
	inventory := queryTestInventory()
	_, err := cluster.ControlPlane().ReconcileSchemaUnit(context.Background(), SchemaReconcileRequest{
		SchemaUnitID: "postgres-query/tenantdb", Scope: core.SchemaUnitScopePostgresQueryShared, SchemaName: "public",
		DesiredSQL: `CREATE TABLE tenant_entries (
			tenant_id uuid NOT NULL,
			id bigint NOT NULL,
			body text,
			subject_ref text,
			PRIMARY KEY (tenant_id, id)
		)`, TargetSchemaVersion: 1, Inventory: &inventory,
	})
	if err != nil {
		for current := err; current != nil; current = errors.Unwrap(current) {
			t.Logf("reconcile error layer: %#v", current)
		}
		t.Fatalf("reconcile shared query schema: %v", err)
	}
}

func requireCode(t *testing.T, err error, code core.ErrorCode) {
	t.Helper()
	if err == nil || !core.IsCode(err, code) {
		t.Fatalf("expected %s, got %v", code, err)
	}
}

func TestBootstrapRolesControlSchemaAndStartup(t *testing.T) {
	cluster := openTestCluster(t, core.IsolationPostgresQuery)
	report, err := cluster.VerifyRolesAndGrants(context.Background())
	if err != nil {
		t.Fatalf("role verification failed: %v report=%+v", err, report)
	}
	if strings.Join(report.RolesPresent, ",") == "" {
		t.Fatal("no roles reported")
	}
	telemetry, err := cluster.ConnectionBudgetTelemetry(context.Background())
	if err != nil {
		t.Fatalf("telemetry: %v", err)
	}
	if telemetry.MaxConnections == 0 || telemetry.RuntimePoolMax != 2 {
		t.Fatalf("bad telemetry: %+v", telemetry)
	}
}
