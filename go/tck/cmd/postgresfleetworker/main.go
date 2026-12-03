// Command postgresfleetworker is the independent OS-process scheduler worker
// used by the shared postgres-3 simultaneous-start conformance vector.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/postgres"
)

func roleURL(rawURL, user, password string) (string, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", err
	}
	u.User = url.UserPassword(user, password)
	return u.String(), nil
}

func run(ctx context.Context, databaseURL string, unit core.SchemaUnitId, workerID string) (bool, error) {
	runtimeURL, err := roleURL(databaseURL, "tenantdb_runtime", "runtimepass")
	if err != nil {
		return false, err
	}
	controlURL, err := roleURL(databaseURL, "tenantdb_control", "controlpass")
	if err != nil {
		return false, err
	}
	migratorURL, err := roleURL(databaseURL, "tenantdb_migrator", "migratorpass")
	if err != nil {
		return false, err
	}
	cluster, err := postgres.OpenCluster(ctx, postgres.Config{
		RuntimeURL: runtimeURL, ControlURL: controlURL, MigratorURL: migratorURL, AdminURL: databaseURL,
		Isolation: core.IsolationPostgresQuery, ReleaseMode: postgres.ReleaseStrict, PoolerMode: postgres.PoolerDirect,
		ApplicationName: "tenantdb-pg-tck-fleet-" + workerID, MaxConns: 2,
	})
	if err != nil {
		return false, err
	}
	defer cluster.Close()
	inventory := core.TenantDataInventory{
		InventoryVersion: "pg-tck-simultaneous-v1",
		Tables: []core.TenantDataInventoryTable{{
			Table: "tck_simultaneous", TenantKeyColumn: "tenant_id", Ownership: core.InventoryOwnershipTenant,
			IncludeInTenantExport: true, ExportOrder: 1, EraseOrder: 1, ForeignKeys: []core.JSONObject{},
		}},
	}
	scheduler, err := cluster.ControlPlane().NewSchemaScheduler(postgres.SchemaSchedulerConfig{
		WorkerID: workerID, LeaseDuration: time.Second, MaximumRunTime: 10 * time.Second, RetryBackoff: 100 * time.Millisecond,
		PermitCount: 1, InventoryBySchemaUnit: map[core.SchemaUnitId]core.TenantDataInventory{unit: inventory},
	})
	if err != nil {
		return false, err
	}
	return scheduler.RunOnce(ctx)
}

func main() {
	if len(os.Args) != 4 {
		fmt.Fprintf(os.Stderr, "usage: %s <database-url> <schema-unit-id> <worker-id>\n", os.Args[0])
		os.Exit(64)
	}
	ran, err := run(context.Background(), os.Args[1], core.SchemaUnitId(os.Args[2]), os.Args[3])
	if err != nil {
		fmt.Fprintf(os.Stderr, "postgres fleet worker: %v\n", err)
		os.Exit(1)
	}
	completions := 0
	if ran {
		completions = 1
	}
	if err := json.NewEncoder(os.Stdout).Encode(map[string]any{"completions": completions}); err != nil {
		fmt.Fprintf(os.Stderr, "postgres fleet worker output: %v\n", err)
		os.Exit(1)
	}
}
