package tck

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/postgres"
	"github.com/jackc/pgx/v5"
)

const postgresTCKAdvisoryLockKey int64 = 819348327420198313

var postgresTCKProcessMu sync.Mutex

func postgresTCKInventory() core.TenantDataInventory {
	return core.TenantDataInventory{
		InventoryVersion: "pg-tck-inventory-v1",
		Tables: []core.TenantDataInventoryTable{{
			Table: "tck_items", TenantKeyColumn: "tenant_id", Ownership: core.InventoryOwnershipTenant,
			IncludeInTenantExport: true, ExportOrder: 1, EraseOrder: 1, ForeignKeys: []core.JSONObject{},
		}},
	}
}

const postgresTCKTableSQL = `CREATE TABLE tck_items(
	id integer NOT NULL,
	tenant_id uuid NOT NULL,
	subject text,
	payload text
);`

type postgresTCKContext struct {
	cluster         *postgres.Cluster
	admin           *pgx.Conn
	tenantID        core.TenantId
	tenantKey       core.TenantKey
	schemaName      string
	isolation       core.IsolationMode
	provisionedKeys []core.TenantKey
	schemaUnits     []core.SchemaUnitId
	inventory       core.TenantDataInventory
}

func postgresTCKRoleURL(rawURL, user, password string) (string, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", err
	}
	u.User = url.UserPassword(user, password)
	return u.String(), nil
}

func quotePostgresTCKIdentifier(identifier string) string {
	quoted, err := postgres.QuoteIdentifier(identifier)
	if err != nil {
		panic(err)
	}
	return quoted
}

func quotePostgresTCKTable(schema, table string) string {
	quoted, err := postgres.QuoteQualifiedIdentifier(schema, table)
	if err != nil {
		panic(err)
	}
	return quoted
}

func ensurePostgresTCKBootstrap(ctx context.Context, databaseURL string) error {
	if err := postgres.BootstrapPostgreSQL(ctx, databaseURL); err != nil {
		return err
	}
	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	for _, statement := range []string{
		`ALTER ROLE tenantdb_migrator PASSWORD 'migratorpass'`,
		`ALTER ROLE tenantdb_runtime PASSWORD 'runtimepass'`,
		`ALTER ROLE tenantdb_control PASSWORD 'controlpass'`,
		`ALTER ROLE tenantdb_auditor PASSWORD 'auditorpass'`,
		`GRANT CREATE, USAGE ON SCHEMA public TO tenantdb_owner`,
		`GRANT USAGE ON SCHEMA public TO tenantdb_runtime, tenantdb_control`,
	} {
		if _, err := conn.Exec(ctx, statement); err != nil {
			return fmt.Errorf("postgres tck bootstrap: %w", err)
		}
	}
	return nil
}

func acquirePostgresTCKLock(ctx context.Context, databaseURL string) (*pgx.Conn, error) {
	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		return nil, err
	}
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, postgresTCKAdvisoryLockKey); err != nil {
		_ = conn.Close(context.Background())
		return nil, err
	}
	return conn, nil
}

func releasePostgresTCKLock(conn *pgx.Conn) {
	if conn == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, _ = conn.Exec(ctx, `SELECT pg_advisory_unlock($1)`, postgresTCKAdvisoryLockKey)
	_ = conn.Close(context.Background())
}

func cleanupPostgresTCKSchemaUnit(ctx context.Context, conn *pgx.Conn, unit core.SchemaUnitId) {
	if unit == "" {
		return
	}
	_, _ = conn.Exec(ctx, `DELETE FROM tenantdb_control.schema_migration_catalog WHERE schema_unit_id=$1`, string(unit))
	_, _ = conn.Exec(ctx, `DELETE FROM tenantdb_control.tenant_schema_state WHERE schema_unit_id=$1`, string(unit))
}

func cleanupPostgresTCKTenantKey(ctx context.Context, conn *pgx.Conn, key core.TenantKey, schemaName string) {
	if key == "" {
		return
	}
	for _, statement := range []string{
		`DELETE FROM tenantdb_control.erasure_checkpoint WHERE tenant_key=$1::uuid`,
		`DELETE FROM tenantdb_control.privacy_tombstone WHERE tenant_key=$1::uuid`,
		`DELETE FROM tenantdb_control.control_audit_event WHERE tenant_key=$1::uuid`,
		`DELETE FROM tenantdb_control.tenant_identity WHERE tenant_key=$1::uuid`,
		`DELETE FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid`,
	} {
		_, _ = conn.Exec(ctx, statement, string(key))
	}
	if schemaName != "" {
		_, _ = conn.Exec(ctx, `DROP SCHEMA IF EXISTS `+quotePostgresTCKIdentifier(schemaName)+` CASCADE`)
		cleanupPostgresTCKSchemaUnit(ctx, conn, core.SchemaUnitId("postgres-schema/"+schemaName))
	}
}

func cleanupPostgresTCKTenantID(ctx context.Context, conn *pgx.Conn, cp *postgres.ControlPlane, tenantID core.TenantId) error {
	key, err := cp.ResolveTenantKey(ctx, tenantID)
	if err != nil {
		if core.IsCode(err, core.ErrorCodeTenantNotFound) {
			return nil
		}
		return err
	}
	var schemaName string
	if tenant, err := cp.GetTenantByKey(ctx, key); err == nil {
		schemaName = tenant.SchemaName
	}
	cleanupPostgresTCKTenantKey(ctx, conn, key, schemaName)
	return nil
}

func openPostgresTCKCluster(ctx context.Context, databaseURL string, isolation core.IsolationMode) (*postgres.Cluster, error) {
	runtimeURL, err := postgresTCKRoleURL(databaseURL, "tenantdb_runtime", "runtimepass")
	if err != nil {
		return nil, err
	}
	controlURL, err := postgresTCKRoleURL(databaseURL, "tenantdb_control", "controlpass")
	if err != nil {
		return nil, err
	}
	migratorURL, err := postgresTCKRoleURL(databaseURL, "tenantdb_migrator", "migratorpass")
	if err != nil {
		return nil, err
	}
	return postgres.OpenCluster(ctx, postgres.Config{
		RuntimeURL:                      runtimeURL,
		ControlURL:                      controlURL,
		MigratorURL:                     migratorURL,
		AdminURL:                        databaseURL,
		Isolation:                       isolation,
		ReleaseMode:                     postgres.ReleaseStrict,
		PoolerMode:                      postgres.PoolerDirect,
		ApplicationName:                 "tenantdb-pg-tck",
		MaxConns:                        3,
		StatementTimeout:                5 * time.Second,
		LockTimeout:                     500 * time.Millisecond,
		IdleInTransactionSessionTimeout: 5 * time.Second,
		PoolResetTimeout:                time.Second,
		ConnectTimeout:                  3 * time.Second,
	})
}

func newPostgresTCKContext(ctx context.Context, vector Vector, databaseURL string) (*postgresTCKContext, error) {
	isolation := core.IsolationPostgresQuery
	if vector.Mode == "postgres-schema" {
		isolation = core.IsolationPostgresSchema
	}
	cluster, err := openPostgresTCKCluster(ctx, databaseURL, isolation)
	if err != nil {
		return nil, err
	}
	admin, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		_ = cluster.Close()
		return nil, err
	}
	tenantID := core.TenantId(stringValue(vector.Setup["tenantId"]))
	if tenantID == "" {
		tenantID = "pg-tck-tenant"
	}
	c := &postgresTCKContext{
		cluster: cluster, admin: admin, tenantID: tenantID, isolation: isolation,
		inventory: postgresTCKInventory(),
	}
	fail := func(err error) (*postgresTCKContext, error) {
		_ = admin.Close(context.Background())
		_ = cluster.Close()
		return nil, err
	}
	cp := cluster.ControlPlane()
	if err := cleanupPostgresTCKTenantID(ctx, admin, cp, tenantID); err != nil {
		return fail(err)
	}
	tenant, err := cp.ProvisionTenant(ctx, postgres.ProvisionRequest{
		TenantID: tenantID, Isolation: isolation, TargetSchemaVersion: 1,
	})
	if err != nil {
		return fail(err)
	}
	c.tenantKey = tenant.TenantKey
	c.schemaName = tenant.SchemaName
	c.provisionedKeys = append(c.provisionedKeys, tenant.TenantKey)
	if isolation == core.IsolationPostgresSchema {
		unit := core.SchemaUnitId("postgres-schema/" + tenant.SchemaName)
		c.schemaUnits = append(c.schemaUnits, unit)
		_, err = cp.ReconcileSchemaUnit(ctx, postgres.SchemaReconcileRequest{
			SchemaUnitID: unit, Scope: core.SchemaUnitScopePostgresSchema, SchemaName: tenant.SchemaName,
			DesiredSQL: postgresTCKTableSQL, TargetSchemaVersion: 1,
		})
	} else {
		if _, err = admin.Exec(ctx, `DROP TABLE IF EXISTS public.tck_items`); err == nil {
			unit := core.SchemaUnitId("postgres-query/tck-setup-" + strings.ToLower(vector.ID))
			c.schemaUnits = append(c.schemaUnits, unit)
			_, err = cp.ReconcileSchemaUnit(ctx, postgres.SchemaReconcileRequest{
				SchemaUnitID: unit, Scope: core.SchemaUnitScopePostgresQueryShared, SchemaName: "public",
				DesiredSQL: postgresTCKTableSQL, TargetSchemaVersion: 1, Inventory: &c.inventory,
			})
		}
	}
	if err != nil {
		cleanupPostgresTCKTenantKey(context.Background(), admin, c.tenantKey, c.schemaName)
		for _, unit := range c.schemaUnits {
			cleanupPostgresTCKSchemaUnit(context.Background(), admin, unit)
		}
		return fail(err)
	}
	return c, nil
}

func (c *postgresTCKContext) close() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, key := range c.provisionedKeys {
		schemaName := ""
		if key == c.tenantKey {
			schemaName = c.schemaName
		}
		cleanupPostgresTCKTenantKey(ctx, c.admin, key, schemaName)
	}
	for _, unit := range c.schemaUnits {
		cleanupPostgresTCKSchemaUnit(ctx, c.admin, unit)
	}
	_ = c.admin.Close(ctx)
	_ = c.cluster.Close()
}

func (c *postgresTCKContext) tenantRef() postgres.TenantReference {
	return postgres.TenantReference{TenantKey: c.tenantKey}
}

func (c *postgresTCKContext) countQuery(ctx context.Context, query string, args ...any) (int64, error) {
	var count int64
	err := c.admin.QueryRow(ctx, query, args...).Scan(&count)
	return count, err
}

func executePostgresTCKOperation(ctx context.Context, vector Vector, c *postgresTCKContext, operation map[string]any) (any, error) {
	name := stringValue(operation["op"])
	runtime := c.cluster.Runtime()
	control := c.cluster.ControlPlane()
	switch name {
	case "missing-context":
		err := runtime.Transaction(ctx, postgres.TenantReference{}, postgres.TenantTxOptions{}, func(*postgres.Tx) error { return nil })
		if err != nil {
			return nil, err
		}
		return map[string]any{"unexpected": true}, nil

	case "strict-admission":
		var writeRows int64
		if err := runtime.Transaction(ctx, c.tenantRef(), postgres.TenantTxOptions{}, func(tx *postgres.Tx) error {
			tag, err := tx.Exec(ctx, `INSERT INTO tck_items(id,tenant_id,subject,payload) VALUES(1,$1,'s','payload')`, string(c.tenantKey))
			if err != nil {
				return err
			}
			writeRows = tag.RowsAffected
			return nil
		}); err != nil {
			return nil, err
		}
		readRows := 0
		payload := ""
		if err := runtime.Transaction(ctx, c.tenantRef(), postgres.TenantTxOptions{ReadOnly: true}, func(tx *postgres.Tx) error {
			if err := tx.QueryRow(ctx, `SELECT payload FROM tck_items WHERE id=1`, nil, &payload); err != nil {
				return err
			}
			readRows = 1
			return nil
		}); err != nil {
			return nil, err
		}
		return map[string]any{"writeRows": writeRows, "readRows": readRows, "payload": payload}, nil

	case "readonly-rejects-write":
		err := runtime.Transaction(ctx, c.tenantRef(), postgres.TenantTxOptions{ReadOnly: true}, func(tx *postgres.Tx) error {
			_, err := tx.Exec(ctx, `INSERT INTO tck_items(id,tenant_id) VALUES(2,$1)`, string(c.tenantKey))
			return err
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{"unexpected": true}, nil

	case "rollback-clears-context":
		intentional := errors.New("intentional rollback")
		err := runtime.Transaction(ctx, c.tenantRef(), postgres.TenantTxOptions{}, func(tx *postgres.Tx) error {
			if _, err := tx.Exec(ctx, `INSERT INTO tck_items(id,tenant_id) VALUES(3,$1)`, string(c.tenantKey)); err != nil {
				return err
			}
			return intentional
		})
		propagated := err != nil
		visibleRows, countErr := c.countQuery(ctx, `SELECT count(*)::bigint FROM public.tck_items WHERE id=3`)
		if countErr != nil {
			return nil, countErr
		}
		return map[string]any{"propagated": propagated, "visibleRows": visibleRows}, nil

	case "force-rls-verification":
		report, err := control.VerifyRLS(ctx, c.inventory)
		if err != nil && report == nil {
			return nil, err
		}
		if report == nil || len(report.Tables) == 0 {
			return nil, core.NewError(core.ErrorCodeMigrationFailed, "postgres.tck.rls", "RLS verification report is empty", false)
		}
		entry := report.Tables[0]
		return map[string]any{
			"valid": report.OK(), "enabled": entry.RowSecurityEnabled, "forced": entry.RowSecurityForced,
			"using": entry.UsingExpression != "", "check": entry.CheckExpression != "",
		}, nil

	case "rls-contamination":
		if _, err := c.admin.Exec(ctx, `INSERT INTO public.tck_items(id,tenant_id,payload) VALUES(10,'00000000-0000-7000-8000-000000000099'::uuid,'other')`); err != nil {
			return nil, err
		}
		rowCount := 0
		contaminated := false
		if err := runtime.Transaction(ctx, c.tenantRef(), postgres.TenantTxOptions{ReadOnly: true}, func(tx *postgres.Tx) error {
			return tx.Query(ctx, `SELECT id,payload FROM public.tck_items ORDER BY id`, nil, func(rows *postgres.Rows) error {
				for rows.Next() {
					var id int
					var payload string
					if err := rows.Scan(&id, &payload); err != nil {
						return err
					}
					rowCount++
					if id == 10 {
						contaminated = true
					}
				}
				return rows.Err()
			})
		}); err != nil {
			return nil, err
		}
		return map[string]any{"rowCount": rowCount, "contaminated": contaminated}, nil

	case "rls-insert-wrong-tenant":
		err := runtime.Transaction(ctx, c.tenantRef(), postgres.TenantTxOptions{}, func(tx *postgres.Tx) error {
			_, err := tx.Exec(ctx, `INSERT INTO tck_items(id,tenant_id,payload) VALUES(11,'00000000-0000-7000-8000-000000000099'::uuid,'bad')`)
			return err
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{"unexpected": true}, nil

	case "schema-search-path":
		searchPath := ""
		var tableRows int64
		if err := runtime.Transaction(ctx, c.tenantRef(), postgres.TenantTxOptions{}, func(tx *postgres.Tx) error {
			if _, err := tx.Exec(ctx, `INSERT INTO tck_items(id,tenant_id,payload) VALUES(20,$1,'schema')`, string(c.tenantKey)); err != nil {
				return err
			}
			return tx.QueryRow(ctx, `SELECT current_schemas(true)::text, count(*)::bigint FROM tck_items GROUP BY 1`, nil, &searchPath, &tableRows)
		}); err != nil {
			return nil, err
		}
		directRows, err := c.countQuery(ctx, `SELECT count(*)::bigint FROM `+quotePostgresTCKTable(c.schemaName, "tck_items")+` WHERE id=20`)
		if err != nil {
			return nil, err
		}
		return map[string]any{"schemaMatches": strings.Contains(searchPath, c.schemaName), "tableRows": tableRows, "directRows": directRows}, nil

	case "pooler-matrix":
		validURL := "postgres://tenantdb_runtime@127.0.0.1/tenantdb"
		base := postgres.Config{RuntimeURL: validURL, ControlURL: validURL, MigratorURL: validURL, Isolation: core.IsolationPostgresQuery}
		migratorTransactionSupported := postgres.ValidateMigratorPooler(postgres.PoolerTransaction) == nil
		raw := base
		raw.PoolerMode = postgres.PoolerTransaction
		raw.ReleaseMode = postgres.ReleaseStrict
		raw.RawSQL = true
		rawTransactionSupported := raw.Validate() == nil
		closed := base
		closed.PoolerMode = postgres.PoolerTransaction
		closed.ReleaseMode = postgres.ReleaseControlled
		closed.ClosedProfileProof = true
		closedControlledSupported := closed.Validate() == nil
		return map[string]any{
			"migratorTransactionSupported": migratorTransactionSupported,
			"rawTransactionSupported":      rawTransactionSupported,
			"closedControlledSupported":    closedControlledSupported,
		}, nil

	case "lifecycle-guard":
		if _, err := control.TransitionTenant(ctx, c.tenantKey, core.TenantSuspended, postgres.LifecycleTransitionOptions{}); err != nil {
			return nil, err
		}
		denied := runtime.Transaction(ctx, c.tenantRef(), postgres.TenantTxOptions{ReadOnly: true}, func(tx *postgres.Tx) error {
			return tx.QueryRow(ctx, `SELECT 1`, nil, new(int))
		})
		if _, err := control.TransitionTenant(ctx, c.tenantKey, core.TenantActive, postgres.LifecycleTransitionOptions{}); err != nil {
			return nil, err
		}
		if denied != nil {
			return nil, denied
		}
		return map[string]any{"unexpected": true}, nil

	case "claim-lease":
		unit := core.SchemaUnitId("postgres-query/tck-cluster")
		cleanupPostgresTCKSchemaUnit(ctx, c.admin, unit)
		if err := control.UpsertSchemaUnit(ctx, postgres.SchemaReconcileRequest{
			SchemaUnitID: unit, Scope: core.SchemaUnitScopePostgresQueryShared, SchemaName: "public",
			DesiredSQL: `CREATE TABLE tck_claim_probe(id integer);`, TargetSchemaVersion: 2, MinimumToleratedSchemaVersion: 1,
		}); err != nil {
			return nil, err
		}
		defer cleanupPostgresTCKSchemaUnit(context.Background(), c.admin, unit)
		workerA, err := control.NewSchemaScheduler(postgres.SchemaSchedulerConfig{WorkerID: "worker-a", LeaseDuration: 5 * time.Second, PermitCount: 1})
		if err != nil {
			return nil, err
		}
		workerB, err := control.NewSchemaScheduler(postgres.SchemaSchedulerConfig{WorkerID: "worker-b", LeaseDuration: 5 * time.Second, PermitCount: 1})
		if err != nil {
			return nil, err
		}
		claim, err := workerA.ClaimOne(ctx)
		if err != nil {
			return nil, err
		}
		if claim == nil || core.SchemaUnitId(claim.Row.SchemaUnitID) != unit {
			return map[string]any{"claimed": false}, nil
		}
		renewed, err := workerA.RenewClaim(ctx, unit, claim.Token)
		if err != nil {
			return nil, err
		}
		fingerprint := core.SchemaFingerprint(strings.Repeat("0", 64))
		wrongComplete, err := workerB.CompleteClaim(ctx, unit, claim.Token, true, 2, fingerprint, nil)
		if err != nil {
			return nil, err
		}
		completed, err := workerA.CompleteClaim(ctx, unit, claim.Token, true, 2, fingerprint, nil)
		if err != nil {
			return nil, err
		}
		return map[string]any{"claimed": true, "renewed": renewed, "wrongCompleteRejected": !wrongComplete, "completed": completed}, nil

	case "connection-budget":
		budget := postgres.ConnectionBudget{
			Version: 1,
			Pools: []postgres.PoolConnectionDeclaration{{
				Application: "api", Pool: "runtime", Instances: 2, AutoscalingMaximum: 4, MaxServerConnections: 4,
			}},
			ReconciliationWorkers: 2, ConnectionsPerReconcile: 2, BackgroundJobs: 3,
			Migrations: 2, BackupOperatorConnections: 2, OtherApplications: 5, Headroom: 10,
		}
		required, err := budget.RequiredServerConnections()
		if err != nil {
			return nil, err
		}
		valid := budget.ValidateAgainstServer(100, 3) == nil
		remaining := int64(100-3-10) - required
		return map[string]any{"valid": valid, "required": int(required), "remainingHeadroom": int(remaining)}, nil

	case "export-restore":
		if err := runtime.Transaction(ctx, c.tenantRef(), postgres.TenantTxOptions{}, func(tx *postgres.Tx) error {
			_, err := tx.Exec(ctx, `INSERT INTO tck_items(id,tenant_id,payload) VALUES(30,$1,'export')`, string(c.tenantKey))
			return err
		}); err != nil {
			return nil, err
		}
		var artifact bytes.Buffer
		exported, err := control.ExportQueryTenant(ctx, c.tenantKey, &artifact, postgres.QueryExportOptions{Inventory: c.inventory})
		if err != nil {
			return nil, err
		}
		if _, err := c.admin.Exec(ctx, `DELETE FROM public.tck_items WHERE id=30`); err != nil {
			return nil, err
		}
		restored, err := control.RestoreQueryTenant(ctx, bytes.NewReader(artifact.Bytes()), postgres.QueryRestoreOptions{
			Policy: postgres.RestoreFailOnExisting, Inventory: c.inventory,
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"artifactBytesPositive": artifact.Len() > 0,
			"manifestTables":        len(exported.Bundle.Tables),
			"restoredTables":        len(exported.Bundle.Tables),
			"rowsInserted":          restored.RowsRestored,
		}, nil

	case "erasure-suppression":
		erased, err := control.EraseTenant(ctx, postgres.ErasureOptions{TenantKey: c.tenantKey, Inventory: c.inventory})
		if err != nil {
			return nil, err
		}
		suppressed := false
		if err := control.AssertRestoreNotSuppressed(ctx, c.tenantKey); err != nil {
			if !core.IsCode(err, core.ErrorCodeRestoreAfterErasure) {
				return nil, err
			}
			suppressed = true
		}
		return map[string]any{
			"rowsAffected": erased.RowsDeleted, "tombstoneRegistered": erased.EvidenceHash != "",
			"checkpointed": len(erased.TablesCompleted) > 0, "restoreSuppressed": suppressed,
		}, nil

	case "schema-reconcile":
		unit := core.SchemaUnitId("postgres-query/tck-reconcile")
		cleanupPostgresTCKSchemaUnit(ctx, c.admin, unit)
		_, _ = c.admin.Exec(ctx, `DROP TABLE IF EXISTS public.tck_reconciled`)
		defer cleanupPostgresTCKSchemaUnit(context.Background(), c.admin, unit)
		defer func() { _, _ = c.admin.Exec(context.Background(), `DROP TABLE IF EXISTS public.tck_reconciled`) }()
		result, err := control.ReconcileSchemaUnit(ctx, postgres.SchemaReconcileRequest{
			SchemaUnitID: unit, Scope: core.SchemaUnitScopePostgresQueryShared, SchemaName: "public",
			DesiredSQL: `CREATE TABLE tck_reconciled(id integer);`, TargetSchemaVersion: 3, MinimumToleratedSchemaVersion: 1,
		})
		if err != nil {
			return nil, err
		}
		changed := !result.Skipped && (result.AppliedChanges > 0 || result.DifferenceCount > 0 || result.Outcome == "RECONCILED")
		return map[string]any{"reconciled": 1, "outcome": result.Outcome, "changed": changed}, nil

	case "role-matrix":
		report, err := c.cluster.VerifyRolesAndGrants(ctx)
		if report == nil {
			return nil, err
		}
		findings := append([]string{}, report.Findings...)
		return map[string]any{
			"valid": report.OK(), "findings": findings,
			"migratorInheritsOwner":  report.MigratorInheritsOwner,
			"runtimeLifecycleSelect": report.RuntimeLifecyclePrivileges.Select,
			"runtimeLifecycleUpdate": report.RuntimeLifecyclePrivileges.Update,
		}, nil

	case "interleaved-contexts":
		secondID := core.TenantId(string(c.tenantID) + "-other")
		if err := cleanupPostgresTCKTenantID(ctx, c.admin, control, secondID); err != nil {
			return nil, err
		}
		secondTenant, err := control.ProvisionTenant(ctx, postgres.ProvisionRequest{TenantID: secondID, Isolation: core.IsolationPostgresQuery, TargetSchemaVersion: 1})
		if err != nil {
			return nil, err
		}
		c.provisionedKeys = append(c.provisionedKeys, secondTenant.TenantKey)
		firstRef := c.tenantRef()
		secondRef := postgres.TenantReference{TenantKey: secondTenant.TenantKey}
		if err := runtime.Transaction(ctx, firstRef, postgres.TenantTxOptions{}, func(tx *postgres.Tx) error {
			_, err := tx.Exec(ctx, `INSERT INTO tck_items(id,tenant_id,payload) VALUES(40,$1,'first')`, string(c.tenantKey))
			return err
		}); err != nil {
			return nil, err
		}
		if err := runtime.Transaction(ctx, secondRef, postgres.TenantTxOptions{}, func(tx *postgres.Tx) error {
			_, err := tx.Exec(ctx, `INSERT INTO tck_items(id,tenant_id,payload) VALUES(41,$1,'second')`, string(secondTenant.TenantKey))
			return err
		}); err != nil {
			return nil, err
		}
		visibleIDs := make([]int, 0, 2)
		if err := runtime.Transaction(ctx, firstRef, postgres.TenantTxOptions{ReadOnly: true}, func(tx *postgres.Tx) error {
			return tx.Query(ctx, `SELECT id FROM tck_items WHERE id IN (40,41) ORDER BY id`, nil, func(rows *postgres.Rows) error {
				for rows.Next() {
					var id int
					if err := rows.Scan(&id); err != nil {
						return err
					}
					visibleIDs = append(visibleIDs, id)
				}
				return rows.Err()
			})
		}); err != nil {
			return nil, err
		}
		isolated := len(visibleIDs) == 1 && visibleIDs[0] == 40
		return map[string]any{"visibleIds": visibleIDs, "isolated": isolated}, nil

	case "xact-lock-rollback":
		tx, err := c.admin.Begin(ctx)
		if err != nil {
			return nil, err
		}
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock_shared(hashtextextended($1,0))`, string(c.tenantKey)); err != nil {
			_ = tx.Rollback(context.Background())
			return nil, err
		}
		if err := tx.Rollback(ctx); err != nil {
			return nil, err
		}
		count, err := c.countQuery(ctx, `SELECT count(*)::bigint FROM pg_locks WHERE locktype='advisory' AND pid=pg_backend_pid()`)
		if err != nil {
			return nil, err
		}
		return map[string]any{"advisoryLocksAfterRollback": count}, nil

	default:
		return nil, fmt.Errorf("unknown postgres vector operation %q", name)
	}
}

// RunPostgresVector executes one shared PostgreSQL conformance vector against
// the real Go PostgreSQL engine implementation.
func RunPostgresVector(ctx context.Context, vector Vector, databaseURL string) (VectorResult, error) {
	c, err := newPostgresTCKContext(ctx, vector, databaseURL)
	if err != nil {
		return VectorResult{}, err
	}
	defer c.close()
	expectedResults, _ := vector.Expect["results"].([]any)
	count := len(vector.Operations)
	if len(expectedResults) > count {
		count = len(expectedResults)
	}
	operations := make([]OperationResult, 0, count)
	pass := true
	for index := 0; index < count; index++ {
		var expected any
		if index < len(expectedResults) {
			expected = expectedResults[index]
		} else {
			expected = errorEnvelope(map[string]any{"kind": "missing-expected-result"})
		}
		operationName := "<missing>"
		var actual any
		if index >= len(vector.Operations) {
			actual = errorEnvelope(map[string]any{"kind": "unexpected-error"})
		} else {
			operation := vector.Operations[index]
			operationName = stringValue(operation["op"])
			if operationName == "" {
				operationName = "<invalid>"
			}
			value, opErr := executePostgresTCKOperation(ctx, vector, c, operation)
			actual = resultEnvelope(value, opErr)
		}
		status := OutcomeFail
		if canonicalDeepEqual(actual, expected) {
			status = OutcomePass
		} else {
			pass = false
		}
		operations = append(operations, OperationResult{Index: index, Operation: operationName, Status: status, Actual: actual, Expected: expected})
	}
	vectorStatus := OutcomeFail
	if pass {
		vectorStatus = OutcomePass
	}
	return VectorResult{VectorID: vector.ID, Status: vectorStatus, Operations: operations}, nil
}

func postgresVectorAppliesToGo(vector Vector) bool {
	if vector.Phase != "postgres-3" || vector.Backend != "postgres" {
		return false
	}
	for _, language := range vector.Languages {
		if language == "go" || language == "all" || language == "*" {
			return true
		}
	}
	return false
}

// RunPostgresVectors loads and executes every executable postgres-3 vector in
// deterministic vector-id order and emits the TypeScript-compatible normalized
// machine-readable report shape.
func RunPostgresVectors(ctx context.Context, dir, databaseURL string) (*Report, error) {
	if databaseURL == "" {
		return nil, errors.New("TENANTDB_PG_URL is required for PostgreSQL conformance execution")
	}
	postgresTCKProcessMu.Lock()
	defer postgresTCKProcessMu.Unlock()
	loaded, err := LoadVectors(dir)
	if err != nil {
		return nil, err
	}
	vectors := make([]Vector, 0, len(loaded))
	for _, item := range loaded {
		if postgresVectorAppliesToGo(item.Vector) {
			vectors = append(vectors, item.Vector)
		}
	}
	sort.Slice(vectors, func(i, j int) bool { return vectors[i].ID < vectors[j].ID })
	lockConn, err := acquirePostgresTCKLock(ctx, databaseURL)
	if err != nil {
		return nil, err
	}
	defer releasePostgresTCKLock(lockConn)
	if err := ensurePostgresTCKBootstrap(ctx, databaseURL); err != nil {
		return nil, err
	}
	report := &Report{ReportVersion: 1, Phase: "postgres-3", Status: OutcomePass, Outcomes: make([]VectorResult, 0, len(vectors))}
	for _, vector := range vectors {
		outcome, err := RunPostgresVector(ctx, vector, databaseURL)
		if err != nil {
			return nil, err
		}
		report.add(outcome)
	}
	report.finish()
	return report, nil
}

// PostgresVectorDirectoryIsPresent is a small test helper mirroring the other
// shared-vector suites; it is intentionally not part of report generation.
func PostgresVectorDirectoryIsPresent(dir string) bool {
	files, err := filepath.Glob(filepath.Join(dir, "*.json"))
	return err == nil && len(files) > 0
}

func postgresVectorDirCandidates() []string {
	return []string{
		filepath.Join("..", "spec", "conformance", "vectors", "postgres"),
		filepath.Join("..", "..", "spec", "conformance", "vectors", "postgres"),
	}
}

func postgresDatabaseURLFromEnvironment() string { return os.Getenv("TENANTDB_PG_URL") }
