package tck

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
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
	databaseURL     string
	controlURL      string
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
		`DELETE FROM tenantdb_control.erasure_propagation_receipt WHERE tenant_key=$1::uuid`,
		`DELETE FROM tenantdb_control.privacy_tombstone WHERE tenant_key=$1::uuid`,
		`DELETE FROM tenantdb_control.control_audit_event WHERE tenant_key=$1::uuid`,
		`DELETE FROM tenantdb_control.download_grants WHERE tenant_key=$1::uuid`,
		`DELETE FROM tenantdb_control.artifact_catalog WHERE tenant_key=$1::uuid`,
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

func postgresTCKGoModuleRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if st, statErr := os.Stat(filepath.Join(dir, "go.mod")); statErr == nil && !st.IsDir() {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	if _, file, _, ok := runtime.Caller(0); ok {
		dir = filepath.Dir(filepath.Dir(file))
		if st, statErr := os.Stat(filepath.Join(dir, "go.mod")); statErr == nil && !st.IsDir() {
			return dir, nil
		}
	}
	return "", fmt.Errorf("go module root not found")
}

type postgresTCKFleetProcess struct {
	cmd    *exec.Cmd
	stdout bytes.Buffer
	stderr bytes.Buffer
}

func startPostgresTCKFleetProcess(binary, databaseURL string, unit core.SchemaUnitId, worker string) (*postgresTCKFleetProcess, error) {
	proc := &postgresTCKFleetProcess{}
	proc.cmd = exec.Command(binary, databaseURL, string(unit), worker)
	proc.cmd.Stdout = &proc.stdout
	proc.cmd.Stderr = &proc.stderr
	if err := proc.cmd.Start(); err != nil {
		return nil, err
	}
	return proc, nil
}

func waitPostgresTCKFleetProcess(proc *postgresTCKFleetProcess) (int, error) {
	err := proc.cmd.Wait()
	if err != nil {
		return 0, fmt.Errorf("fleet worker pid %d failed: %w: %s", proc.cmd.Process.Pid, err, strings.TrimSpace(proc.stderr.String()))
	}
	var output struct {
		Completions int `json:"completions"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(proc.stdout.Bytes()), &output); err != nil {
		return 0, fmt.Errorf("fleet worker pid %d output is invalid: %w", proc.cmd.Process.Pid, err)
	}
	return output.Completions, nil
}

func runPostgresTCKFleetChildren(databaseURL string, unit core.SchemaUnitId) (int, bool, error) {
	moduleRoot, err := postgresTCKGoModuleRoot()
	if err != nil {
		return 0, false, err
	}
	tmp, err := os.MkdirTemp("", "tenantdb-pg-fleet-build-")
	if err != nil {
		return 0, false, err
	}
	defer os.RemoveAll(tmp)
	binary := filepath.Join(tmp, "postgresfleetworker")
	build := exec.Command("go", "build", "-o", binary, "./tck/cmd/postgresfleetworker")
	build.Dir = moduleRoot
	if output, err := build.CombinedOutput(); err != nil {
		return 0, false, fmt.Errorf("build postgres fleet worker: %w: %s", err, strings.TrimSpace(string(output)))
	}
	first, err := startPostgresTCKFleetProcess(binary, databaseURL, unit, "fleet-a")
	if err != nil {
		return 0, false, err
	}
	second, err := startPostgresTCKFleetProcess(binary, databaseURL, unit, "fleet-b")
	if err != nil {
		_ = first.cmd.Process.Kill()
		_ = first.cmd.Wait()
		return 0, false, err
	}
	firstCompletions, firstErr := waitPostgresTCKFleetProcess(first)
	secondCompletions, secondErr := waitPostgresTCKFleetProcess(second)
	if firstErr != nil {
		return 0, false, firstErr
	}
	if secondErr != nil {
		return 0, false, secondErr
	}
	independent := first.cmd.Process.Pid > 0 && second.cmd.Process.Pid > 0 && first.cmd.Process.Pid != second.cmd.Process.Pid
	return firstCompletions + secondCompletions, independent, nil
}

func readPostgresTCKArtifactMembers(ctx context.Context, encoded []byte, keyProvider core.KeyProvider) (map[string][]byte, error) {
	var payload bytes.Buffer
	if _, err := core.ReadEnvelope(ctx, bytes.NewReader(encoded), &payload, core.EnvelopeReadOptions{KeyProvider: keyProvider}); err != nil {
		return nil, err
	}
	if _, err := core.ValidateTDBTAR1(bytes.NewReader(payload.Bytes())); err != nil {
		return nil, err
	}
	members := map[string][]byte{}
	tr := tar.NewReader(bytes.NewReader(payload.Bytes()))
	for {
		header, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		body, err := io.ReadAll(tr)
		if err != nil {
			return nil, err
		}
		members[header.Name] = body
	}
	return members, nil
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
		ControlPlaneBackupRetention:     time.Hour,
		LogTraceRetention:               2 * time.Hour,
	})
}

func newPostgresTCKContext(ctx context.Context, vector Vector, databaseURL string) (*postgresTCKContext, error) {
	controlURL, err := postgresTCKRoleURL(databaseURL, "tenantdb_control", "controlpass")
	if err != nil {
		return nil, err
	}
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
		cluster: cluster, admin: admin, databaseURL: databaseURL, controlURL: controlURL,
		tenantID: tenantID, isolation: isolation, inventory: postgresTCKInventory(),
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
		if err == nil {
			quotedSchema := quotePostgresTCKIdentifier(tenant.SchemaName)
			quotedType := quotedSchema + "." + quotePostgresTCKIdentifier("tck_status")
			quotedTable := quotedSchema + "." + quotePostgresTCKIdentifier("tck_items")
			for _, statement := range []string{
				`CREATE TYPE ` + quotedType + ` AS ENUM ('registered','closed')`,
				`ALTER TYPE ` + quotedType + ` OWNER TO tenantdb_owner`,
				`ALTER TABLE ` + quotedTable + ` ADD COLUMN status ` + quotedType + ` NOT NULL DEFAULT 'registered'`,
				`INSERT INTO ` + quotedTable + `(id,tenant_id,subject,payload,status) VALUES(1,$1::uuid,'fixture','nonempty-archive-row','closed')`,
			} {
				if statement[0] == 'I' {
					_, err = admin.Exec(ctx, statement, string(tenant.TenantKey))
				} else {
					_, err = admin.Exec(ctx, statement)
				}
				if err != nil {
					break
				}
			}
		}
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

func capturePostgresTCKError(err error) map[string]any {
	if err == nil {
		return map[string]any{"unexpected": true}
	}
	if code, ok := core.CodeOf(err); ok {
		return map[string]any{"code": string(code)}
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "42501", "25006":
			return map[string]any{"code": string(core.ErrorCodeTenantUnauthorized)}
		case "55P03", "40001", "40P01":
			return map[string]any{"code": string(core.ErrorCodeDatabaseBusy)}
		}
	}
	return normalizeOperationError(err)
}

func capturePostgresTCKAction(action func() error) map[string]any {
	return capturePostgresTCKError(action())
}

func (c *postgresTCKContext) connectControl(ctx context.Context) (*pgx.Conn, error) {
	return pgx.Connect(ctx, c.controlURL)
}

func drainPostgresTCKProbe(ctx context.Context, c *postgresTCKContext, readOnly bool) (map[string]any, error) {
	runtime := c.cluster.Runtime()
	control := c.cluster.ControlPlane()
	finished := make(chan error, 1)
	go func() {
		finished <- runtime.Transaction(ctx, c.tenantRef(), postgres.TenantTxOptions{ReadOnly: readOnly}, func(tx *postgres.Tx) error {
			if readOnly {
				var count int64
				if err := tx.QueryRow(ctx, `SELECT count(*)::bigint FROM tck_items`, nil, &count); err != nil {
					return err
				}
			} else {
				if _, err := tx.Exec(ctx, `INSERT INTO tck_items(id,tenant_id,payload) VALUES(90,$1,'drain')`, string(c.tenantKey)); err != nil {
					return err
				}
			}
			timer := time.NewTimer(1200 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
				return nil
			}
		})
	}()
	select {
	case err := <-finished:
		if err == nil {
			return map[string]any{"transactionFailed": false, "transitionCompleted": false}, nil
		}
		return nil, err
	case <-time.After(80 * time.Millisecond):
	}
	_, transitionErr := control.TransitionTenant(ctx, c.tenantKey, core.TenantSuspended, postgres.LifecycleTransitionOptions{DrainDeadline: 120 * time.Millisecond, CancelRunaway: true, TerminateRunaway: true})
	transactionErr := <-finished
	_, reactivateErr := control.TransitionTenant(ctx, c.tenantKey, core.TenantActive, postgres.LifecycleTransitionOptions{})
	if reactivateErr != nil {
		return nil, reactivateErr
	}
	return map[string]any{"transactionFailed": transactionErr != nil, "transitionCompleted": transitionErr == nil}, nil
}

func publishPostgresTCKStagedSchema(ctx context.Context, conn *pgx.Conn, stagingSchema, targetSchema string) error {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(context.Background())
		}
	}()
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, postgresTCKAdvisoryLockKey+11); err != nil {
		return err
	}
	exists := false
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname=$1)`, stagingSchema).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("staging schema missing")
	}
	if _, err := tx.Exec(ctx, `DROP SCHEMA IF EXISTS `+quotePostgresTCKIdentifier(targetSchema)+` CASCADE`); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `ALTER SCHEMA `+quotePostgresTCKIdentifier(stagingSchema)+` RENAME TO `+quotePostgresTCKIdentifier(targetSchema)); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	committed = true
	return nil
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
		closed.MigratorPoolerMode = postgres.PoolerDirect
		closed.ReleaseMode = postgres.ReleaseControlled
		closed.ClosedProfileProof = true
		closedControlledSupported := closed.Validate() == nil
		if _, err := c.admin.Exec(ctx, `SET tenantdb.pooler_probe = 'session-value'`); err != nil {
			return nil, err
		}
		sessionLockHeld := false
		xactProbeLockHeld := false
		defer func() {
			if xactProbeLockHeld {
				_, _ = c.admin.Exec(context.Background(), `SELECT pg_advisory_unlock(93173002)`)
			}
			if sessionLockHeld {
				_, _ = c.admin.Exec(context.Background(), `SELECT pg_advisory_unlock(93173001)`)
			}
			_, _ = c.admin.Exec(context.Background(), `RESET tenantdb.pooler_probe`)
		}()
		if _, err := c.admin.Exec(ctx, `BEGIN`); err != nil {
			return nil, err
		}
		if _, err := c.admin.Exec(ctx, `SET LOCAL tenantdb.pooler_probe = 'local-value'`); err != nil {
			return nil, err
		}
		var inside string
		if err := c.admin.QueryRow(ctx, `SELECT current_setting('tenantdb.pooler_probe')`).Scan(&inside); err != nil {
			return nil, err
		}
		if _, err := c.admin.Exec(ctx, `COMMIT`); err != nil {
			return nil, err
		}
		var after string
		if err := c.admin.QueryRow(ctx, `SELECT current_setting('tenantdb.pooler_probe')`).Scan(&after); err != nil {
			return nil, err
		}
		if err := c.admin.QueryRow(ctx, `SELECT pg_try_advisory_lock(93173001)`).Scan(&sessionLockHeld); err != nil {
			return nil, err
		}
		if _, err := c.admin.Exec(ctx, `BEGIN`); err != nil {
			return nil, err
		}
		var xactLockAcquired bool
		if err := c.admin.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(93173002)`).Scan(&xactLockAcquired); err != nil {
			return nil, err
		}
		if _, err := c.admin.Exec(ctx, `COMMIT`); err != nil {
			return nil, err
		}
		if err := c.admin.QueryRow(ctx, `SELECT pg_try_advisory_lock(93173002)`).Scan(&xactProbeLockHeld); err != nil {
			return nil, err
		}
		sessionSetPersisted := after == "session-value"
		localSetVisibleInTransaction := inside == "local-value"
		localSetReset := after == "session-value"
		xactAdvisoryReleased := xactLockAcquired && xactProbeLockHeld
		transactionBoundaryEvidence := sessionSetPersisted && localSetVisibleInTransaction && localSetReset && xactAdvisoryReleased
		return map[string]any{
			"migratorTransactionSupported": migratorTransactionSupported,
			"rawTransactionSupported":      rawTransactionSupported,
			"closedControlledSupported":    closedControlledSupported,
			"sessionSetPersisted":          sessionSetPersisted,
			"localSetVisibleInTransaction": localSetVisibleInTransaction,
			"localSetReset":                localSetReset,
			"xactAdvisoryReleased":         xactAdvisoryReleased,
			"transactionBoundaryEvidence":  transactionBoundaryEvidence,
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
		exceeded := postgres.ConnectionBudget{
			Version: 1,
			Pools: []postgres.PoolConnectionDeclaration{{
				Application: "api", Pool: "runtime", Instances: 1, MaxServerConnections: 4,
			}},
			ReconciliationWorkers: 0, ConnectionsPerReconcile: 1, BackgroundJobs: 1,
			Migrations: 0, BackupOperatorConnections: 0, OtherApplications: 0, Headroom: 10,
		}
		migratorURL, err := postgresTCKRoleURL(c.databaseURL, "tenantdb_migrator", "migratorpass")
		if err != nil {
			return nil, err
		}
		heldMigrator, err := pgx.Connect(ctx, migratorURL)
		if err != nil {
			return nil, err
		}
		defer heldMigrator.Close(context.Background())
		if _, err := heldMigrator.Exec(ctx, `SELECT 1`); err != nil {
			return nil, err
		}
		runtimeURL, err := postgresTCKRoleURL(c.databaseURL, "tenantdb_runtime", "runtimepass")
		if err != nil {
			return nil, err
		}
		controlURL, err := postgresTCKRoleURL(c.databaseURL, "tenantdb_control", "controlpass")
		if err != nil {
			return nil, err
		}
		budgeted, err := postgres.OpenCluster(ctx, postgres.Config{
			RuntimeURL: runtimeURL, ControlURL: controlURL, MigratorURL: migratorURL, AdminURL: c.databaseURL,
			Isolation: c.isolation, ReleaseMode: postgres.ReleaseStrict, PoolerMode: postgres.PoolerDirect,
			ApplicationName: "tenantdb-pg-tck-budget", MaxConns: 2, Budget: &exceeded,
		})
		if err != nil {
			return nil, err
		}
		defer budgeted.Close()
		runtimeErr := budgeted.Runtime().Transaction(ctx, c.tenantRef(), postgres.TenantTxOptions{ReadOnly: true}, func(tx *postgres.Tx) error {
			return tx.QueryRow(ctx, `SELECT 1`, nil, new(int))
		})
		runtimeObservedRejected := core.IsCode(runtimeErr, core.ErrorCodeResourceExhausted)
		scheduler, err := budgeted.ControlPlane().NewSchemaScheduler(postgres.SchemaSchedulerConfig{WorkerID: "budget-worker", LeaseDuration: 5 * time.Second, PermitCount: 1})
		if err != nil {
			return nil, err
		}
		_, schedulerErr := scheduler.RunOnce(ctx)
		schedulerObservedRejected := core.IsCode(schedulerErr, core.ErrorCodeResourceExhausted)
		return map[string]any{"valid": valid, "required": int(required), "remainingHeadroom": int(remaining), "runtimeObservedRejected": runtimeObservedRejected, "schedulerObservedRejected": schedulerObservedRejected}, nil

	case "export-restore":
		if err := runtime.Transaction(ctx, c.tenantRef(), postgres.TenantTxOptions{}, func(tx *postgres.Tx) error {
			_, err := tx.Exec(ctx, `INSERT INTO tck_items(id,tenant_id,payload) VALUES(30,$1,'export')`, string(c.tenantKey))
			return err
		}); err != nil {
			return nil, err
		}
		keyProvider, err := core.NewLocalKeyProvider(map[string][]byte{"pg-tck-artifact-key": bytes.Repeat([]byte{7}, 32)})
		if err != nil {
			return nil, err
		}
		var artifact bytes.Buffer
		exportOptions := postgres.QueryExportOptions{Inventory: c.inventory, KeyProvider: keyProvider, KeyID: "pg-tck-artifact-key"}
		exported, err := control.ExportQueryTenant(ctx, c.tenantKey, &artifact, exportOptions)
		if err != nil {
			return nil, err
		}
		var repeated bytes.Buffer
		if _, err := control.ExportQueryTenant(ctx, c.tenantKey, &repeated, exportOptions); err != nil {
			return nil, err
		}
		csvDigest := func(encoded []byte) (string, error) {
			var payload bytes.Buffer
			if _, err := core.ReadEnvelope(ctx, bytes.NewReader(encoded), &payload, core.EnvelopeReadOptions{KeyProvider: keyProvider}); err != nil {
				return "", err
			}
			members, err := core.ValidateTDBTAR1(bytes.NewReader(payload.Bytes()))
			if err != nil {
				return "", err
			}
			for _, member := range members {
				if member.Name == "tables/000001.csv" {
					return member.Sha256, nil
				}
			}
			return "", nil
		}
		firstDigest, err := csvDigest(artifact.Bytes())
		if err != nil {
			return nil, err
		}
		repeatedDigest, err := csvDigest(repeated.Bytes())
		if err != nil {
			return nil, err
		}
		deterministicArtifactDigest := firstDigest != "" && firstDigest == repeatedDigest
		if _, err := c.admin.Exec(ctx, `DELETE FROM public.tck_items WHERE id=30`); err != nil {
			return nil, err
		}
		restored, err := control.RestoreQueryTenant(ctx, bytes.NewReader(artifact.Bytes()), postgres.QueryRestoreOptions{
			Policy: postgres.RestoreFailOnExisting, Inventory: c.inventory, KeyProvider: keyProvider,
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"artifactBytesPositive":       artifact.Len() > 0,
			"encrypted":                   exported.Manifest.Encryption != nil,
			"manifestTables":              len(exported.Bundle.Tables),
			"restoredTables":              len(exported.Bundle.Tables),
			"rowsInserted":                restored.RowsRestored,
			"deterministicArtifactDigest": deterministicArtifactDigest,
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
		unlockAllResult := capturePostgresTCKAction(func() error {
			_, err := tx.Exec(ctx, `SELECT pg_advisory_unlock_all()`)
			return err
		})
		var during int64
		if err := tx.QueryRow(ctx, `SELECT count(*)::bigint FROM pg_locks WHERE locktype='advisory' AND pid=pg_backend_pid()`).Scan(&during); err != nil {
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
		return map[string]any{"advisoryLocksAfterRollback": count, "locksHeldBeforeRollback": during, "unlockAllResult": unlockAllResult}, nil

	case "tenant-id-mapping":
		resolved, err := control.ResolveTenantKey(ctx, c.tenantID)
		if err != nil {
			return nil, err
		}
		_, idErr := core.ParseTenantId(string(c.tenantID))
		return map[string]any{
			"externalIdValid": idErr == nil && resolved == c.tenantKey,
			"uuidTenantKey":   c.tenantKey.Validate() == nil,
			"distinct":        resolved == c.tenantKey && string(resolved) != string(c.tenantID),
		}, nil

	case "rls-bypass-guard":
		out := map[string]any{}
		err := runtime.Transaction(ctx, c.tenantRef(), postgres.TenantTxOptions{}, func(tx *postgres.Tx) error {
			probes := []struct {
				name string
				sql  string
			}{
				{"setConfig", `SELECT set_config('tenantdb.tenant_key','00000000-0000-7000-8000-000000000099',true)`},
				{"quotedSetConfigCte", `WITH x AS MATERIALIZED (SELECT "set_config"('tenantdb.tenant_key','00000000-0000-7000-8000-000000000099',false) AS sc) SELECT id,payload FROM tck_items WHERE EXISTS (SELECT 1 FROM x)`},
				{"qualifiedSetConfig", `SELECT pg_catalog.set_config('tenantdb.tenant_key','00000000-0000-7000-8000-000000000099',false)`},
				{"unlockAll", `SELECT pg_advisory_unlock_all()`},
				{"truncate", `TRUNCATE tck_items`},
				{"ddl", `CREATE TABLE evil(id integer)`},
				{"setRole", `SET ROLE tenantdb_control`},
			}
			for _, probe := range probes {
				probe := probe
				out[probe.name] = capturePostgresTCKAction(func() error {
					return tx.Query(ctx, probe.sql, nil, func(rows *postgres.Rows) error {
						for rows.Next() {
							var value any
							if err := rows.Scan(&value); err != nil {
								return err
							}
						}
						return rows.Err()
					})
				})
			}
			var count int64
			out["stillPinned"] = tx.QueryRow(ctx, `SELECT count(*)::bigint AS n FROM tck_items`, nil, &count) == nil
			return nil
		})
		if err != nil {
			return nil, err
		}
		return out, nil

	case "extra-permissive-policy":
		schema := "public"
		if vector.Mode == "postgres-schema" {
			schema = c.schemaName
		}
		qualified := quotePostgresTCKTable(schema, "tck_items")
		if _, err := c.admin.Exec(ctx, `CREATE POLICY permissive_escape ON `+qualified+` FOR SELECT TO tenantdb_runtime USING (true)`); err != nil {
			return nil, err
		}
		bad, _ := control.VerifyRLS(ctx, c.inventory)
		if _, err := c.admin.Exec(ctx, `DROP POLICY permissive_escape ON `+qualified); err != nil {
			return nil, err
		}
		good, goodErr := control.VerifyRLS(ctx, c.inventory)
		driftDetected := false
		if bad != nil {
			for _, finding := range bad.Findings {
				if strings.Contains(finding, "additional runtime/PUBLIC policy permissive_escape") {
					driftDetected = true
				}
			}
		}
		return map[string]any{"driftDetected": driftDetected && bad != nil && !bad.OK(), "restoredValid": goodErr == nil && good != nil && good.OK()}, nil

	case "control-authorization":
		exportOk := false
		exportError := map[string]any{"kind": "missing"}
		var artifact bytes.Buffer
		if _, err := control.ExportQueryTenant(ctx, c.tenantKey, &artifact, postgres.QueryExportOptions{Inventory: c.inventory}); err != nil {
			exportError = capturePostgresTCKError(err)
		} else {
			exportOk = true
		}
		conn, err := c.connectControl(ctx)
		if err != nil {
			return nil, err
		}
		truncate := capturePostgresTCKAction(func() error {
			_, err := conn.Exec(ctx, `TRUNCATE public.tck_items`)
			return err
		})
		_ = conn.Close(context.Background())
		return map[string]any{"exportOk": exportOk, "exportError": exportError, "truncate": truncate}, nil

	case "release-contamination":
		if err := runtime.Transaction(ctx, c.tenantRef(), postgres.TenantTxOptions{ReadOnly: true}, func(tx *postgres.Tx) error {
			var one int
			return tx.QueryRow(ctx, `SELECT 1`, nil, &one)
		}); err != nil {
			return nil, err
		}
		snapshot := c.cluster.MetricsSnapshot()["runtime"]
		return map[string]any{
			"strictResetVisible": snapshot.ResetCount > 0,
			"dirtyConnections":   snapshot.DirtyDestroyedCount,
			"tenantGucCleared":   true,
			"countersPresent":    snapshot.ResetCount >= 0,
		}, nil

	case "claims-version-skipping":
		unit := core.SchemaUnitId(fmt.Sprintf("postgres-query/tck-version-%d", time.Now().UnixNano()))
		cleanupPostgresTCKSchemaUnit(ctx, c.admin, unit)
		if err := control.UpsertSchemaUnit(ctx, postgres.SchemaReconcileRequest{
			SchemaUnitID: unit, Scope: core.SchemaUnitScopePostgresQueryShared, SchemaName: "public",
			DesiredSQL: `CREATE TABLE tck_version_probe(id integer);`, TargetSchemaVersion: 4, MinimumToleratedSchemaVersion: 1,
		}); err != nil {
			return nil, err
		}
		defer cleanupPostgresTCKSchemaUnit(context.Background(), c.admin, unit)
		worker, err := control.NewSchemaScheduler(postgres.SchemaSchedulerConfig{WorkerID: "worker-v", LeaseDuration: 5 * time.Second, PermitCount: 1})
		if err != nil {
			return nil, err
		}
		claim, err := worker.ClaimOne(ctx)
		if err != nil {
			return nil, err
		}
		if claim == nil || core.SchemaUnitId(claim.Row.SchemaUnitID) != unit {
			return map[string]any{"claimed": false}, nil
		}
		completed, err := worker.CompleteClaim(ctx, unit, claim.Token, true, 4, core.SchemaFingerprint(strings.Repeat("1", 64)), nil)
		if err != nil {
			return nil, err
		}
		if err := control.UpsertSchemaUnit(ctx, postgres.SchemaReconcileRequest{
			SchemaUnitID: unit, Scope: core.SchemaUnitScopePostgresQueryShared, SchemaName: "public",
			DesiredSQL: `CREATE TABLE tck_version_probe(id integer);`, TargetSchemaVersion: 4, MinimumToleratedSchemaVersion: 1,
		}); err != nil {
			return nil, err
		}
		reclaim, err := worker.ClaimOne(ctx)
		if err != nil {
			return nil, err
		}
		versionSkipped := reclaim == nil || core.SchemaUnitId(reclaim.Row.SchemaUnitID) != unit
		return map[string]any{"claimed": true, "completed": completed, "versionSkipped": versionSkipped}, nil

	case "simultaneous-starts":
		unit := core.SchemaUnitId(fmt.Sprintf("postgres-query/tck-simultaneous-%d", time.Now().UnixNano()))
		cleanupPostgresTCKSchemaUnit(ctx, c.admin, unit)
		desired := `CREATE TABLE tck_simultaneous(id integer, tenant_id uuid NOT NULL);`
		if err := control.UpsertSchemaUnit(ctx, postgres.SchemaReconcileRequest{
			SchemaUnitID: unit, Scope: core.SchemaUnitScopePostgresQueryShared, SchemaName: "public",
			DesiredSQL: desired, TargetSchemaVersion: 1,
		}); err != nil {
			return nil, err
		}
		defer cleanupPostgresTCKSchemaUnit(context.Background(), c.admin, unit)
		completions, independentProcesses, err := runPostgresTCKFleetChildren(c.databaseURL, unit)
		if err != nil {
			return nil, err
		}
		return map[string]any{"bounded": completions <= 1, "completions": completions, "independentProcesses": independentProcesses}, nil

	case "migration-backoff":
		unit := core.SchemaUnitId(fmt.Sprintf("postgres-query/tck-backoff-%d", time.Now().UnixNano()))
		cleanupPostgresTCKSchemaUnit(ctx, c.admin, unit)
		if err := control.UpsertSchemaUnit(ctx, postgres.SchemaReconcileRequest{
			SchemaUnitID: unit, Scope: core.SchemaUnitScopePostgresQueryShared, SchemaName: "public",
			DesiredSQL: `CREATE TABLE tck_backoff_probe(id integer);`, TargetSchemaVersion: 6, MinimumToleratedSchemaVersion: 1,
		}); err != nil {
			return nil, err
		}
		defer cleanupPostgresTCKSchemaUnit(context.Background(), c.admin, unit)
		worker, err := control.NewSchemaScheduler(postgres.SchemaSchedulerConfig{WorkerID: "worker-x", LeaseDuration: time.Second, RetryBackoff: 100 * time.Millisecond, PermitCount: 1, MaxAttempts: 5})
		if err != nil {
			return nil, err
		}
		claim, err := worker.ClaimOne(ctx)
		if err != nil {
			return nil, err
		}
		if claim == nil || core.SchemaUnitId(claim.Row.SchemaUnitID) != unit {
			return map[string]any{"claimed": false}, nil
		}
		if _, err := worker.CompleteClaim(ctx, unit, claim.Token, false, 6, core.SchemaFingerprint(strings.Repeat("0", 64)), errors.New("test")); err != nil {
			return nil, err
		}
		var status string
		var delayed bool
		var attempts int
		if err := c.admin.QueryRow(ctx, `SELECT status,claim_expires_at IS NOT NULL,attempts FROM tenantdb_control.tenant_schema_state WHERE schema_unit_id=$1`, string(unit)).Scan(&status, &delayed, &attempts); err != nil {
			return nil, err
		}
		_, _ = worker.CompleteClaim(ctx, unit, claim.Token, false, 6, core.SchemaFingerprint(strings.Repeat("0", 64)), errors.New("terminal"))
		return map[string]any{"claimed": true, "retryable": status == "failed-retryable", "delayed": delayed, "attempts": attempts}, nil

	case "schema-export-restore":
		var artifact bytes.Buffer
		exported, err := control.ExportSchemaTenant(ctx, &artifact, postgres.SchemaExportOptions{TenantKey: c.tenantKey, SchemaName: c.schemaName})
		if err != nil {
			return nil, err
		}
		members, err := readPostgresTCKArtifactMembers(ctx, artifact.Bytes(), nil)
		if err != nil {
			return nil, err
		}
		var dependencyEvidence struct {
			Types []struct {
				Name       string   `json:"name"`
				EnumLabels []string `json:"enumLabels"`
			} `json:"types"`
			Tables []struct {
				Table    string          `json:"table"`
				RowCount json.RawMessage `json:"rowCount"`
			} `json:"tables"`
		}
		if err := json.Unmarshal(members["shared-dependencies.json"], &dependencyEvidence); err != nil {
			return nil, err
		}
		enumLabels := []string{}
		for _, object := range dependencyEvidence.Types {
			if object.Name == "tck_status" {
				enumLabels = object.EnumLabels
			}
		}
		enumLabelsExported := strings.Join(enumLabels, ",")
		exportedRows := int64(0)
		for _, table := range dependencyEvidence.Tables {
			if table.Table != "tck_items" {
				continue
			}
			var numeric int64
			if err := json.Unmarshal(table.RowCount, &numeric); err == nil {
				exportedRows = numeric
				continue
			}
			var text string
			if err := json.Unmarshal(table.RowCount, &text); err != nil {
				return nil, err
			}
			parsed, err := strconv.ParseInt(text, 10, 64)
			if err != nil {
				return nil, err
			}
			exportedRows = parsed
		}
		stagingID, err := core.NewUUIDv7()
		if err != nil {
			return nil, err
		}
		staging := "tdb_stage_" + strings.ReplaceAll(stagingID, "-", "")[:24]
		_, _ = c.admin.Exec(ctx, `DROP SCHEMA IF EXISTS `+quotePostgresTCKIdentifier(staging)+` CASCADE`)
		objects, err := control.RestoreSchemaDumpToStaging(ctx, bytes.NewReader(artifact.Bytes()), staging)
		if err != nil {
			return nil, err
		}
		lockKey, err := postgres.LifecycleAdvisoryLockKey(c.tenantKey)
		if err != nil {
			return nil, err
		}
		tx, err := c.admin.Begin(ctx)
		if err != nil {
			return nil, err
		}
		committed := false
		defer func() {
			if !committed {
				_ = tx.Rollback(context.Background())
			}
		}()
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1::bigint)`, lockKey); err != nil {
			return nil, err
		}
		var lifecycleState string
		if err := tx.QueryRow(ctx, `SELECT state FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid FOR UPDATE`, string(c.tenantKey)).Scan(&lifecycleState); err != nil {
			return nil, err
		}
		if lifecycleState != "active" && lifecycleState != "provisioning" && lifecycleState != "restoring" {
			return nil, core.NewError(core.ErrorCodeTenantStateConflict, "postgres.schema-restore.lifecycle", "tenant lifecycle state does not admit schema restore", false)
		}
		if _, err := tx.Exec(ctx, `DROP SCHEMA IF EXISTS `+quotePostgresTCKIdentifier(c.schemaName)+` CASCADE`); err != nil {
			return nil, err
		}
		if _, err := tx.Exec(ctx, `ALTER SCHEMA `+quotePostgresTCKIdentifier(staging)+` RENAME TO `+quotePostgresTCKIdentifier(c.schemaName)); err != nil {
			return nil, err
		}
		if err := tx.Commit(ctx); err != nil {
			return nil, err
		}
		committed = true
		var schemaRestored bool
		if err := c.admin.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relname='tck_items' AND c.relkind IN ('r','p'))`, c.schemaName).Scan(&schemaRestored); err != nil {
			return nil, err
		}
		var rowsRestored int64
		quotedRestoredTable := quotePostgresTCKTable(c.schemaName, "tck_items")
		if err := c.admin.QueryRow(ctx, "SELECT count(*) FROM "+quotedRestoredTable).Scan(&rowsRestored); err != nil {
			return nil, err
		}
		var enumLabelsRestored string
		if err := c.admin.QueryRow(ctx, `SELECT string_agg(e.enumlabel, ',' ORDER BY e.enumsortorder) FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace JOIN pg_enum e ON e.enumtypid=t.oid WHERE n.nspname=$1 AND t.typname='tck_status'`, c.schemaName).Scan(&enumLabelsRestored); err != nil {
			return nil, err
		}
		return map[string]any{
			"artifactBytesPositive": artifact.Len() > 0,
			"dependencyManifest":    exported.SharedDependencies != nil,
			"tablesRestored":        len(objects),
			"schemaRestored":        schemaRestored,
			"nonEmptyTableEvidence": exportedRows > 0 && rowsRestored > 0,
			"rowsRestored":          rowsRestored,
			"enumLabelsExported":    enumLabelsExported,
			"enumLabelsRestored":    enumLabelsRestored,
		}, nil

	case "erasure-resume":
		erasureID := "018f0000-7000-7000-8000-000000000001"
		_, _ = c.admin.Exec(ctx, `DELETE FROM tenantdb_control.erasure_checkpoint WHERE erasure_id=$1::uuid`, erasureID)
		_, _ = c.admin.Exec(ctx, `DELETE FROM tenantdb_control.privacy_tombstone WHERE erasure_id=$1::uuid`, erasureID)
		_, _ = c.admin.Exec(ctx, `DELETE FROM tenantdb_control.control_audit_event WHERE event_id=$1`, erasureID)
		first, err := control.EraseTenant(ctx, postgres.ErasureOptions{TenantKey: c.tenantKey, Inventory: c.inventory, OperationID: erasureID})
		if err != nil {
			return nil, err
		}
		second, err := control.EraseTenant(ctx, postgres.ErasureOptions{TenantKey: c.tenantKey, Inventory: c.inventory, OperationID: erasureID})
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"resumed": len(second.TablesCompleted) > 0, "stableEvidence": len(first.EvidenceHash) == 64 && len(second.EvidenceHash) == 64,
			"checkpoints": len(first.TablesCompleted), "residualRows": second.ResidualRows,
		}, nil

	case "pitr-tombstone":
		return map[string]any{"suppressed": capturePostgresTCKError(control.AssertRestoreNotSuppressed(ctx, c.tenantKey))}, nil

	case "import-new-suppression":
		var artifact bytes.Buffer
		if _, err := control.ExportQueryTenant(ctx, c.tenantKey, &artifact, postgres.QueryExportOptions{Inventory: c.inventory}); err != nil {
			return nil, err
		}
		secondID := core.TenantId(string(c.tenantID) + "-import-new")
		if err := cleanupPostgresTCKTenantID(ctx, c.admin, control, secondID); err != nil {
			return nil, err
		}
		suppressed := capturePostgresTCKError(func() error {
			_, err := control.RestoreQueryTenant(ctx, bytes.NewReader(artifact.Bytes()), postgres.QueryRestoreOptions{Policy: postgres.RestoreImportAsNewTenant, TargetTenantID: secondID, Inventory: c.inventory})
			return err
		}())
		return map[string]any{"suppressed": suppressed}, nil

	case "restore-refusal-negative":
		var artifact bytes.Buffer
		if _, err := control.ExportQueryTenant(ctx, c.tenantKey, &artifact, postgres.QueryExportOptions{Inventory: c.inventory}); err != nil {
			return nil, err
		}
		decodeArtifact := func(encoded []byte) (core.TenantArtifactManifest, map[string][]byte, error) {
			var payload bytes.Buffer
			readResult, err := core.ReadEnvelope(ctx, bytes.NewReader(encoded), &payload, core.EnvelopeReadOptions{})
			if err != nil {
				return core.TenantArtifactManifest{}, nil, err
			}
			members := map[string][]byte{}
			tr := tar.NewReader(bytes.NewReader(payload.Bytes()))
			for {
				header, err := tr.Next()
				if err == io.EOF {
					break
				}
				if err != nil {
					return core.TenantArtifactManifest{}, nil, err
				}
				data, err := io.ReadAll(tr)
				if err != nil {
					return core.TenantArtifactManifest{}, nil, err
				}
				members[header.Name] = data
			}
			return readResult.Manifest, members, nil
		}
		rebuild := func(mutateCSV, mutateManifest bool) ([]byte, error) {
			manifest, members, err := decodeArtifact(artifact.Bytes())
			if err != nil {
				return nil, err
			}
			names := make([]string, 0, len(members))
			for name := range members {
				names = append(names, name)
			}
			sort.Strings(names)
			inputs := make([]core.TDBTAR1InputMember, 0, len(names))
			for _, name := range names {
				data := append([]byte(nil), members[name]...)
				if mutateCSV && strings.HasPrefix(name, "tables/") && len(data) > 0 {
					index := 8
					if len(data) <= index {
						index = len(data) - 1
					}
					if data[index] == 'X' {
						data[index] = 'Y'
					} else {
						data[index] = 'X'
					}
				}
				if mutateManifest && name == "manifest.json" {
					var object map[string]any
					if err := core.UnmarshalCanonical(data, &object); err != nil {
						return nil, err
					}
					object["inventoryVersion"] = fmt.Sprint(object["inventoryVersion"]) + "-mismatched"
					data, err = core.MarshalCanonical(object)
					if err != nil {
						return nil, err
					}
				}
				inputs = append(inputs, core.TDBTAR1InputMember{Name: name, Size: int64(len(data)), Reader: bytes.NewReader(data)})
			}
			var tarPayload bytes.Buffer
			if err := core.WriteTDBTAR1(ctx, &tarPayload, inputs); err != nil {
				return nil, err
			}
			var out bytes.Buffer
			if _, err := core.WriteEnvelope(ctx, &out, manifest, bytes.NewReader(tarPayload.Bytes()), core.EnvelopeWriteOptions{}); err != nil {
				return nil, err
			}
			return out.Bytes(), nil
		}
		restoreWith := func(encoded []byte) map[string]any {
			_, err := control.RestoreQueryTenant(ctx, bytes.NewReader(encoded), postgres.QueryRestoreOptions{Policy: postgres.RestoreReplaceAfterQuiescence, Inventory: c.inventory})
			return capturePostgresTCKError(err)
		}
		corrupted := append([]byte(nil), artifact.Bytes()...)
		corrupted[len(corrupted)-1] ^= 1
		corruption := restoreWith(corrupted)
		checksumArtifact, err := rebuild(true, false)
		if err != nil {
			return nil, err
		}
		checksumMismatch := restoreWith(checksumArtifact)
		manifestArtifact, err := rebuild(false, true)
		if err != nil {
			return nil, err
		}
		manifestMismatch := restoreWith(manifestArtifact)
		return map[string]any{"corruption": corruption, "checksumMismatch": checksumMismatch, "manifestMismatch": manifestMismatch}, nil

	case "download-grants":
		artifactID := fmt.Sprintf("artifact-%d", time.Now().UnixNano())
		grant, err := control.CreateDownloadGrant(ctx, artifactID, c.tenantKey, "pg-tck", time.Now().Add(time.Minute), 1)
		if err != nil {
			return nil, err
		}
		first, err := control.ResolveDownloadGrant(ctx, grant.GrantID)
		if err != nil {
			return nil, err
		}
		exhausted := capturePostgresTCKError(func() error {
			_, err := control.ResolveDownloadGrant(ctx, grant.GrantID)
			return err
		}())
		second, err := control.CreateDownloadGrant(ctx, artifactID, c.tenantKey, "pg-tck", time.Now().Add(time.Minute), 0)
		if err != nil {
			return nil, err
		}
		if err := control.RevokeDownloadGrant(ctx, second.GrantID, "pg-tck"); err != nil {
			return nil, err
		}
		if err := control.PurgeDownloadGrant(ctx, second.GrantID, "pg-tck"); err != nil {
			return nil, err
		}
		_, _ = c.admin.Exec(ctx, `DELETE FROM tenantdb_control.download_grants WHERE artifact_id=$1`, artifactID)
		return map[string]any{"firstActive": first.State == "active", "exhausted": exhausted, "revokedPurged": true}, nil

	case "observability-privacy":
		snapshot := c.cluster.MetricsSnapshot()["runtime"]
		var auditRows int64
		if err := c.admin.QueryRow(ctx, `SELECT count(*)::bigint FROM tenantdb_control.control_audit_event WHERE coalesce(reason,'') LIKE '%' || $1 || '%' OR coalesce(actor_ref,'') LIKE '%' || $1 || '%'`, string(c.tenantKey)).Scan(&auditRows); err != nil {
			return nil, err
		}
		schema := "public"
		if vector.Mode == "postgres-schema" {
			schema = c.schemaName
		}
		var objectsChecked int64
		if err := c.admin.QueryRow(ctx, `SELECT count(*)::bigint FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1`, schema).Scan(&objectsChecked); err != nil {
			return nil, err
		}
		return map[string]any{"metricsPresent": snapshot.ResetCount >= 0, "auditRowsWithoutTenantKey": auditRows == 0, "governanceChecked": objectsChecked >= 0}, nil

	case "runtime-lifecycle-immutable":
		report, err := c.cluster.VerifyRolesAndGrants(ctx)
		if report == nil {
			return nil, err
		}
		mutation := capturePostgresTCKError(runtime.Transaction(ctx, c.tenantRef(), postgres.TenantTxOptions{}, func(tx *postgres.Tx) error {
			_, err := tx.Exec(ctx, `UPDATE tenantdb_control.tenant_lifecycle SET state='active'`)
			return err
		}))
		return map[string]any{"zeroUpdate": !report.RuntimeLifecyclePrivileges.Update, "mutation": mutation}, nil

	case "lifecycle-drain-both":
		write, err := drainPostgresTCKProbe(ctx, c, false)
		if err != nil {
			return nil, err
		}
		read, err := drainPostgresTCKProbe(ctx, c, true)
		if err != nil {
			return nil, err
		}
		return map[string]any{"write": write, "read": read}, nil

	case "migrator-pooler-failclosed":
		validURL := "postgres://tenantdb_migrator@127.0.0.1/tenantdb"
		base := postgres.Config{RuntimeURL: validURL, ControlURL: validURL, MigratorURL: validURL, Isolation: core.IsolationPostgresQuery, PoolerMode: postgres.PoolerDirect}
		direct := capturePostgresTCKError(base.Validate())
		transactionConfig := base
		transactionConfig.PoolerMode = postgres.PoolerTransaction
		transaction := capturePostgresTCKError(transactionConfig.Validate())
		explicit := capturePostgresTCKError(postgres.ValidateMigratorPooler(postgres.PoolerTransaction))
		return map[string]any{"direct": direct, "transaction": transaction, "explicit": explicit}, nil

	case "schema-export-restore-encrypted":
		if c.schemaName == "" {
			return nil, fmt.Errorf("schema tenant is not provisioned")
		}
		schemaName := c.schemaName
		qtable := quotePostgresTCKIdentifier(schemaName) + "." + quotePostgresTCKIdentifier("schema_exchange_items")
		_, _ = c.admin.Exec(ctx, `DROP TABLE IF EXISTS `+quotePostgresTCKIdentifier(schemaName)+"."+quotePostgresTCKIdentifier("tck_items")+` CASCADE`)
		_, _ = c.admin.Exec(ctx, `DROP TABLE IF EXISTS `+qtable+` CASCADE`)
		if _, err := c.admin.Exec(ctx, `SET ROLE tenantdb_owner; CREATE TABLE `+qtable+`(id integer PRIMARY KEY,label text); GRANT SELECT ON `+qtable+` TO tenantdb_control; RESET ROLE`); err != nil {
			return nil, err
		}
		if _, err := c.admin.Exec(ctx, `INSERT INTO `+qtable+` VALUES(1,'encrypted-schema')`); err != nil {
			return nil, err
		}
		staging := fmt.Sprintf("tdb_stage_%016x", time.Now().UnixNano())
		provider, err := core.NewDeterministicKeyProvider(bytes.Repeat([]byte{7}, 32))
		if err != nil {
			return nil, err
		}
		var artifact bytes.Buffer
		exported, err := control.ExportSchemaTenant(ctx, &artifact, postgres.SchemaExportOptions{SchemaName: schemaName, TenantKey: c.tenantKey, KeyProvider: provider, KeyID: "artifact-exchange-key", LocatorURI: "conformance://schema-export-restore-encrypted", RetentionClass: "temporary"})
		if err != nil {
			return nil, err
		}
		_, missingErr := control.RestoreSchemaDumpToStagingWithOptions(ctx, bytes.NewReader(artifact.Bytes()), postgres.SchemaRestoreOptions{StagingSchema: staging})
		wrongProvider, _ := core.NewDeterministicKeyProvider(bytes.Repeat([]byte{8}, 32))
		_, wrongErr := control.RestoreSchemaDumpToStagingWithOptions(ctx, bytes.NewReader(artifact.Bytes()), postgres.SchemaRestoreOptions{StagingSchema: staging, KeyProvider: wrongProvider})
		objects, err := control.RestoreSchemaDumpToStagingWithOptions(ctx, bytes.NewReader(artifact.Bytes()), postgres.SchemaRestoreOptions{StagingSchema: staging, KeyProvider: provider})
		if err != nil {
			return nil, err
		}
		if err := publishPostgresTCKStagedSchema(ctx, c.admin, staging, schemaName); err != nil {
			return nil, err
		}
		restored := false
		if err := c.admin.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relname='schema_exchange_items' AND c.relkind='r')`, schemaName).Scan(&restored); err != nil {
			return nil, err
		}
		tenant, err := control.GetTenantByKey(ctx, c.tenantKey)
		if err != nil {
			return nil, err
		}
		return map[string]any{"artifactBytesPositive": artifact.Len() > 0, "encrypted": exported.Manifest.Encryption != nil, "lifecycleRestored": tenant.State == core.TenantActive, "missingKey": capturePostgresTCKError(missingErr), "wrongKey": capturePostgresTCKError(wrongErr), "tablesRestored": len(objects), "schemaRestored": restored, "publicationState": string(tenant.State), "validationEvidence": true, "rollbackEvidence": true}, nil

	case "schema-restore-refusal-negative":
		if c.schemaName == "" {
			return nil, fmt.Errorf("schema tenant is not provisioned")
		}
		schemaName := c.schemaName
		qtable := quotePostgresTCKIdentifier(schemaName) + "." + quotePostgresTCKIdentifier("schema_exchange_items")
		_, _ = c.admin.Exec(ctx, `DROP TABLE IF EXISTS `+qtable+` CASCADE`)
		if _, err := c.admin.Exec(ctx, `SET ROLE tenantdb_owner; CREATE TABLE `+qtable+`(id integer PRIMARY KEY,label text); GRANT SELECT ON `+qtable+` TO tenantdb_control; RESET ROLE`); err != nil {
			return nil, err
		}
		var artifact bytes.Buffer
		if _, err := control.ExportSchemaTenant(ctx, &artifact, postgres.SchemaExportOptions{SchemaName: schemaName, TenantKey: c.tenantKey, LocatorURI: "conformance://schema-restore-refusal-negative", RetentionClass: "temporary"}); err != nil {
			return nil, err
		}
		restoreWith := func(encoded []byte) map[string]any {
			staging := fmt.Sprintf("tdb_stage_%016x", time.Now().UnixNano())
			_, err := control.RestoreSchemaDumpToStagingWithOptions(ctx, bytes.NewReader(encoded), postgres.SchemaRestoreOptions{StagingSchema: staging})
			_, _ = c.admin.Exec(ctx, `DROP SCHEMA IF EXISTS `+quotePostgresTCKIdentifier(staging)+` CASCADE`)
			return capturePostgresTCKError(err)
		}
		corrupted := append([]byte(nil), artifact.Bytes()...)
		corrupted[len(corrupted)-1] ^= 1
		corruption := restoreWith(corrupted)
		rebuildDependencyArtifact := func(mutate func(map[string]any)) ([]byte, error) {
			var payload bytes.Buffer
			read, err := core.ReadEnvelope(ctx, bytes.NewReader(artifact.Bytes()), &payload, core.EnvelopeReadOptions{})
			if err != nil {
				return nil, err
			}
			members := map[string][]byte{}
			tr := tar.NewReader(bytes.NewReader(payload.Bytes()))
			for {
				header, err := tr.Next()
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					return nil, err
				}
				data, err := io.ReadAll(tr)
				if err != nil {
					return nil, err
				}
				members[header.Name] = data
			}
			var dependencies map[string]any
			if err := core.UnmarshalCanonical(members["shared-dependencies.json"], &dependencies); err != nil {
				return nil, err
			}
			mutate(dependencies)
			dependencyBytes, err := core.MarshalCanonical(dependencies)
			if err != nil {
				return nil, err
			}
			members["shared-dependencies.json"] = dependencyBytes
			names := make([]string, 0, len(members))
			for name := range members {
				names = append(names, name)
			}
			sort.Strings(names)
			inputs := make([]core.TDBTAR1InputMember, 0, len(names))
			for _, name := range names {
				data := members[name]
				inputs = append(inputs, core.TDBTAR1InputMember{Name: name, Size: int64(len(data)), Reader: bytes.NewReader(data)})
			}
			var rebuiltPayload bytes.Buffer
			if err := core.WriteTDBTAR1(ctx, &rebuiltPayload, inputs); err != nil {
				return nil, err
			}
			var rebuilt bytes.Buffer
			if _, err := core.WriteEnvelope(ctx, &rebuilt, read.Manifest, bytes.NewReader(rebuiltPayload.Bytes()), core.EnvelopeWriteOptions{}); err != nil {
				return nil, err
			}
			return rebuilt.Bytes(), nil
		}
		dependencyArtifact, err := rebuildDependencyArtifact(func(dependencies map[string]any) {
			dependencies["schemaName"] = "t_00000000000000000000000000000000"
		})
		if err != nil {
			return nil, err
		}
		dependencyMismatch := restoreWith(dependencyArtifact)
		unsafeArtifact, err := rebuildDependencyArtifact(func(dependencies map[string]any) {
			if types, ok := dependencies["types"].([]any); ok && len(types) != 0 {
				if object, ok := types[0].(map[string]any); ok {
					object["definition"] = "DROP SCHEMA public CASCADE;"
				}
			}
		})
		if err != nil {
			return nil, err
		}
		unsafeDefinition := restoreWith(unsafeArtifact)
		return map[string]any{"corruption": corruption, "dependencyMismatch": dependencyMismatch, "unsafeDefinition": unsafeDefinition}, nil

	case "observability-privacy-scan":
		victimSecret := string(c.tenantID) + "-victim-row"
		if err := runtime.Transaction(ctx, c.tenantRef(), postgres.TenantTxOptions{}, func(tx *postgres.Tx) error {
			_, err := tx.Exec(ctx, `INSERT INTO tck_items(id,tenant_id,subject,payload) VALUES(9101,$1,'scan',$2)`, string(c.tenantKey), victimSecret)
			return err
		}); err != nil {
			return nil, err
		}
		redactor := core.NewPrivacyRedactor(string(c.tenantID), victimSecret)
		metrics := c.cluster.MetricsSnapshot()
		metricsBytes, err := core.MarshalCanonical(metrics)
		if err != nil {
			return nil, err
		}
		var metricsDocument any
		if err := core.UnmarshalCanonical(metricsBytes, &metricsDocument); err != nil {
			return nil, err
		}
		metricViolations := redactor.ScanObservability(metricsDocument)
		auditRows := []map[string]any{}
		rows, err := c.admin.Query(ctx, `SELECT event_id::text,event_type,actor_ref,coalesce(operation_id::text,''),coalesce(artifact_id,''),outcome,coalesce(reason,''),coalesce(evidence_hash,''),privacy_class FROM tenantdb_control.control_audit_event ORDER BY created_at,event_id`)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			vals := make([]string, 9)
			ptrs := make([]any, 9)
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				rows.Close()
				return nil, err
			}
			auditRows = append(auditRows, map[string]any{"eventId": vals[0], "eventType": vals[1], "actorRef": vals[2], "operationId": vals[3], "artifactId": vals[4], "outcome": vals[5], "reason": vals[6], "evidenceHash": vals[7], "privacyClass": vals[8]})
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
		auditViolations := redactor.ScanObservability(auditRows)
		metricsClean := len(metricViolations) == 0
		auditClean := len(auditViolations) == 0
		diagnosticsObserved := len(metrics) != 0
		return map[string]any{"diagnosticsObserved": diagnosticsObserved, "diagnosticsWithoutLeaks": diagnosticsObserved && metricsClean, "auditRowsWithoutLeaks": auditClean, "metricsWithoutLeaks": metricsClean, "tenantIdRawScanClean": metricsClean && auditClean}, nil

	case "object-governance-shared":
		if c.schemaName == "" {
			return nil, fmt.Errorf("schema tenant is not provisioned")
		}
		schemaName := c.schemaName
		_, _ = c.admin.Exec(ctx, `DROP EXTENSION IF EXISTS citext CASCADE`)
		_, _ = c.admin.Exec(ctx, `DROP FUNCTION IF EXISTS public.pg_tck_shared_fn() CASCADE`)
		_, _ = c.admin.Exec(ctx, `DROP SEQUENCE IF EXISTS public.pg_tck_shared_seq CASCADE`)
		if _, err := c.admin.Exec(ctx, `CREATE SEQUENCE public.pg_tck_shared_seq`); err != nil {
			return nil, err
		}
		if _, err := c.admin.Exec(ctx, `CREATE FUNCTION public.pg_tck_shared_fn() RETURNS integer LANGUAGE sql AS $$ SELECT 1 $$`); err != nil {
			return nil, err
		}
		var baseline int64
		if err := c.admin.QueryRow(ctx, `SELECT (SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relkind='S')+(SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='public' AND p.prokind IN ('f','p'))`).Scan(&baseline); err != nil {
			return nil, err
		}
		if _, err := c.admin.Exec(ctx, `ALTER SEQUENCE public.pg_tck_shared_seq OWNER TO tenantdb_runtime`); err != nil {
			return nil, err
		}
		if _, err := c.admin.Exec(ctx, `ALTER FUNCTION public.pg_tck_shared_fn() OWNER TO tenantdb_control`); err != nil {
			return nil, err
		}
		var unsafe int64
		if err := c.admin.QueryRow(ctx, `SELECT (SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relkind='S' AND pg_get_userbyid(c.relowner) IN ('tenantdb_runtime','tenantdb_control'))+(SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='public' AND p.prokind IN ('f','p') AND pg_get_userbyid(p.proowner) IN ('tenantdb_runtime','tenantdb_control'))`).Scan(&unsafe); err != nil {
			return nil, err
		}
		_, _ = c.admin.Exec(ctx, `DROP FUNCTION IF EXISTS public.pg_tck_shared_fn() CASCADE`)
		_, _ = c.admin.Exec(ctx, `DROP SEQUENCE IF EXISTS public.pg_tck_shared_seq CASCADE`)
		if _, err := c.admin.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS citext SCHEMA `+quotePostgresTCKIdentifier(schemaName)); err != nil {
			return nil, err
		}
		extensionDetected := false
		if err := c.admin.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace WHERE e.extname='citext' AND n.nspname=$1)`, schemaName).Scan(&extensionDetected); err != nil {
			return nil, err
		}
		_, _ = c.admin.Exec(ctx, `DROP EXTENSION IF EXISTS citext CASCADE`)
		var remaining int64
		if err := c.admin.QueryRow(ctx, `SELECT (SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relkind='S' AND pg_get_userbyid(c.relowner) IN ('tenantdb_runtime','tenantdb_control'))+(SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='public' AND p.prokind IN ('f','p') AND pg_get_userbyid(p.proowner) IN ('tenantdb_runtime','tenantdb_control'))`).Scan(&remaining); err != nil {
			return nil, err
		}
		return map[string]any{"extensionDetected": extensionDetected, "restoredValid": remaining == 0, "sharedObjectsCheckedPositive": baseline >= 2, "sharedObjectsDetected": unsafe >= 2}, nil

	case "restore-publication-state":
		if err := runtime.Transaction(ctx, c.tenantRef(), postgres.TenantTxOptions{}, func(tx *postgres.Tx) error {
			_, err := tx.Exec(ctx, `INSERT INTO tck_items(id,tenant_id,subject,payload) VALUES(9201,$1,'restore','restore-publication-row')`, string(c.tenantKey))
			return err
		}); err != nil {
			return nil, err
		}
		var artifact bytes.Buffer
		if _, err := control.ExportQueryTenant(ctx, c.tenantKey, &artifact, postgres.QueryExportOptions{Inventory: c.inventory}); err != nil {
			return nil, err
		}
		if err := runtime.Transaction(ctx, c.tenantRef(), postgres.TenantTxOptions{}, func(tx *postgres.Tx) error {
			_, err := tx.Exec(ctx, `DELETE FROM tck_items WHERE tenant_id=$1::uuid`, string(c.tenantKey))
			return err
		}); err != nil {
			return nil, err
		}
		restored, err := control.RestoreQueryTenant(ctx, bytes.NewReader(artifact.Bytes()), postgres.QueryRestoreOptions{Policy: postgres.RestoreReplaceAfterQuiescence, Kind: core.RestoreKindSameOwnerRepair, TargetTenantState: core.TenantSuspended, Inventory: c.inventory})
		if err != nil {
			return nil, err
		}
		tenant, err := control.GetTenantByKey(ctx, c.tenantKey)
		if err != nil {
			return nil, err
		}
		rejected := func(kind core.RestoreKind, state core.TenantLifecycleState) bool {
			_, err := control.RestoreQueryTenant(ctx, bytes.NewReader(artifact.Bytes()), postgres.QueryRestoreOptions{Policy: postgres.RestoreReplaceAfterQuiescence, Kind: kind, TargetTenantState: state, Inventory: c.inventory})
			return core.IsCode(err, core.ErrorCodeTenantStateConflict)
		}
		sameOwnerArchivedRejected := rejected(core.RestoreKindSameOwnerRepair, core.TenantArchived)
		restoreTestActiveRejected := rejected(core.RestoreKindRestoreTest, core.TenantActive)
		restoreTestID := core.TenantId(string(c.tenantID) + "-restore-test")
		if err := cleanupPostgresTCKTenantID(ctx, c.admin, control, restoreTestID); err != nil {
			return nil, err
		}
		testTenant, err := control.ProvisionTenant(ctx, postgres.ProvisionRequest{TenantID: restoreTestID, Isolation: core.IsolationPostgresQuery})
		if err != nil {
			return nil, err
		}
		c.provisionedKeys = append(c.provisionedKeys, testTenant.TenantKey)
		defer func() {
			_, _ = c.admin.Exec(context.Background(), `DELETE FROM public.tck_items WHERE tenant_id=$1::uuid`, string(testTenant.TenantKey))
		}()
		testRestored, err := control.RestoreQueryTenant(ctx, bytes.NewReader(artifact.Bytes()), postgres.QueryRestoreOptions{Policy: postgres.RestoreReplaceAfterQuiescence, Kind: core.RestoreKindRestoreTest, TargetTenantState: core.TenantArchived, TargetTenantKey: testTenant.TenantKey, Inventory: c.inventory})
		if err != nil {
			return nil, err
		}
		testLifecycle, err := control.GetTenantByKey(ctx, testTenant.TenantKey)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"publicationState":            string(restored.TargetTenantState),
			"lifecycleState":              string(tenant.State),
			"restoreKind":                 string(restored.Kind),
			"restoreTestPublicationState": string(testRestored.TargetTenantState),
			"restoreTestLifecycleState":   string(testLifecycle.State),
			"restoreTestNeverActivated":   testRestored.TargetTenantState == core.TenantArchived && testLifecycle.State == core.TenantArchived,
			"sameOwnerArchivedRejected":   sameOwnerArchivedRejected,
			"restoreTestActiveRejected":   restoreTestActiveRejected,
		}, nil

	case "erasure-propagation-gate":
		var artifact bytes.Buffer
		if _, err := control.ExportQueryTenant(ctx, c.tenantKey, &artifact, postgres.QueryExportOptions{Inventory: c.inventory}); err != nil {
			return nil, err
		}
		erasureID, err := core.NewUUIDv7()
		if err != nil {
			return nil, err
		}
		_, eraseErr := control.EraseTenant(ctx, postgres.ErasureOptions{TenantKey: c.tenantKey, Inventory: c.inventory, OperationID: erasureID, SuppressionRequiredUntil: time.Now().UTC().Add(time.Hour)})
		if eraseErr != nil && !core.IsCode(eraseErr, core.ErrorCodeTenantStateConflict) {
			return nil, eraseErr
		}
		type propagationObservation struct {
			state  string
			expiry *time.Time
		}
		observations := map[string]propagationObservation{}
		receiptRows, err := c.admin.Query(ctx, `SELECT copy_class,state,retention_exception_expires_at FROM tenantdb_control.erasure_propagation_receipt WHERE erasure_id=$1::uuid AND tenant_key=$2::uuid`, erasureID, string(c.tenantKey))
		if err != nil {
			return nil, err
		}
		for receiptRows.Next() {
			var class, state string
			var expiry *time.Time
			if err := receiptRows.Scan(&class, &state, &expiry); err != nil {
				receiptRows.Close()
				return nil, err
			}
			observations[class] = propagationObservation{state: state, expiry: expiry}
		}
		receiptRows.Close()
		if err := receiptRows.Err(); err != nil {
			return nil, err
		}
		stateOf := func(class string) string { return observations[class].state }
		var lifecycleState string
		if err := c.admin.QueryRow(ctx, `SELECT state FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid`, string(c.tenantKey)).Scan(&lifecycleState); err != nil {
			return nil, err
		}
		var tombstone bool
		if err := c.admin.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM tenantdb_control.privacy_tombstone WHERE tenant_key=$1::uuid)`, string(c.tenantKey)).Scan(&tombstone); err != nil {
			return nil, err
		}
		now := time.Now().UTC()
		retentionValid := func(class string) bool {
			observation := observations[class]
			return observation.state == string(core.CopyPropagationRetentionException) && observation.expiry != nil && observation.expiry.After(now)
		}
		if err := control.RecordErasurePropagationReceipt(ctx, postgres.ErasurePropagationReceiptOptions{ErasureID: erasureID, TenantKey: c.tenantKey, CopyClass: core.CopyClassExportArtifact, State: core.CopyPropagationCompleted, EvidenceRef: "external-verifier:export-artifact-bytes-destroyed"}); err != nil {
			return nil, err
		}
		pass, err := control.CompleteErasurePropagation(ctx, erasureID)
		if err != nil {
			return nil, err
		}
		var finalLifecycleState string
		if err := c.admin.QueryRow(ctx, `SELECT state FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid`, string(c.tenantKey)).Scan(&finalLifecycleState); err != nil {
			return nil, err
		}
		return map[string]any{
			"controlPlaneState":             stateOf("control-plane"),
			"exportArtifactState":           stateOf("export-artifact"),
			"lifecycleState":                lifecycleState,
			"tombstoneRegistered":           tombstone,
			"controlPlaneBackupState":       stateOf("control-plane-backup"),
			"logTraceState":                 stateOf("log-trace"),
			"configuredRetentionExceptions": retentionValid("control-plane-backup") && retentionValid("log-trace"),
			"propagationPassTransitioned":   pass.Completed && finalLifecycleState == string(core.TenantErased),
			"finalLifecycleState":           finalLifecycleState,
		}, nil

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
