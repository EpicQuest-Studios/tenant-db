package tck

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/EpicQuest-Studios/tenant-db/go/controlplane"
	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
)

const sqlite1DesiredSchemaSQL = "CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT, payload BLOB);"

type sqlite1Context struct {
	standalone     *controlplane.Standalone
	tenantID       core.TenantId
	idempotencyKey string
	provisioned    *controlplane.ProvisionResult
}

type sqlite1ReplicationAdapter struct {
	objects []core.JSONObject
}

func (a sqlite1ReplicationAdapter) EnrollReplica(context.Context, core.DatabaseId, core.SafePath, core.ReplicaConfig) (*core.ReplicaEnrollment, error) {
	return nil, nil
}
func (a sqlite1ReplicationAdapter) GetReplicaPosition(context.Context, core.DatabaseId) (*core.ReplicaPosition, error) {
	return nil, nil
}
func (a sqlite1ReplicationAdapter) WaitForReplicaBarrier(context.Context, core.DatabaseId, core.WriteFence) (*core.ReplicaBarrierReport, error) {
	return nil, nil
}
func (a sqlite1ReplicationAdapter) PauseReplica(context.Context, core.DatabaseId, string) (*core.ReplicaPauseReport, error) {
	return nil, nil
}
func (a sqlite1ReplicationAdapter) ResumeReplica(context.Context, core.DatabaseId) error { return nil }
func (a sqlite1ReplicationAdapter) DetachReplica(context.Context, core.DatabaseId, *core.WriteFence) (*core.ReplicaDetachReport, error) {
	return nil, nil
}
func (a sqlite1ReplicationAdapter) PurgeReplica(context.Context, string, core.PurgeScope) (*core.ReplicaPurgeReceipt, error) {
	return nil, nil
}
func (a sqlite1ReplicationAdapter) OwnedObjects(context.Context, string) (*core.OwnedObjectInventory, error) {
	return &core.OwnedObjectInventory{Objects: append([]core.JSONObject(nil), a.objects...)}, nil
}
func (a sqlite1ReplicationAdapter) CheckpointReplicaAware(context.Context, core.DatabaseId, core.CheckpointMode) (*core.CheckpointReport, error) {
	return nil, nil
}

func sqlite1OwnedObjects(setup map[string]any) []core.JSONObject {
	raw, ok := setup["replicationOwnedObjects"].([]any)
	if !ok {
		return []core.JSONObject{}
	}
	objects := make([]core.JSONObject, 0, len(raw))
	for _, item := range raw {
		if object, ok := item.(map[string]any); ok {
			objects = append(objects, core.JSONObject(object))
		}
	}
	return objects
}

func (c *sqlite1Context) provision(ctx context.Context, desiredSchemaSQL string) (*controlplane.ProvisionResult, error) {
	provisioned, err := c.standalone.ProvisionTenant(ctx, controlplane.ProvisionRequest{
		TenantID: c.tenantID, ActorRef: "sqlite-tck", Reason: "conformance", TargetSchemaVersion: 1,
		DesiredSchemaSQL: desiredSchemaSQL, IdempotencyKey: c.idempotencyKey,
	})
	if err != nil {
		return nil, err
	}
	c.provisioned = provisioned
	return provisioned, nil
}

func (c *sqlite1Context) ensureProvisioned(ctx context.Context) (*controlplane.ProvisionResult, error) {
	if c.provisioned != nil {
		return c.provisioned, nil
	}
	return c.provision(ctx, sqlite1DesiredSchemaSQL)
}

func (c *sqlite1Context) tenantKey(ctx context.Context) (core.TenantKey, error) {
	if c.provisioned != nil {
		return c.provisioned.Tenant.TenantKey, nil
	}
	tenant, err := c.standalone.Store.GetTenantByID(ctx, c.tenantID)
	if err != nil {
		return "", err
	}
	return tenant.TenantKey, nil
}

func (c *sqlite1Context) withTenant(ctx context.Context, fn func(*sqlite.Database) error) error {
	tenantKey, err := c.tenantKey(ctx)
	if err != nil {
		return err
	}
	db, err := c.standalone.OpenTenantDatabase(ctx, tenantKey)
	if err != nil {
		return err
	}
	callbackErr := fn(db)
	closeErr := db.Close()
	return errors.Join(callbackErr, closeErr)
}

func sqlite1ScalarInt64(db *sqlite.Database, ctx context.Context, query string) (int64, error) {
	var value int64
	err := db.Query(ctx, query, nil, func(rows *sqlite.Rows) error {
		if !rows.Next() {
			return fmt.Errorf("query returned no rows")
		}
		return rows.Scan(&value)
	})
	return value, err
}

func sqlite1TableNames(db *sqlite.Database, ctx context.Context) ([]string, error) {
	names := make([]string, 0, 2)
	err := db.Query(ctx, "SELECT name FROM sqlite_master WHERE type='table' AND name IN ('_tenant_db_identity','_tenant_db_schema_state') ORDER BY name", nil, func(rows *sqlite.Rows) error {
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				return err
			}
			names = append(names, name)
		}
		return nil
	})
	return names, err
}

func sqlite1OpenErrorCode(ctx context.Context, c *sqlite1Context) string {
	tenantKey, err := c.tenantKey(ctx)
	if err == nil {
		var db *sqlite.Database
		db, err = c.standalone.OpenTenantDatabase(ctx, tenantKey)
		if db != nil {
			_ = db.Close()
		}
	}
	if err == nil {
		return ""
	}
	if code, ok := core.CodeOf(err); ok {
		return string(code)
	}
	return "unexpected"
}

func executeSqlite1Operation(ctx context.Context, operation map[string]any, c *sqlite1Context) (any, error) {
	switch stringValue(operation["op"]) {
	case "provision-and-inspect":
		provisioned, err := c.provision(ctx, sqlite1DesiredSchemaSQL)
		if err != nil {
			return nil, err
		}
		var applicationID, userVersion int64
		var tables []string
		err = c.withTenant(ctx, func(db *sqlite.Database) error {
			var err error
			applicationID, err = sqlite1ScalarInt64(db, ctx, "PRAGMA application_id")
			if err != nil {
				return err
			}
			userVersion, err = sqlite1ScalarInt64(db, ctx, "PRAGMA user_version")
			if err != nil {
				return err
			}
			tables, err = sqlite1TableNames(db, ctx)
			return err
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"applicationId": strconv.FormatInt(applicationID, 10), "placementState": string(provisioned.Placement.State),
			"tables": tables, "tenantState": string(provisioned.Tenant.State), "userVersion": strconv.FormatInt(userVersion, 10),
		}, nil

	case "duplicate-provision":
		again, err := c.standalone.ProvisionTenant(ctx, controlplane.ProvisionRequest{
			TenantID: c.tenantID, ActorRef: "sqlite-tck", Reason: "conformance", TargetSchemaVersion: 1,
			IdempotencyKey: c.idempotencyKey,
		})
		if err != nil {
			return nil, err
		}
		idempotent := false
		if c.provisioned != nil {
			idempotent = again.Placement.DatabaseId == c.provisioned.Placement.DatabaseId && again.Operation.OperationId == c.provisioned.Operation.OperationId
		}
		return map[string]any{"idempotent": idempotent, "tenantState": string(again.Tenant.State)}, nil

	case "lifecycle-admission":
		provisioned, err := c.ensureProvisioned(ctx)
		if err != nil {
			return nil, err
		}
		suspended, err := c.standalone.Store.CompareAndSwapTenant(ctx, provisioned.Tenant.TenantKey, provisioned.Tenant.RecordVersion, core.Transition{
			Kind: "state-transition", TargetState: string(core.TenantSuspended), ActorRef: "sqlite-tck", Reason: "vector",
		})
		if err != nil {
			return nil, err
		}
		suspendedCode := sqlite1OpenErrorCode(ctx, c)
		if _, err := c.standalone.Store.CompareAndSwapTenant(ctx, provisioned.Tenant.TenantKey, suspended.RecordVersion, core.Transition{
			Kind: "state-transition", TargetState: string(core.TenantActive), ActorRef: "sqlite-tck", Reason: "vector",
		}); err != nil {
			return nil, err
		}
		if _, err := c.standalone.DeleteTenant(ctx, provisioned.Tenant.TenantKey, "vector"); err != nil {
			return nil, err
		}
		deletedCode := sqlite1OpenErrorCode(ctx, c)
		return map[string]any{"deletedCode": deletedCode, "suspendedCode": suspendedCode}, nil

	case "transactions-and-values":
		if _, err := c.ensureProvisioned(ctx); err != nil {
			return nil, err
		}
		var result map[string]any
		err := c.withTenant(ctx, func(db *sqlite.Database) error {
			if _, err := db.Exec(ctx, "INSERT INTO items(id,name,payload) VALUES(?,?,?)", int64(9007199254740991), "café", []byte{0, 255}); err != nil {
				return err
			}
			var largeInteger int64
			var unicode string
			var payload []byte
			if err := db.Query(ctx, "SELECT id,name,payload FROM items", nil, func(rows *sqlite.Rows) error {
				if !rows.Next() {
					return errors.New("items row is missing")
				}
				return rows.Scan(&largeInteger, &unicode, &payload)
			}); err != nil {
				return err
			}
			rollback := false
			if err := db.Transaction(ctx, sqlite.TxOptions{}, func(tx *sqlite.Tx) error {
				if _, err := tx.Exec(ctx, "INSERT INTO items(name) VALUES('rollback')"); err != nil {
					return err
				}
				return errors.New("rollback")
			}); err != nil {
				rollback = true
			}
			var rollbackCount int64
			if err := db.Query(ctx, "SELECT count(*) AS n FROM items WHERE name='rollback'", nil, func(rows *sqlite.Rows) error {
				if !rows.Next() {
					return errors.New("rollback count row is missing")
				}
				return rows.Scan(&rollbackCount)
			}); err != nil {
				return err
			}
			result = map[string]any{
				"blobHex": hex.EncodeToString(payload), "largeInteger": strconv.FormatInt(largeInteger, 10),
				"rollback": rollback, "rollbackCount": strconv.FormatInt(rollbackCount, 10), "unicode": unicode,
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		return result, nil

	case "nested-savepoints":
		var names []string
		err := c.withTenant(ctx, func(db *sqlite.Database) error {
			if err := db.Transaction(ctx, sqlite.TxOptions{}, func(tx *sqlite.Tx) error {
				if _, err := tx.Exec(ctx, "INSERT INTO items(name) VALUES('outer-sp')"); err != nil {
					return err
				}
				_ = tx.Transaction(ctx, func(nested *sqlite.Tx) error {
					if _, err := nested.Exec(ctx, "INSERT INTO items(name) VALUES('inner-sp')"); err != nil {
						return err
					}
					return errors.New("nested")
				})
				return nil
			}); err != nil {
				return err
			}
			names = make([]string, 0, 1)
			return db.Query(ctx, "SELECT name FROM items WHERE name LIKE '%-sp' ORDER BY name", nil, func(rows *sqlite.Rows) error {
				for rows.Next() {
					var name string
					if err := rows.Scan(&name); err != nil {
						return err
					}
					names = append(names, name)
				}
				return nil
			})
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{"names": names}, nil

	case "reconcile-owned-objects":
		provisioned, err := c.ensureProvisioned(ctx)
		if err != nil {
			return nil, err
		}
		if err := c.withTenant(ctx, func(db *sqlite.Database) error {
			if _, err := db.Exec(ctx, "CREATE TABLE IF NOT EXISTS _repl_custom(id INTEGER)"); err != nil {
				return err
			}
			_, err := db.Exec(ctx, "CREATE TABLE IF NOT EXISTS _repl_vendor_evolved(id INTEGER)")
			return err
		}); err != nil {
			return nil, err
		}
		result, err := c.standalone.ReconcileTenantSchema(ctx, provisioned.Tenant.TenantKey, sqlite1DesiredSchemaSQL, controlplane.ReconcileTenantSchemaOptions{VerifyOnly: true})
		if err != nil {
			return nil, err
		}
		return map[string]any{"differenceCount": result.DifferenceCount, "outcome": result.Outcome}, nil

	default:
		return nil, fmt.Errorf("unknown sqlite-1 operation %q", stringValue(operation["op"]))
	}
}

// RunSqlite1Vector executes one executable sqlite-1 conformance vector against
// the real embedded SQLite/control-plane implementation. Errors produced by
// vector operations are normalized into per-operation result envelopes; only
// malformed vectors or runner construction failures escape as Go errors.
func RunSqlite1Vector(ctx context.Context, vector Vector) (VectorResult, error) {
	storageRoot, err := os.MkdirTemp("", "tenant-db-sqlite1-tck-")
	if err != nil {
		return VectorResult{}, err
	}
	defer os.RemoveAll(storageRoot)
	standalone, err := controlplane.OpenStandalone(ctx, controlplane.StandaloneConfig{
		StorageRoot: storageRoot, InstanceID: "sqlite-tck",
		ReplicationAdapter: sqlite1ReplicationAdapter{objects: sqlite1OwnedObjects(vector.Setup)},
	})
	if err != nil {
		return VectorResult{}, err
	}
	defer standalone.Close(context.Background())

	c := &sqlite1Context{
		standalone: standalone, tenantID: core.TenantId(stringValue(vector.Setup["tenantId"])),
		idempotencyKey: "sqlite-tck-" + vector.ID,
	}
	if c.tenantID == "" {
		c.tenantID = "sqlite-tck-tenant"
	}
	expectedResults, _ := vector.Expect["results"].([]any)
	operations := make([]OperationResult, 0, len(vector.Operations))
	pass := true
	for index, operation := range vector.Operations {
		var expected any
		if index < len(expectedResults) {
			expected = expectedResults[index]
		}
		value, err := executeSqlite1Operation(ctx, operation, c)
		actual := resultEnvelope(value, err)
		status := OutcomeFail
		if canonicalDeepEqual(actual, expected) {
			status = OutcomePass
		} else {
			pass = false
		}
		operations = append(operations, OperationResult{
			Index: index, Operation: stringValue(operation["op"]), Status: status, Actual: actual, Expected: expected,
		})
	}
	status := OutcomeFail
	if pass {
		status = OutcomePass
	}
	return VectorResult{VectorID: vector.ID, Status: status, Operations: operations}, nil
}

// RunSqlite1Vectors loads and executes every *.json sqlite-1 vector in dir in
// deterministic filename order, then emits the same normalized report shape as
// the TypeScript sqlite-1 runner.
func RunSqlite1Vectors(ctx context.Context, dir string) (*Report, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	files := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".json") {
			files = append(files, filepath.Join(dir, entry.Name()))
		}
	}
	sort.Strings(files)
	vectors := make([]LoadedVector, 0, len(files))
	for _, file := range files {
		loaded, err := loadVectorFile(file)
		if err != nil {
			return nil, err
		}
		vectors = append(vectors, loaded...)
	}
	report := &Report{ReportVersion: 1, Phase: "sqlite-1", Status: OutcomePass, Outcomes: make([]VectorResult, 0, len(vectors))}
	for _, item := range vectors {
		outcome, err := RunSqlite1Vector(ctx, item.Vector)
		if err != nil {
			return nil, err
		}
		report.add(outcome)
	}
	report.finish()
	return report, nil
}
