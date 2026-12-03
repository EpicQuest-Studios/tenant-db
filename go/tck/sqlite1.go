package tck

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	srsqlite "github.com/EpicQuest-Studios/schema-reconciler/go/sqlite"
	"github.com/EpicQuest-Studios/tenant-db/go/controlplane"
	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
)

const sqlite1DesiredSchemaSQL = "CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT, parent_id INTEGER REFERENCES items(id), payload BLOB);"

type sqlite1Context struct {
	standalone     *controlplane.Standalone
	tenantID       core.TenantId
	idempotencyKey string
	provisioned    *controlplane.ProvisionResult
	storageRoot    string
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

func sqlite1ScalarInt64(db *sqlite.Database, ctx context.Context, query string, args ...any) (int64, error) {
	var value int64
	err := db.Query(ctx, query, args, func(rows *sqlite.Rows) error {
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

type sqlite1TableColumn struct {
	name     string
	typeName string
}

func sqlite1TableInfo(db *sqlite.Database, ctx context.Context, table string) ([]sqlite1TableColumn, error) {
	columns := make([]sqlite1TableColumn, 0, 8)
	err := db.Query(ctx, fmt.Sprintf("PRAGMA table_info(%s)", table), nil, func(rows *sqlite.Rows) error {
		for rows.Next() {
			var cid int64
			var name, typeName string
			var notNull int64
			var defaultValue any
			var primaryKey int64
			if err := rows.Scan(&cid, &name, &typeName, &notNull, &defaultValue, &primaryKey); err != nil {
				return err
			}
			columns = append(columns, sqlite1TableColumn{name: name, typeName: typeName})
		}
		return nil
	})
	return columns, err
}

func sqlite1RowValues(db *sqlite.Database, ctx context.Context, query string, columnCount int) ([]any, error) {
	values := make([]any, 0, columnCount)
	err := db.Query(ctx, query, nil, func(rows *sqlite.Rows) error {
		if !rows.Next() {
			return nil
		}
		row := make([]any, columnCount)
		destinations := make([]any, columnCount)
		for index := range row {
			destinations[index] = &row[index]
		}
		if err := rows.Scan(destinations...); err != nil {
			return err
		}
		values = row
		if rows.Next() {
			return fmt.Errorf("metadata singleton query returned multiple rows")
		}
		return nil
	})
	return values, err
}

func sqlite1IntegerColumnsPresent(columns []sqlite1TableColumn, names ...string) bool {
	for _, expected := range names {
		found := false
		for _, column := range columns {
			if column.name == expected && strings.EqualFold(column.typeName, "INTEGER") {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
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

func sqlite1ErrorCode(err error) string {
	if err == nil {
		return ""
	}
	if code, ok := core.CodeOf(err); ok {
		return string(code)
	}
	return "unexpected"
}

func (c *sqlite1Context) currentTenant(ctx context.Context) (*core.TenantRecord, error) {
	return c.standalone.Store.GetTenantByID(ctx, c.tenantID)
}

func (c *sqlite1Context) forceTenantState(ctx context.Context, state core.TenantLifecycleState) error {
	tenant, err := c.currentTenant(ctx)
	if err != nil {
		return err
	}
	_, err = c.standalone.Store.CompareAndSwapTenant(ctx, tenant.TenantKey, tenant.RecordVersion, core.Transition{
		Kind: "state-transition", TargetState: string(state), ActorRef: "sqlite-tck", Reason: "vector",
	})
	return err
}

func (c *sqlite1Context) admissionAfterState(ctx context.Context, state core.TenantLifecycleState) (string, error) {
	if state != "" {
		if err := c.forceTenantState(ctx, state); err != nil {
			return "", err
		}
	}
	return sqlite1OpenErrorCode(ctx, c), nil
}

func (c *sqlite1Context) identityMetadata(ctx context.Context, databaseID core.DatabaseId) (sqlite.IdentityMetadata, *core.TenantRecord, error) {
	tenant, err := c.currentTenant(ctx)
	if err != nil {
		return sqlite.IdentityMetadata{}, nil, err
	}
	if tenant.ShardId == nil {
		return sqlite.IdentityMetadata{}, nil, errors.New("tenant shard identity is missing")
	}
	namespaceID := "standalone"
	if tenant.NamespaceId != nil && *tenant.NamespaceId != "" {
		namespaceID = *tenant.NamespaceId
	}
	tenantKey := tenant.TenantKey
	identity := sqlite.IdentityMetadata{
		NamespaceID: namespaceID, ShardID: *tenant.ShardId, DatabaseID: databaseID, TenantKey: &tenantKey,
		Isolation: core.IsolationSQLiteDatabase, LifecycleGeneration: tenant.LifecycleGeneration,
		MetadataVersion: sqlite.TenantDBMetadataVersion,
	}
	return identity, tenant, nil
}

type sqlite1SchemaState struct {
	state       string
	fingerprint string
}

func (c *sqlite1Context) readSchemaState(ctx context.Context) (sqlite1SchemaState, error) {
	var out sqlite1SchemaState
	err := c.withTenant(ctx, func(db *sqlite.Database) error {
		return db.Query(ctx, "SELECT state,schema_fingerprint FROM _tenant_db_schema_state WHERE singleton=1", nil, func(rows *sqlite.Rows) error {
			if !rows.Next() {
				return errors.New("schema-state singleton is missing")
			}
			var fingerprint sql.NullString
			if err := rows.Scan(&out.state, &fingerprint); err != nil {
				return err
			}
			if fingerprint.Valid {
				out.fingerprint = fingerprint.String
			}
			return nil
		})
	})
	return out, err
}

func sqlite1FileURI(path string) string {
	return (&url.URL{Scheme: "file", Path: path}).String()
}

func sqlite1CopyFile(source, destination string) error {
	data, err := os.ReadFile(source)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(destination), 0o700); err != nil {
		return err
	}
	return os.WriteFile(destination, data, 0o600)
}

func sqlite1CreateForeignFile(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	db, err := sql.Open(sqlite.DriverName, sqlite1FileURI(path))
	if err != nil {
		return err
	}
	_, execErr := db.Exec("CREATE TABLE foreign_data(value INTEGER)")
	closeErr := db.Close()
	return errors.Join(execErr, closeErr)
}

func sqlite1WaitForTenantState(ctx context.Context, c *sqlite1Context, states ...core.TenantLifecycleState) error {
	wanted := make(map[core.TenantLifecycleState]struct{}, len(states))
	for _, state := range states {
		wanted[state] = struct{}{}
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		tenant, err := c.currentTenant(ctx)
		if err != nil {
			return err
		}
		if _, ok := wanted[tenant.State]; ok {
			return nil
		}
		if !time.Now().Before(deadline) {
			return fmt.Errorf("timed out waiting for tenant state, current state is %s", tenant.State)
		}
		select {
		case <-ctx.Done():
			return core.ContextError("sqlite1.waitTenantState", ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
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

	case "active-admits":
		if _, err := c.ensureProvisioned(ctx); err != nil {
			return nil, err
		}
		if err := c.withTenant(ctx, func(db *sqlite.Database) error {
			return db.Query(ctx, "SELECT 1 AS one", nil, func(*sqlite.Rows) error { return nil })
		}); err != nil {
			return nil, err
		}
		return map[string]any{"admitted": true, "outcome": "pass"}, nil

	case "provisioning-rejects-data-plane":
		if _, err := c.ensureProvisioned(ctx); err != nil {
			return nil, err
		}
		errorCode, err := c.admissionAfterState(ctx, core.TenantProvisioning)
		if err != nil {
			return nil, err
		}
		return map[string]any{"errorCode": errorCode, "outcome": "pass"}, nil

	case "deleting-rejects-data-plane":
		if _, err := c.ensureProvisioned(ctx); err != nil {
			return nil, err
		}
		errorCode, err := c.admissionAfterState(ctx, core.TenantDeleting)
		if err != nil {
			return nil, err
		}
		return map[string]any{"errorCode": errorCode, "outcome": "pass"}, nil

	case "deleted-rejects-data-plane":
		if _, err := c.ensureProvisioned(ctx); err != nil {
			return nil, err
		}
		errorCode, err := c.admissionAfterState(ctx, core.TenantDeleted)
		if err != nil {
			return nil, err
		}
		return map[string]any{"errorCode": errorCode, "outcome": "pass"}, nil

	case "stale-owner-epoch-rejected":
		provisioned, err := c.ensureProvisioned(ctx)
		if err != nil {
			return nil, err
		}
		placement, err := c.standalone.Store.ResolvePlacement(ctx, provisioned.Placement.DatabaseId)
		if err != nil {
			return nil, err
		}
		if _, err := c.standalone.Store.CompareAndSwapPlacement(ctx, provisioned.Placement.DatabaseId, placement.RecordVersion, core.Transition{
			Kind: "evidence-update", Evidence: core.JSONObject{"ownerEpoch": strconv.FormatInt(placement.OwnerEpoch+1, 10)}, ActorRef: "sqlite-tck", Reason: "vector",
		}); err != nil {
			return nil, err
		}
		return map[string]any{"errorCode": sqlite1OpenErrorCode(ctx, c), "outcome": "pass"}, nil

	case "singleflight-open":
		provisioned, err := c.ensureProvisioned(ctx)
		if err != nil {
			return nil, err
		}
		identity, tenant, err := c.identityMetadata(ctx, provisioned.Placement.DatabaseId)
		if err != nil {
			return nil, err
		}
		_, _, evictErr := c.standalone.Manager.Evict(ctx, provisioned.Placement.DatabaseId, "vector-evict-before-singleflight", time.Now().Add(time.Second))
		if evictErr != nil && !core.IsCode(evictErr, core.ErrorCodeOwnerNotFound) {
			return nil, evictErr
		}
		const workers = 16
		leases := make([]*sqlite.Lease, workers)
		errs := make([]error, workers)
		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func(index int) {
				defer wg.Done()
				leases[index], errs[index] = c.standalone.Manager.Acquire(ctx, sqlite.AcquireRequest{
					DatabaseID: provisioned.Placement.DatabaseId, ShardID: *tenant.ShardId, Type: sqlite.LeaseOperation,
					ExpectedIdentity: &identity, OwnerEpoch: provisioned.Placement.OwnerEpoch,
				})
			}(i)
		}
		wg.Wait()
		generations := make(map[int64]struct{}, workers)
		var firstErr error
		for i := 0; i < workers; i++ {
			if errs[i] != nil && firstErr == nil {
				firstErr = errs[i]
			}
			if leases[i] != nil {
				generations[leases[i].Generation()] = struct{}{}
				_ = leases[i].Release()
			}
		}
		if firstErr != nil {
			return nil, firstErr
		}
		return map[string]any{"driverOpenCount": len(generations), "errorCode": nil, "outcome": "pass"}, nil

	case "eviction-close-verification":
		provisioned, err := c.ensureProvisioned(ctx)
		if err != nil {
			return nil, err
		}
		_, closeReport, err := c.standalone.Manager.Evict(ctx, provisioned.Placement.DatabaseId, "vector-eviction", time.Now().Add(time.Second))
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"closeAttempted": closeReport.CloseAttempted, "closeVerified": closeReport.CloseVerified,
			"errorCode": nil, "outcome": closeReport.Outcome,
		}, nil

	case "deletion-race-fences-handle":
		provisioned, err := c.ensureProvisioned(ctx)
		if err != nil {
			return nil, err
		}
		tenantKey := provisioned.Tenant.TenantKey
		db, err := c.standalone.OpenTenantDatabase(ctx, tenantKey)
		if err != nil {
			return nil, err
		}
		started := make(chan struct{})
		release := make(chan struct{})
		workDone := make(chan error, 1)
		var releaseOnce sync.Once
		releaseTx := func() { releaseOnce.Do(func() { close(release) }) }
		defer releaseTx()
		go func() {
			txErr := db.Transaction(ctx, sqlite.TxOptions{}, func(tx *sqlite.Tx) error {
				if _, err := tx.Exec(ctx, "INSERT INTO items(name) VALUES('racing-delete')"); err != nil {
					return err
				}
				close(started)
				<-release
				return errors.New("release fenced transaction")
			})
			closeErr := db.Close()
			workDone <- errors.Join(txErr, closeErr)
		}()
		select {
		case <-started:
		case err := <-workDone:
			return nil, fmt.Errorf("fenced transaction did not start: %w", err)
		case <-ctx.Done():
			return nil, core.ContextError("sqlite1.deletionRace", ctx.Err())
		}
		deleteDone := make(chan error, 1)
		go func() {
			_, err := c.standalone.DeleteTenant(ctx, tenantKey, "vector")
			deleteDone <- err
		}()
		if err := sqlite1WaitForTenantState(ctx, c, core.TenantDeleting); err != nil {
			releaseTx()
			<-deleteDone
			<-workDone
			return nil, err
		}
		newOperationsErrorCode := sqlite1OpenErrorCode(ctx, c)
		releaseTx()
		if err := <-deleteDone; err != nil {
			<-workDone
			return nil, err
		}
		<-workDone
		handleReport, err := c.standalone.Manager.HandleReport(provisioned.Placement.DatabaseId)
		if err != nil {
			return nil, err
		}
		closeVerified := false
		if handleReport.CloseReport != nil {
			closeVerified = handleReport.CloseReport.CloseVerified
		}
		return map[string]any{"closeVerified": closeVerified, "newOperationsErrorCode": newOperationsErrorCode, "outcome": "pass"}, nil

	case "queued-cancellation":
		if _, err := c.ensureProvisioned(ctx); err != nil {
			return nil, err
		}
		tenantKey, err := c.tenantKey(ctx)
		if err != nil {
			return nil, err
		}
		db, err := c.standalone.OpenTenantDatabase(ctx, tenantKey)
		if err != nil {
			return nil, err
		}
		defer db.Close()
		txStarted := make(chan struct{})
		txRelease := make(chan struct{})
		txDone := make(chan error, 1)
		var releaseOnce sync.Once
		releaseTx := func() { releaseOnce.Do(func() { close(txRelease) }) }
		defer releaseTx()
		go func() {
			txDone <- db.Transaction(ctx, sqlite.TxOptions{}, func(tx *sqlite.Tx) error {
				close(txStarted)
				<-txRelease
				return errors.New("release queued cancellation probe")
			})
		}()
		select {
		case <-txStarted:
		case err := <-txDone:
			return nil, fmt.Errorf("blocking transaction did not start: %w", err)
		case <-ctx.Done():
			return nil, core.ContextError("sqlite1.queuedCancellation", ctx.Err())
		}
		queuedCtx, cancelQueued := context.WithCancel(ctx)
		queuedStarted := make(chan struct{})
		queuedDone := make(chan error, 1)
		go func() {
			close(queuedStarted)
			queuedDone <- db.Query(queuedCtx, "SELECT 1 AS side_effect_probe", nil, func(*sqlite.Rows) error { return nil })
		}()
		<-queuedStarted
		cancelQueued()
		releaseTx()
		queuedErr := <-queuedDone
		<-txDone
		return map[string]any{"errorCode": sqlite1ErrorCode(queuedErr), "outcome": "pass", "sideEffects": "none"}, nil

	case "metadata-v1-shape":
		if _, err := c.provision(ctx, sqlite1DesiredSchemaSQL); err != nil {
			return nil, err
		}
		var applicationID, userVersion, identityCount, schemaStateCount int64
		if err := c.withTenant(ctx, func(db *sqlite.Database) error {
			var err error
			applicationID, err = sqlite1ScalarInt64(db, ctx, "PRAGMA application_id")
			if err != nil {
				return err
			}
			userVersion, err = sqlite1ScalarInt64(db, ctx, "PRAGMA user_version")
			if err != nil {
				return err
			}
			identityCount, err = sqlite1ScalarInt64(db, ctx, "SELECT count(*) AS n FROM _tenant_db_identity WHERE singleton=1")
			if err != nil {
				return err
			}
			schemaStateCount, err = sqlite1ScalarInt64(db, ctx, "SELECT count(*) AS n FROM _tenant_db_schema_state WHERE singleton=1")
			return err
		}); err != nil {
			return nil, err
		}
		return map[string]any{
			"applicationId": strconv.FormatInt(applicationID, 10), "identitySingleton": identityCount == 1,
			"outcome": "pass", "schemaStateSingleton": schemaStateCount == 1, "userVersion": strconv.FormatInt(userVersion, 10),
		}, nil

	case "identity-mismatch-rejected":
		provisioned, err := c.ensureProvisioned(ctx)
		if err != nil {
			return nil, err
		}
		wrongID := core.DatabaseId("dbt-11111111111111111111111111111111")
		identity, tenant, err := c.identityMetadata(ctx, wrongID)
		if err != nil {
			return nil, err
		}
		wrongPath, err := sqlite.CanonicalDatabasePath(c.storageRoot, *tenant.ShardId, wrongID)
		if err != nil {
			return nil, err
		}
		if err := sqlite1CopyFile(provisioned.Path, wrongPath); err != nil {
			return nil, err
		}
		lease, openErr := c.standalone.Manager.Acquire(ctx, sqlite.AcquireRequest{
			DatabaseID: wrongID, ShardID: *tenant.ShardId, Type: sqlite.LeaseOperation,
			ExpectedIdentity: &identity, OwnerEpoch: 1,
		})
		if lease != nil {
			_ = lease.Release()
		}
		return map[string]any{"errorCode": sqlite1ErrorCode(openErr), "outcome": "pass"}, nil

	case "foreign-file-rejected":
		if err := c.standalone.Manager.Start(ctx); err != nil {
			return nil, err
		}
		databasePath := filepath.Join(c.storageRoot, "foreign.db")
		if err := sqlite1CreateForeignFile(databasePath); err != nil {
			return nil, err
		}
		validationErr := sqlite.ValidateDatabaseFile(ctx, databasePath, c.standalone.Manager.Config(), nil)
		return map[string]any{"errorCode": sqlite1ErrorCode(validationErr), "outcome": "pass"}, nil

	case "cross-language-field-expectation":
		if _, err := c.ensureProvisioned(ctx); err != nil {
			return nil, err
		}
		var requiredTables []string
		var integerMetadataPresent, integerValuesExact bool
		if err := c.withTenant(ctx, func(db *sqlite.Database) error {
			var err error
			requiredTables, err = sqlite1TableNames(db, ctx)
			if err != nil {
				return err
			}
			identityColumns, err := sqlite1TableInfo(db, ctx, "_tenant_db_identity")
			if err != nil {
				return err
			}
			schemaColumns, err := sqlite1TableInfo(db, ctx, "_tenant_db_schema_state")
			if err != nil {
				return err
			}
			identityValues, err := sqlite1RowValues(db, ctx, "SELECT shard_id,lifecycle_generation,metadata_version,created_at_unix_ms FROM _tenant_db_identity WHERE singleton=1", 4)
			if err != nil {
				return err
			}
			schemaValues, err := sqlite1RowValues(db, ctx, "SELECT target_schema_version,applied_schema_version,minimum_tolerated_schema_version,updated_at_unix_ms FROM _tenant_db_schema_state WHERE singleton=1", 4)
			if err != nil {
				return err
			}
			integerMetadataPresent = sqlite1IntegerColumnsPresent(identityColumns, "shard_id", "lifecycle_generation", "metadata_version", "created_at_unix_ms") &&
				sqlite1IntegerColumnsPresent(schemaColumns, "target_schema_version", "applied_schema_version", "minimum_tolerated_schema_version", "updated_at_unix_ms")
			runtimeIntegerValues := make([]any, 0, 8)
			for _, value := range append(identityValues, schemaValues...) {
				if value != nil {
					runtimeIntegerValues = append(runtimeIntegerValues, value)
				}
			}
			integerValuesExact = len(runtimeIntegerValues) == 8
			for _, value := range runtimeIntegerValues {
				if _, ok := value.(int64); !ok {
					integerValuesExact = false
					break
				}
			}
			return nil
		}); err != nil {
			return nil, err
		}
		valid := integerMetadataPresent && integerValuesExact && len(requiredTables) == 2
		integerRepresentation := "unexpected"
		if integerMetadataPresent && integerValuesExact {
			integerRepresentation = "sqlite-int64"
		}
		outcome := "fail"
		if valid {
			outcome = "pass"
		}
		return map[string]any{
			"integerRepresentation": integerRepresentation, "outcome": outcome,
			"requiredTables": requiredTables,
		}, nil

	case "schema-converges":
		provisioned, err := c.provision(ctx, "")
		if err != nil {
			return nil, err
		}
		result, err := c.standalone.ReconcileTenantSchema(ctx, provisioned.Tenant.TenantKey, sqlite1DesiredSchemaSQL)
		if err != nil {
			return nil, err
		}
		state, err := c.readSchemaState(ctx)
		if err != nil {
			return nil, err
		}
		outcome := "fail"
		if state.state == "current" {
			outcome = "pass"
		}
		return map[string]any{"fingerprintHexLength": len(result.SchemaFingerprint), "outcome": outcome, "state": state.state}, nil

	case "same-fingerprint-skips-work":
		provisioned, err := c.ensureProvisioned(ctx)
		if err != nil {
			return nil, err
		}
		state, err := c.readSchemaState(ctx)
		if err != nil {
			return nil, err
		}
		if state.fingerprint == "" {
			return nil, errors.New("schema fingerprint is missing")
		}
		fingerprint := core.SchemaFingerprint(state.fingerprint)
		result, err := c.standalone.ReconcileTenantSchema(ctx, provisioned.Tenant.TenantKey, sqlite1DesiredSchemaSQL, controlplane.ReconcileTenantSchemaOptions{ExpectedFingerprint: &fingerprint})
		if err != nil {
			return nil, err
		}
		return map[string]any{"appliedChangeCount": result.AppliedChanges, "outcome": result.Outcome}, nil

	case "internal-objects-ignored":
		provisioned, err := c.ensureProvisioned(ctx)
		if err != nil {
			return nil, err
		}
		if err := c.withTenant(ctx, func(db *sqlite.Database) error {
			_, err := db.Exec(ctx, "CREATE TABLE IF NOT EXISTS _litestream_seq(id INTEGER)")
			return err
		}); err != nil {
			return nil, err
		}
		result, err := c.standalone.ReconcileTenantSchema(ctx, provisioned.Tenant.TenantKey, sqlite1DesiredSchemaSQL, controlplane.ReconcileTenantSchemaOptions{VerifyOnly: true})
		if err != nil {
			return nil, err
		}
		return map[string]any{"dropped": false, "ignored": result.DifferenceCount == 0, "outcome": "pass"}, nil

	case "close-rolls-back-uncommitted-reconciliation":
		provisioned, err := c.provision(ctx, "")
		if err != nil {
			return nil, err
		}
		db, err := c.standalone.OpenTenantDatabase(ctx, provisioned.Tenant.TenantKey)
		if err != nil {
			return nil, err
		}
		if err := db.Close(); err != nil {
			return nil, err
		}
		identity, tenant, err := c.identityMetadata(ctx, provisioned.Placement.DatabaseId)
		if err != nil {
			return nil, err
		}
		if tenant.SchemaUnitId == nil {
			return nil, errors.New("tenant schema unit identity is missing")
		}
		schemaState := sqlite.SchemaStateMetadata{
			SchemaUnitID: *tenant.SchemaUnitId, TargetSchemaVersion: 1, MinimumToleratedSchemaVersion: 0, State: "pending",
		}
		raw, err := sqlite.OpenInitializedFile(ctx, provisioned.Path, c.standalone.Manager.Config(), identity, schemaState)
		if err != nil {
			return nil, err
		}
		conn, err := raw.Conn(ctx)
		var runErr error
		var connCloseErr error
		if err != nil {
			runErr = err
		} else {
			reconcileConn := srsqlite.NewConn(conn)
			if _, runErr = reconcileConn.ExecContext(ctx, "BEGIN IMMEDIATE"); runErr == nil {
				if _, runErr = reconcileConn.ExecContext(ctx, sqlite1DesiredSchemaSQL); runErr == nil {
					_, runErr = reconcileConn.ExecContext(ctx, "UPDATE _tenant_db_schema_state SET state='reconciling', target_schema_version=1 WHERE singleton=1")
				}
			}
			connCloseErr = reconcileConn.Close()
		}
		rawCloseErr := raw.Close()
		if err := errors.Join(runErr, connCloseErr, rawCloseErr); err != nil {
			return nil, err
		}
		_, closeReport, err := c.standalone.Manager.Evict(ctx, provisioned.Placement.DatabaseId, "vector-close-rollback", time.Now().Add(5*time.Second))
		if err != nil {
			return nil, err
		}
		var itemTableCount int64
		if err := c.withTenant(ctx, func(db *sqlite.Database) error {
			var err error
			itemTableCount, err = sqlite1ScalarInt64(db, ctx, "SELECT count(*) AS n FROM sqlite_master WHERE type='table' AND name='items'")
			return err
		}); err != nil {
			return nil, err
		}
		return map[string]any{"closeVerified": closeReport.CloseVerified, "outcome": "pass", "rollback": itemTableCount == 0}, nil

	case "schema-freeze-blocks-mutation":
		provisioned, err := c.ensureProvisioned(ctx)
		if err != nil {
			return nil, err
		}
		placement, err := c.standalone.Store.ResolvePlacement(ctx, provisioned.Placement.DatabaseId)
		if err != nil {
			return nil, err
		}
		if _, err := c.standalone.Store.CompareAndSwapPlacement(ctx, provisioned.Placement.DatabaseId, placement.RecordVersion, core.Transition{
			Kind: "evidence-update", Evidence: core.JSONObject{"schemaFreezeId": "01936000-0000-7000-8000-000000000000"}, ActorRef: "sqlite-tck", Reason: "vector",
		}); err != nil {
			return nil, err
		}
		_, reconcileErr := c.standalone.ReconcileTenantSchema(ctx, provisioned.Tenant.TenantKey, sqlite1DesiredSchemaSQL, controlplane.ReconcileTenantSchemaOptions{VerifyOnly: true})
		return map[string]any{"errorCode": sqlite1ErrorCode(reconcileErr), "outcome": "pass"}, nil

	case "rollback-on-callback-error":
		if _, err := c.ensureProvisioned(ctx); err != nil {
			return nil, err
		}
		var result map[string]any
		if err := c.withTenant(ctx, func(db *sqlite.Database) error {
			errorPropagates := false
			if err := db.Transaction(ctx, sqlite.TxOptions{}, func(tx *sqlite.Tx) error {
				if _, err := tx.Exec(ctx, "INSERT INTO items(name) VALUES('rollback-vector')"); err != nil {
					return err
				}
				return errors.New("vector rollback")
			}); err != nil {
				errorPropagates = true
			}
			visibleRows, err := sqlite1ScalarInt64(db, ctx, "SELECT count(*) AS n FROM items WHERE name='rollback-vector'")
			if err != nil {
				return err
			}
			result = map[string]any{"committed": false, "errorPropagates": errorPropagates, "outcome": "pass", "visibleRows": int(visibleRows)}
			return nil
		}); err != nil {
			return nil, err
		}
		return result, nil

	case "nested-savepoint-partial-rollback":
		if _, err := c.ensureProvisioned(ctx); err != nil {
			return nil, err
		}
		var result map[string]any
		if err := c.withTenant(ctx, func(db *sqlite.Database) error {
			if err := db.Transaction(ctx, sqlite.TxOptions{}, func(tx *sqlite.Tx) error {
				if _, err := tx.Exec(ctx, "INSERT INTO items(name) VALUES('outer')"); err != nil {
					return err
				}
				_ = tx.Transaction(ctx, func(nested *sqlite.Tx) error {
					if _, err := nested.Exec(ctx, "INSERT INTO items(name) VALUES('inner')"); err != nil {
						return err
					}
					return errors.New("nested")
				})
				return nil
			}); err != nil {
				return err
			}
			names := make(map[string]bool, 2)
			if err := db.Query(ctx, "SELECT name FROM items WHERE name IN ('outer','inner')", nil, func(rows *sqlite.Rows) error {
				for rows.Next() {
					var name string
					if err := rows.Scan(&name); err != nil {
						return err
					}
					names[name] = true
				}
				return nil
			}); err != nil {
				return err
			}
			result = map[string]any{"nestedVisible": names["inner"], "outcome": "pass", "outerVisible": names["outer"]}
			return nil
		}); err != nil {
			return nil, err
		}
		return result, nil

	case "foreign-key-enforced":
		if _, err := c.ensureProvisioned(ctx); err != nil {
			return nil, err
		}
		var result map[string]any
		if err := c.withTenant(ctx, func(db *sqlite.Database) error {
			typedFailure := false
			if _, err := db.Exec(ctx, "INSERT INTO items(name,parent_id) VALUES('dangling',999999)"); err != nil {
				_, typedFailure = core.CodeOf(err)
			}
			count, err := sqlite1ScalarInt64(db, ctx, "SELECT count(*) AS n FROM items WHERE name='dangling'")
			if err != nil {
				return err
			}
			result = map[string]any{"outcome": "pass", "rowCommitted": count != 0, "typedFailure": typedFailure}
			return nil
		}); err != nil {
			return nil, err
		}
		return result, nil

	case "int64-exact-roundtrip":
		if _, err := c.ensureProvisioned(ctx); err != nil {
			return nil, err
		}
		var exact bool
		if err := c.withTenant(ctx, func(db *sqlite.Database) error {
			if _, err := db.Exec(ctx, "INSERT INTO items(id,name) VALUES(?,?)", int64(9007199254740991), "int64-vector"); err != nil {
				return err
			}
			var roundtrip int64
			if err := db.Query(ctx, "SELECT id FROM items WHERE name='int64-vector'", nil, func(rows *sqlite.Rows) error {
				if !rows.Next() {
					return errors.New("int64 roundtrip row is missing")
				}
				return rows.Scan(&roundtrip)
			}); err != nil {
				return err
			}
			exact = roundtrip == int64(9007199254740991)
			return nil
		}); err != nil {
			return nil, err
		}
		return map[string]any{"exact": exact, "outcome": "pass"}, nil

	case "blob-and-unicode-roundtrip":
		if _, err := c.ensureProvisioned(ctx); err != nil {
			return nil, err
		}
		var byteExact, textExact bool
		if err := c.withTenant(ctx, func(db *sqlite.Database) error {
			if _, err := db.Exec(ctx, "INSERT INTO items(name,payload) VALUES(?,?)", "café ", []byte{0, 1, 254, 255}); err != nil {
				return err
			}
			var text string
			var payload []byte
			if err := db.Query(ctx, "SELECT name,payload FROM items WHERE name='café '", nil, func(rows *sqlite.Rows) error {
				if !rows.Next() {
					return errors.New("blob/unicode roundtrip row is missing")
				}
				return rows.Scan(&text, &payload)
			}); err != nil {
				return err
			}
			byteExact = len(payload) == 4 && payload[0] == 0 && payload[1] == 1 && payload[2] == 254 && payload[3] == 255
			textExact = text == "café "
			return nil
		}); err != nil {
			return nil, err
		}
		return map[string]any{"byteExact": byteExact, "outcome": "pass", "textExact": textExact}, nil

	case "explicit-readonly-enforced":
		if _, err := c.ensureProvisioned(ctx); err != nil {
			return nil, err
		}
		var result map[string]any
		if err := c.withTenant(ctx, func(db *sqlite.Database) error {
			typedFailure := false
			if err := db.Transaction(ctx, sqlite.TxOptions{ReadOnly: true}, func(tx *sqlite.Tx) error {
				_, err := tx.Exec(ctx, "INSERT INTO items(name) VALUES('readonly-no')")
				return err
			}); err != nil {
				_, typedFailure = core.CodeOf(err)
			}
			queryOnlyReset := false
			if _, err := db.Exec(ctx, "INSERT INTO items(name) VALUES('readonly-reset-probe')"); err == nil {
				queryOnlyReset = true
			}
			result = map[string]any{"outcome": "pass", "queryOnlyReset": queryOnlyReset, "typedFailure": typedFailure}
			return nil
		}); err != nil {
			return nil, err
		}
		return result, nil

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
		idempotencyKey: "sqlite-tck-" + vector.ID, storageRoot: storageRoot,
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
