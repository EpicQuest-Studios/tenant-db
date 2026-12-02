package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	srsqlite "github.com/EpicQuest-Studios/schema-reconciler/go/sqlite"
	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func testOperationID(t *testing.T) core.OperationId {
	t.Helper()
	id, err := core.NewOperationId()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func testConfig(t *testing.T) Config {
	t.Helper()
	cfg := DefaultConfig(t.TempDir())
	cfg.StatementCachePerDB = 8
	cfg.StatementCacheProcess = 32
	cfg.MaxOpenDatabases = 8
	cfg.IdleCloseAfter = time.Hour
	return cfg
}

func testIdentity(t *testing.T) (core.DatabaseId, core.TenantKey, uint32, IdentityMetadata, SchemaStateMetadata) {
	t.Helper()
	databaseID, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	tenantKey, err := core.NewTenantKey()
	if err != nil {
		t.Fatal(err)
	}
	shardID := uint32(7)
	identity := IdentityMetadata{
		NamespaceID: "test", ShardID: shardID, DatabaseID: databaseID, TenantKey: &tenantKey,
		Isolation: core.IsolationSQLiteDatabase, LifecycleGeneration: 1, MetadataVersion: TenantDBMetadataVersion,
		CreatedAtUnixMillis: time.Now().UnixMilli(),
	}
	state := SchemaStateMetadata{SchemaUnitID: "unit-test", TargetSchemaVersion: 1, MinimumToleratedSchemaVersion: 0, State: "pending", UpdatedAtUnixMillis: time.Now().UnixMilli()}
	return databaseID, tenantKey, shardID, identity, state
}

func provisionTestDatabase(t *testing.T, cfg Config) (core.DatabaseId, uint32, string) {
	t.Helper()
	databaseID, _, shardID, identity, state := testIdentity(t)
	path, err := StageInitializePublishDatabase(context.Background(), cfg, shardID, identity, state, StagingPurposeProvision, testOperationID(t))
	if err != nil {
		t.Fatalf("provision database: %v", err)
	}
	return databaseID, shardID, path
}

func openTestDatabase(t *testing.T, manager *Manager, databaseID core.DatabaseId, shardID uint32) *Database {
	t.Helper()
	db, err := OpenDatabase(context.Background(), manager, AcquireRequest{DatabaseID: databaseID, ShardID: shardID})
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	return db
}

func TestMetadataOpenTransactionsAndTypes(t *testing.T) {
	cfg := testConfig(t)
	databaseID, shardID, path := provisionTestDatabase(t, cfg)
	if st, err := os.Stat(path); err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("published file mode/stat: %v %v", st, err)
	}
	if err := ValidateDatabaseFile(context.Background(), path, cfg, nil); err != nil {
		t.Fatalf("validate metadata file: %v", err)
	}
	manager := NewManager(cfg)
	if err := manager.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer manager.Close(context.Background())
	db := openTestDatabase(t, manager, databaseID, shardID)
	ctx := context.Background()
	if _, err := db.Exec(ctx, `CREATE TABLE parent (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `CREATE TABLE child (id INTEGER PRIMARY KEY, parent_id INTEGER NOT NULL REFERENCES parent(id), payload BLOB, big INTEGER, note TEXT)`); err != nil {
		t.Fatal(err)
	}
	err := db.Transaction(ctx, TxOptions{}, func(tx *Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO parent(id,name) VALUES(?,?)`, int64(1), "héllo "); err != nil {
			return err
		}
		nestedErr := tx.Transaction(ctx, func(nested *Tx) error {
			if _, err := nested.Exec(ctx, `INSERT INTO child(parent_id,payload,big,note) VALUES(?,?,?,?)`, 1, []byte{0, 1, 255}, int64(1<<62), " rollback "); err != nil {
				return err
			}
			return errors.New("force nested rollback")
		})
		if nestedErr == nil {
			return errors.New("nested rollback was not reported")
		}
		_, err := tx.Exec(ctx, `INSERT INTO child(parent_id,payload,big,note) VALUES(?,?,?,?)`, 1, []byte{0, 1, 255}, int64(1<<62), "committed")
		return err
	})
	if err != nil {
		t.Fatalf("transaction: %v", err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO child(parent_id) VALUES(999)`); err == nil {
		t.Fatal("foreign key violation was not enforced")
	}
	var count int
	var big int64
	var note string
	var payload []byte
	err = db.Query(ctx, `SELECT COUNT(*), MAX(big), MAX(note), MAX(payload) FROM child`, nil, func(rows *Rows) error {
		if !rows.Next() {
			return errors.New("missing aggregate row")
		}
		return rows.Scan(&count, &big, &note, &payload)
	})
	if err != nil {
		t.Fatal(err)
	}
	if count != 1 || big != int64(1<<62) || note != "committed" || len(payload) != 3 || payload[2] != 255 {
		t.Fatalf("bad typed roundtrip count=%d big=%d note=%q payload=%v", count, big, note, payload)
	}
	err = db.Transaction(ctx, TxOptions{ReadOnly: true}, func(tx *Tx) error {
		if err := tx.Query(ctx, `SELECT name FROM parent`, nil, func(rows *Rows) error { return nil }); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO parent(id,name) VALUES(2,'x')`)
		if err == nil {
			return errors.New("read-only transaction accepted a write")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("read-only transaction: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `SELECT 1`); !core.IsCode(err, core.ErrorCodeDatabaseClosed) {
		t.Fatalf("use after close code=%v", err)
	}
}

func TestSingleflightEvictionDrainAndCancellation(t *testing.T) {
	cfg := testConfig(t)
	databaseID, shardID, _ := provisionTestDatabase(t, cfg)
	manager := NewManager(cfg)
	if err := manager.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer manager.Close(context.Background())
	ctx := context.Background()
	const workers = 16
	leases := make([]*Lease, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			leases[i], errs[i] = manager.Acquire(ctx, AcquireRequest{DatabaseID: databaseID, ShardID: shardID})
		}(i)
	}
	wg.Wait()
	for i := range errs {
		if errs[i] != nil {
			t.Fatalf("acquire %d: %v", i, errs[i])
		}
		if leases[i].Generation() != leases[0].Generation() {
			t.Fatalf("singleflight generation mismatch %d != %d", leases[i].Generation(), leases[0].Generation())
		}
	}
	report, err := manager.HandleReport(databaseID)
	if err != nil {
		t.Fatal(err)
	}
	if report.LeaseCount != workers {
		t.Fatalf("bad report %+v", report)
	}
	for i := 1; i < workers; i++ {
		if err := leases[i].Release(); err != nil {
			t.Fatal(err)
		}
	}
	shortCtx, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
	defer cancel()
	if _, err := manager.Drain(shortCtx, databaseID, "test-drain", time.Now().Add(30*time.Millisecond)); !core.IsCode(err, core.ErrorCodeDeadlineExceeded) && !core.IsCode(err, core.ErrorCodeCancelled) {
		t.Fatalf("drain with outstanding lease error=%v", err)
	}
	if _, err := leases[0].Database().Exec(ctx, `SELECT 1`); !core.IsCode(err, core.ErrorCodeDatabaseClosed) {
		t.Fatalf("draining continuation error=%v", err)
	}
	if err := leases[0].Release(); err != nil {
		t.Fatal(err)
	}
	// The first drain may already have transitioned the entry; eviction is the close authority.
	_, closeReport, err := manager.Evict(ctx, databaseID, "test-eviction", time.Now().Add(5*time.Second))
	if err != nil {
		t.Fatalf("evict: %v", err)
	}
	if !closeReport.CloseVerified {
		t.Fatalf("close not verified: %+v", closeReport)
	}
	cancelled, cancelAcquire := context.WithCancel(ctx)
	cancelAcquire()
	if _, err := manager.Acquire(cancelled, AcquireRequest{DatabaseID: databaseID, ShardID: shardID}); !core.IsCode(err, core.ErrorCodeCancelled) {
		t.Fatalf("cancelled acquire error=%v", err)
	}
}

func TestRegistryTenantCASAndIdempotency(t *testing.T) {
	cfg := testConfig(t)
	store, err := OpenEmbeddedStore(context.Background(), filepath.Join(cfg.StorageRoot, "registry.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close(context.Background())
	ctx := context.Background()
	tenantID := core.TenantId("tenant-a")
	tenantKey, _ := core.NewTenantKey()
	databaseID, _ := core.NewSQLiteDatabaseId()
	shard := uint32(3)
	now := time.Now().UTC().Truncate(time.Millisecond)
	record := core.TenantRecord{TenantId: &tenantID, TenantKey: tenantKey, Isolation: core.IsolationSQLiteDatabase, State: core.TenantProvisioning,
		DatabaseId: &databaseID, ShardId: &shard, LifecycleGeneration: 1, CreatedAt: now, UpdatedAt: now, RecordVersion: 1}
	created, err := store.CreateTenant(ctx, record, "same-operation")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	again, err := store.CreateTenant(ctx, record, "same-operation")
	if err != nil {
		t.Fatalf("idempotent create: %v", err)
	}
	if again.TenantKey != created.TenantKey {
		t.Fatal("idempotency returned a different tenant")
	}
	if _, err := store.CompareAndSwapTenant(ctx, tenantKey, 99, core.Transition{TargetState: string(core.TenantActive)}); !core.IsCode(err, core.ErrorCodeRegistryConflict) {
		t.Fatalf("CAS conflict error=%v", err)
	}
	updated, err := store.CompareAndSwapTenant(ctx, tenantKey, created.RecordVersion, core.Transition{TargetState: string(core.TenantActive)})
	if err != nil {
		t.Fatalf("CAS tenant: %v", err)
	}
	if updated.State != core.TenantActive || updated.RecordVersion <= created.RecordVersion {
		t.Fatalf("bad CAS result %+v", updated)
	}
	loaded, err := store.GetTenantByID(ctx, tenantID)
	if err != nil || loaded.TenantKey != tenantKey {
		t.Fatalf("tenant id lookup: %v %+v", err, loaded)
	}
	page, err := store.ListTenants(ctx, core.TenantFilter{}, core.PageRequest{Limit: intPtr(1)})
	if err != nil || len(page.Items) != 1 {
		t.Fatalf("list tenants: %v %+v", err, page)
	}
}

func intPtr(v int) *int { return &v }

func TestSchemaReconcilerConvergesAndIgnoresInternalObjects(t *testing.T) {
	cfg := testConfig(t)
	databaseID, shardID, _ := provisionTestDatabase(t, cfg)
	manager := NewManager(cfg)
	if err := manager.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer manager.Close(context.Background())
	db := openTestDatabase(t, manager, databaseID, shardID)
	defer db.Close()
	result, err := db.ReconcileSchema(context.Background(), SchemaReconcileRequest{
		SchemaUnitID: "unit-test", TargetSchemaVersion: 1, MinimumToleratedSchemaVersion: 0,
		DesiredSQL: `CREATE TABLE app_items (id INTEGER PRIMARY KEY, name TEXT NOT NULL);`,
	})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if result.AppliedChanges == 0 || result.SchemaFingerprint == "" {
		t.Fatalf("bad reconcile result %+v", result)
	}
	if _, err := db.Exec(context.Background(), `INSERT INTO app_items(id,name) VALUES(1,'ok')`); err != nil {
		t.Fatalf("reconciled table unusable: %v", err)
	}
	var internalCount int
	if err := db.Query(context.Background(), `SELECT COUNT(*) FROM sqlite_master WHERE name IN ('_tenant_db_identity','_tenant_db_schema_state')`, nil, func(rows *Rows) error {
		if rows.Next() {
			return rows.Scan(&internalCount)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if internalCount != 2 {
		t.Fatalf("internal metadata objects missing: %d", internalCount)
	}
	second, err := db.ReconcileSchema(context.Background(), SchemaReconcileRequest{
		SchemaUnitID: "unit-test", TargetSchemaVersion: 1, MinimumToleratedSchemaVersion: 0,
		DesiredSQL: `CREATE TABLE app_items (id INTEGER PRIMARY KEY, name TEXT NOT NULL);`,
	})
	if err != nil {
		t.Fatalf("second reconcile: %v", err)
	}
	if second.Skipped || second.Outcome != "up-to-date" {
		t.Fatalf("current version without a fingerprint expectation did not verify drift: %+v", second)
	}
	third, err := db.ReconcileSchema(context.Background(), SchemaReconcileRequest{
		SchemaUnitID: "unit-test", TargetSchemaVersion: 1, MinimumToleratedSchemaVersion: 0,
		DesiredSQL: `CREATE TABLE app_items (id INTEGER PRIMARY KEY, name TEXT NOT NULL);`, ExpectedSchemaFingerprint: &result.SchemaFingerprint,
	})
	if err != nil {
		t.Fatalf("fingerprint-matched reconcile: %v", err)
	}
	if !third.Skipped || third.Outcome != "skipped" {
		t.Fatalf("matching current version/fingerprint was not skipped: %+v", third)
	}
	if _, err := db.ReconcileSchema(context.Background(), SchemaReconcileRequest{
		SchemaUnitID: "unit-test", TargetSchemaVersion: 2, MinimumToleratedSchemaVersion: 0,
		DesiredSQL: `CREATE TABLE blocked_table (id INTEGER PRIMARY KEY);`, SchemaFrozen: true,
	}); !core.IsCode(err, core.ErrorCodeSchemaFrozen) {
		t.Fatalf("schema freeze error=%v", err)
	}
}

func TestRegistryRejectsForeignMetadataAndUnsafePaths(t *testing.T) {
	cfg := testConfig(t)
	databaseID, _, shardID, identity, state := testIdentity(t)
	path, err := CanonicalDatabasePath(cfg.StorageRoot, shardID, databaseID)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	raw, err := sql.Open(DriverName, sqliteURI(path))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec(`CREATE TABLE ordinary(id INTEGER)`); err != nil {
		t.Fatal(err)
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := ValidateDatabaseFile(context.Background(), path, cfg, &identity); err == nil {
		t.Fatal("foreign sqlite file passed validation")
	}
	_ = os.Remove(path)
	if _, err := StageInitializePublishDatabase(context.Background(), cfg, shardID, identity, state, StagingPurposeProvision, testOperationID(t)); err != nil {
		t.Fatalf("stage publish: %v", err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := StageInitializePublishDatabase(context.Background(), cfg, shardID, identity, state, StagingPurposeProvision, testOperationID(t)); err != nil {
		t.Fatalf("exact duplicate publish error=%v", err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprintf("%x", before) != fmt.Sprintf("%x", after) {
		t.Fatal("duplicate publish overwrote canonical file")
	}
}

func TestSQLiteReconcilerConnRollbackOnClose(t *testing.T) {
	cfg := testConfig(t)
	databaseID, shardID, _ := provisionTestDatabase(t, cfg)
	manager := NewManager(cfg)
	if err := manager.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer manager.Close(context.Background())
	lease, err := manager.Acquire(context.Background(), AcquireRequest{DatabaseID: databaseID, ShardID: shardID})
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()
	raw, err := lease.entry.db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	conn := srsqlite.NewConn(raw)
	if _, err := conn.ExecContext(context.Background(), "BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(context.Background(), `CREATE TABLE rollback_on_close_probe(id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	// Deliberately close without COMMIT. The SQLite-specific adapter owns rollback
	// of its explicit transaction statement on close.
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err = lease.entry.db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	var count int
	if err := raw.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM sqlite_master WHERE name='rollback_on_close_probe'`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatal("uncommitted reconciler transaction survived connection close")
	}
}

type testReplicationAdapter struct{ inventory *core.OwnedObjectInventory }

func (a testReplicationAdapter) EnrollReplica(context.Context, core.DatabaseId, core.SafePath, core.ReplicaConfig) (*core.ReplicaEnrollment, error) {
	return nil, nil
}
func (a testReplicationAdapter) GetReplicaPosition(context.Context, core.DatabaseId) (*core.ReplicaPosition, error) {
	return nil, nil
}
func (a testReplicationAdapter) WaitForReplicaBarrier(context.Context, core.DatabaseId, core.WriteFence) (*core.ReplicaBarrierReport, error) {
	return nil, nil
}
func (a testReplicationAdapter) PauseReplica(context.Context, core.DatabaseId, string) (*core.ReplicaPauseReport, error) {
	return nil, nil
}
func (a testReplicationAdapter) ResumeReplica(context.Context, core.DatabaseId) error { return nil }
func (a testReplicationAdapter) DetachReplica(context.Context, core.DatabaseId, *core.WriteFence) (*core.ReplicaDetachReport, error) {
	return nil, nil
}
func (a testReplicationAdapter) PurgeReplica(context.Context, string, core.PurgeScope) (*core.ReplicaPurgeReceipt, error) {
	return nil, nil
}
func (a testReplicationAdapter) OwnedObjects(context.Context, string) (*core.OwnedObjectInventory, error) {
	return a.inventory, nil
}
func (a testReplicationAdapter) CheckpointReplicaAware(context.Context, core.DatabaseId, core.CheckpointMode) (*core.CheckpointReport, error) {
	return nil, nil
}

func TestSchemaReconcilerUsesReplicationOwnedObjectInventory(t *testing.T) {
	cfg := testConfig(t)
	databaseID, shardID, _ := provisionTestDatabase(t, cfg)
	manager := NewManager(cfg)
	if err := manager.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer manager.Close(context.Background())
	db := openTestDatabase(t, manager, databaseID, shardID)
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, `CREATE TABLE _repl_owned_state(id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	_, err := db.ReconcileSchema(ctx, SchemaReconcileRequest{
		SchemaUnitID: "unit-test", TargetSchemaVersion: 1, MinimumToleratedSchemaVersion: 0,
		DesiredSQL:         `CREATE TABLE app_visible(id INTEGER PRIMARY KEY);`,
		ReplicationAdapter: testReplicationAdapter{inventory: &core.OwnedObjectInventory{Objects: []core.JSONObject{{"name": "_repl_owned_state"}}}},
	})
	if err != nil {
		t.Fatalf("reconcile with replication-owned object: %v", err)
	}
	var count int
	if err := db.Query(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE name='_repl_owned_state'`, nil, func(rows *Rows) error {
		if rows.Next() {
			return rows.Scan(&count)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("replication-owned object was not preserved/filtered: %d", count)
	}
}

func TestNestedSavepointFacadeCannotEscapeLexicalScope(t *testing.T) {
	cfg := testConfig(t)
	databaseID, shardID, _ := provisionTestDatabase(t, cfg)
	manager := NewManager(cfg)
	if err := manager.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer manager.Close(context.Background())
	db := openTestDatabase(t, manager, databaseID, shardID)
	defer db.Close()
	ctx := context.Background()
	var nested *Tx
	var outer *Tx
	err := db.Transaction(ctx, TxOptions{}, func(tx *Tx) error {
		outer = tx
		if err := tx.Transaction(ctx, func(inner *Tx) error {
			nested = inner
			_, err := inner.Exec(ctx, `SELECT 1`)
			return err
		}); err != nil {
			return err
		}
		if _, err := nested.Exec(ctx, `SELECT 1`); !core.IsCode(err, core.ErrorCodeDatabaseClosed) {
			t.Fatalf("nested facade after callback error=%v", err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := nested.Exec(ctx, `SELECT 1`); !core.IsCode(err, core.ErrorCodeDatabaseClosed) {
		t.Fatalf("nested facade after outer scope error=%v", err)
	}
	if _, err := outer.Exec(ctx, `SELECT 1`); !core.IsCode(err, core.ErrorCodeDatabaseClosed) {
		t.Fatalf("outer facade after scope error=%v", err)
	}
}

func TestCanonicalProvisioningStagingPathShape(t *testing.T) {
	operationID := testOperationID(t)
	databaseID, _, _, _, _ := testIdentity(t)
	path, err := CanonicalStagingDatabasePath(t.TempDir(), StagingPurposeProvision, operationID, databaseID)
	if err != nil {
		t.Fatal(err)
	}
	suffix := filepath.Join("sqlite", "staging", StagingPurposeProvision, string(operationID), string(databaseID)+".db")
	if !strings.HasSuffix(path, suffix) {
		t.Fatalf("staging path %q does not end with canonical suffix %q", path, suffix)
	}
}
