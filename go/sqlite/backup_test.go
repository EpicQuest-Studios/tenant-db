package sqlite

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func openBackupTestDatabase(t *testing.T, root string) (*Manager, *Database, core.DatabaseId, uint32) {
	t.Helper()
	ctx := context.Background()
	manager := NewManager(Config{StorageRoot: root})
	if err := manager.Start(ctx); err != nil {
		t.Fatal(err)
	}
	databaseID, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	tenantKey, err := core.NewTenantKey()
	if err != nil {
		t.Fatal(err)
	}
	identity := IdentityMetadata{NamespaceID: "test", ShardID: 3, DatabaseID: databaseID, TenantKey: &tenantKey, Isolation: core.IsolationSQLiteDatabase, LifecycleGeneration: 1, MetadataVersion: TenantDBMetadataVersion, CreatedAtUnixMillis: 1}
	schema := SchemaStateMetadata{SchemaUnitID: core.SchemaUnitId("sqlite-db/" + string(databaseID)), TargetSchemaVersion: 1, MinimumToleratedSchemaVersion: 1, State: "current", UpdatedAtUnixMillis: 1}
	operationID, err := core.NewOperationId()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := StageInitializePublishDatabase(ctx, manager.Config(), 3, identity, schema, StagingPurposeProvision, operationID); err != nil {
		t.Fatal(err)
	}
	db, err := OpenDatabase(ctx, manager, AcquireRequest{DatabaseID: databaseID, ShardID: 3, Type: LeaseOperation, ExpectedIdentity: &identity, OwnerEpoch: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `CREATE TABLE backup_items(id INTEGER PRIMARY KEY, value TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO backup_items(value) VALUES('backup-value')`); err != nil {
		t.Fatal(err)
	}
	return manager, db, databaseID, 3
}

func TestBackupToStagingOnlineAndVacuumValidation(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	manager, db, databaseID, shardID := openBackupTestDatabase(t, root)
	defer manager.Close(context.Background())
	defer db.Close()
	for _, method := range []BackupMethod{BackupMethodOnlineBackup, BackupMethodVacuumInto} {
		operationID, err := core.NewOperationId()
		if err != nil {
			t.Fatal(err)
		}
		staging, err := CanonicalStagingDatabasePath(root, "backup", operationID, databaseID)
		if err != nil {
			t.Fatal(err)
		}
		report, err := db.BackupToStaging(ctx, staging, BackupOptions{Method: method, IntegrityLevel: IntegrityQuick})
		if err != nil {
			t.Fatalf("%s backup: %v", method, err)
		}
		if report.ByteLength == 0 || len(report.Sha256) != 64 || !report.Validation.QuickCheck {
			t.Fatalf("%s report invalid: %+v", method, report)
		}
		if report.Identity.DatabaseID != databaseID || report.Identity.TenantKey == nil {
			t.Fatalf("backup metadata mismatch: %+v", report.Identity)
		}
		if _, err := os.Stat(staging); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(staging + "-wal"); !os.IsNotExist(err) {
			t.Fatalf("validated backup left wal sidecar: %v", err)
		}
		final := filepath.Join(t.TempDir(), "copy.db")
		if err := PublishStagedDatabase(ctx, staging, final); err != nil {
			t.Fatalf("publish %s: %v", method, err)
		}
		validation, err := ValidateSQLiteImageIntegrity(ctx, final, manager.Config(), &report.Identity, IntegrityFull)
		if err != nil {
			t.Fatalf("full validation %s: %v", method, err)
		}
		if !validation.IntegrityCheck || !validation.ForeignKeyCheck {
			t.Fatalf("full validation incomplete: %+v", validation)
		}
		_ = shardID
	}
}
