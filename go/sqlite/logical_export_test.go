package sqlite

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func readTarMember(t *testing.T, path, name string) []byte {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	tr := tar.NewReader(f)
	for {
		header, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if header.Name == name {
			data, err := io.ReadAll(tr)
			if err != nil {
				t.Fatal(err)
			}
			return data
		}
	}
	t.Fatalf("tar member %s not found", name)
	return nil
}

func TestLogicalCSVScalarLexicon(t *testing.T) {
	if got, err := decodeLogicalCSVValue(logicalCSVField{text: "NULL"}); err != nil || got != nil {
		t.Fatalf("bare NULL decode=%#v err=%v", got, err)
	}
	if got, err := decodeLogicalCSVValue(logicalCSVField{text: "NULL", quoted: true}); err != nil || got != "NULL" {
		t.Fatalf("quoted NULL decode=%#v err=%v", got, err)
	}
	if got, err := decodeLogicalCSVValue(logicalCSVField{text: "", quoted: true}); err != nil || got != "" {
		t.Fatalf("empty text decode=%#v err=%v", got, err)
	}
	if _, err := decodeLogicalCSVValue(logicalCSVField{text: ""}); err == nil {
		t.Fatal("bare empty field must not be a valid scalar")
	}
	if _, err := decodeLogicalCSVValue(logicalCSVField{text: "abc"}); err == nil {
		t.Fatal("bare text must not be a valid scalar")
	}
	if got, err := decodeLogicalCSVValue(logicalCSVField{text: "X'0001ff'"}); err != nil || !bytes.Equal(got.([]byte), []byte{0, 1, 255}) {
		t.Fatalf("blob decode=%#v err=%v", got, err)
	}
	if _, err := decodeLogicalCSVValue(logicalCSVField{text: "X'00FF'"}); err == nil {
		t.Fatal("uppercase blob hex is outside the canonical lexicon")
	}
}

func TestLogicalExportBundleTypedRoundTrip(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	manager := NewManager(cfg)
	if err := manager.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer manager.Close(context.Background())
	databaseID, tenantKey, shardID, identity, schemaState := testIdentity(t)
	if _, err := StageInitializePublishDatabase(ctx, cfg, shardID, identity, schemaState, StagingPurposeProvision, testOperationID(t)); err != nil {
		t.Fatal(err)
	}
	db, err := OpenDatabase(ctx, manager, AcquireRequest{DatabaseID: databaseID, ShardID: shardID, Type: LeaseOperation, ExpectedIdentity: &identity, OwnerEpoch: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(ctx, `CREATE TABLE logical_types(
		tenant_key TEXT NOT NULL,
		id INTEGER PRIMARY KEY,
		nullable BLOB,
		empty_text BLOB,
		null_text BLOB,
		int_min BLOB,
		int_max BLOB,
		real_one BLOB,
		real_small BLOB,
		blob_empty BLOB,
		blob_value BLOB,
		dynamic_text BLOB,
		dynamic_int BLOB,
		dynamic_real BLOB
	)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO logical_types(
		tenant_key,id,nullable,empty_text,null_text,int_min,int_max,real_one,real_small,blob_empty,blob_value,dynamic_text,dynamic_int,dynamic_real
	) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		string(tenantKey), int64(1), nil, "", "NULL", int64(math.MinInt64), int64(math.MaxInt64), float64(1), float64(1e-7), []byte{}, []byte{0, 1, 255}, "00123", int64(123), float64(1.5)); err != nil {
		t.Fatal(err)
	}

	outDir := t.TempDir()
	bundlePath := filepath.Join(outDir, "logical.tar")
	inventory := core.TenantDataInventory{InventoryVersion: "v1", Tables: []core.TenantDataInventoryTable{{Table: "logical_types", TenantKeyColumn: "tenant_key", Ownership: core.InventoryOwnershipTenant, IncludeInTenantExport: true, ExportOrder: 1, EraseOrder: 1}}}
	report, err := db.ExportTenantLogicalBundle(ctx, bundlePath, tenantKey, inventory, "", nil)
	if err != nil {
		t.Fatalf("logical export: %v", err)
	}
	if report.RowCount != 1 {
		t.Fatalf("logical export row count=%d", report.RowCount)
	}
	csvBytes := readTarMember(t, bundlePath, "tables/000001.csv")
	manifestBytes := readTarMember(t, bundlePath, "manifest.json")
	var manifest struct {
		Tables []struct {
			RowCount json.Number `json:"rowCount"`
			Sha256   string      `json:"sha256"`
		} `json:"tables"`
	}
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		t.Fatalf("decode logical manifest: %v", err)
	}
	if len(manifest.Tables) != 1 || manifest.Tables[0].RowCount.String() != "1" {
		t.Fatalf("logical manifest rowCount is not the JSON number 1: %s", manifestBytes)
	}
	csvDigest := sha256.Sum256(csvBytes)
	if manifest.Tables[0].Sha256 != hex.EncodeToString(csvDigest[:]) {
		t.Fatalf("manifest sha256 is not the raw CSV member digest: manifest=%s csv-sha=%x", manifest.Tables[0].Sha256, csvDigest)
	}
	csvText := string(csvBytes)
	if !strings.HasPrefix(csvText, `"tenant_key","id",`) || !strings.Contains(csvText, "\r\n") {
		t.Fatalf("CSV header is not canonical quoted RFC-4180 text: %q", csvText)
	}
	for _, required := range []string{",NULL,", `,"",`, `,"NULL",`, "-9223372036854775808", "9223372036854775807", ",1.0,", "1e-07", ",X'',", "X'0001ff'", `,"00123",`} {
		if !strings.Contains(csvText, required) {
			t.Fatalf("CSV missing canonical scalar %q in %q", required, csvText)
		}
	}
	if strings.Contains(csvText, `\x`) {
		t.Fatalf("CSV contains legacy blob lexicon: %q", csvText)
	}

	materializedPath := filepath.Join(outDir, "materialized.db")
	materializedIdentity := identity
	materializedDatabaseID, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	materializedIdentity.DatabaseID = materializedDatabaseID
	if err := MaterializeLogicalExportBundleToPath(ctx, bundlePath, materializedPath, cfg, materializedIdentity, schemaState); err != nil {
		t.Fatalf("logical materialize: %v", err)
	}
	sqlDB, err := sql.Open("sqlite", materializedPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqlDB.Close()
	typeRows, err := sqlDB.Query(`SELECT typeof(nullable),typeof(empty_text),typeof(null_text),typeof(int_min),typeof(int_max),typeof(real_one),typeof(real_small),typeof(blob_empty),typeof(blob_value),typeof(dynamic_text),typeof(dynamic_int),typeof(dynamic_real) FROM logical_types`)
	if err != nil {
		t.Fatal(err)
	}
	defer typeRows.Close()
	if !typeRows.Next() {
		t.Fatal("materialized row missing")
	}
	types := make([]string, 12)
	dest := make([]any, len(types))
	for i := range types {
		dest[i] = &types[i]
	}
	if err := typeRows.Scan(dest...); err != nil {
		t.Fatal(err)
	}
	expectedTypes := []string{"null", "text", "text", "integer", "integer", "real", "real", "blob", "blob", "text", "integer", "real"}
	for i := range expectedTypes {
		if types[i] != expectedTypes[i] {
			t.Fatalf("storage class %d: got %s want %s (all %#v)", i, types[i], expectedTypes[i], types)
		}
	}
	valueRows, err := sqlDB.Query(`SELECT nullable,empty_text,null_text,int_min,int_max,real_one,real_small,blob_empty,blob_value,dynamic_text,dynamic_int,dynamic_real FROM logical_types`)
	if err != nil {
		t.Fatal(err)
	}
	defer valueRows.Close()
	if !valueRows.Next() {
		t.Fatal("materialized values missing")
	}
	values := make([]any, 12)
	valueDest := make([]any, len(values))
	for i := range values {
		valueDest[i] = &values[i]
	}
	if err := valueRows.Scan(valueDest...); err != nil {
		t.Fatal(err)
	}
	if values[0] != nil || values[1] != "" || values[2] != "NULL" || values[3] != int64(math.MinInt64) || values[4] != int64(math.MaxInt64) || values[5] != float64(1) || values[6] != float64(1e-7) || values[9] != "00123" || values[10] != int64(123) || values[11] != float64(1.5) {
		t.Fatalf("typed values mismatch: %#v", values)
	}
	if blob, ok := values[7].([]byte); !ok || len(blob) != 0 {
		t.Fatalf("empty blob mismatch: %#v", values[7])
	}
	if blob, ok := values[8].([]byte); !ok || !bytes.Equal(blob, []byte{0, 1, 255}) {
		t.Fatalf("blob mismatch: %#v", values[8])
	}
}

func TestLogicalExportBundleUsesOneSnapshotAcrossTables(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	manager := NewManager(cfg)
	if err := manager.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer manager.Close(context.Background())
	databaseID, tenantKey, shardID, identity, schemaState := testIdentity(t)
	publishedPath, err := StageInitializePublishDatabase(ctx, cfg, shardID, identity, schemaState, StagingPurposeProvision, testOperationID(t))
	if err != nil {
		t.Fatal(err)
	}
	db, err := OpenDatabase(ctx, manager, AcquireRequest{DatabaseID: databaseID, ShardID: shardID, Type: LeaseOperation, ExpectedIdentity: &identity, OwnerEpoch: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, statement := range []string{
		`CREATE TABLE snapshot_a(tenant_key TEXT NOT NULL, id INTEGER PRIMARY KEY, v TEXT)`,
		`CREATE TABLE snapshot_b(tenant_key TEXT NOT NULL, id INTEGER PRIMARY KEY, v TEXT)`,
		`INSERT INTO snapshot_a(tenant_key,id,v) VALUES(? ,1,'a-before')`,
	} {
		var err error
		if strings.Contains(statement, "?") {
			_, err = db.Exec(ctx, statement, string(tenantKey))
		} else {
			_, err = db.Exec(ctx, statement)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(ctx, `INSERT INTO snapshot_b(tenant_key,id,v) VALUES(?,1,'b-before')`, string(tenantKey)); err != nil {
		t.Fatal(err)
	}
	inventory := core.TenantDataInventory{InventoryVersion: "snapshot-v1", Tables: []core.TenantDataInventoryTable{
		{Table: "snapshot_a", TenantKeyColumn: "tenant_key", Ownership: core.InventoryOwnershipTenant, IncludeInTenantExport: true, ExportOrder: 1, EraseOrder: 1},
		{Table: "snapshot_b", TenantKeyColumn: "tenant_key", Ownership: core.InventoryOwnershipTenant, IncludeInTenantExport: true, ExportOrder: 2, EraseOrder: 2},
	}}
	writer, err := sql.Open("sqlite", publishedPath)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	bundlePath := filepath.Join(t.TempDir(), "logical.tar")
	writeAfterFirstTable := func(ordinal int, table string) error {
		if ordinal != 1 || table != "snapshot_a" {
			return nil
		}
		_, err := writer.ExecContext(ctx, `INSERT INTO snapshot_b(tenant_key,id,v) VALUES(?,2,'b-after-snapshot')`, string(tenantKey))
		return err
	}
	if _, err := db.exportTenantLogicalBundle(ctx, bundlePath, tenantKey, inventory, "", nil, writeAfterFirstTable); err != nil {
		t.Fatalf("logical export with concurrent write: %v", err)
	}
	secondTable := string(readTarMember(t, bundlePath, "tables/000002.csv"))
	if !strings.Contains(secondTable, "b-before") {
		t.Fatalf("snapshot missing pre-transaction row: %q", secondTable)
	}
	if strings.Contains(secondTable, "b-after-snapshot") {
		t.Fatalf("multi-table export was not one stable snapshot: %q", secondTable)
	}
}
