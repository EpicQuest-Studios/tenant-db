package sqlite

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

type sqliteSchemaCompatibilityFixture struct {
	ApplicationID              string   `json:"applicationId"`
	MetadataSchemaSQLSHA256    string   `json:"metadataSchemaSqlSha256"`
	MetadataUserVersion        string   `json:"metadataUserVersion"`
	RegistrySchemaSQLSHA256    string   `json:"registrySchemaSqlSha256"`
	RegistrySchemaVersion      string   `json:"registrySchemaVersion"`
	RegistryUserVersion        string   `json:"registryUserVersion"`
	MetadataIdentityColumns    []string `json:"metadataIdentityColumns"`
	MetadataSchemaStateColumns []string `json:"metadataSchemaStateColumns"`
	RegistryMetadataColumns    []string `json:"registryMetadataColumns"`
	RegistryIdempotencyColumns []string `json:"registryIdempotencyColumns"`
	RegistryRecordTables       []string `json:"registryRecordTables"`
	RegistryRecordColumns      []string `json:"registryRecordColumns"`
}

func sha256Hex(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:])
}

func executeSchemaDDL(t *testing.T, db *sql.DB, schemaSQL string) {
	t.Helper()
	for _, statement := range strings.Split(schemaSQL, ";") {
		if strings.TrimSpace(statement) != "" {
			if _, err := db.Exec(statement); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func tableColumns(t *testing.T, db *sql.DB, table string) []string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(), "SELECT name FROM pragma_table_info('"+table+"')")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	columns := make([]string, 0)
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		columns = append(columns, name)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return columns
}

func requireColumns(t *testing.T, db *sql.DB, table string, want []string) {
	t.Helper()
	got := tableColumns(t, db, table)
	if len(got) != len(want) {
		t.Fatalf("%s columns = %v, want %v", table, got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("%s columns = %v, want %v", table, got, want)
		}
	}
}

// TestSQLiteSchemaCompatibilityContract pins the exact schema bytes consumed by
// both language bindings. The fixture is shared: changing either side's DDL by
// even one byte fails deterministically before database files are exchanged.
func TestSQLiteSchemaCompatibilityContract(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "spec", "conformance", "schema", "sqlite-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture sqliteSchemaCompatibilityFixture
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	if got := sha256Hex(MetadataSchemaSQL); got != fixture.MetadataSchemaSQLSHA256 {
		t.Fatalf("metadata schema sha256 = %s, want %s", got, fixture.MetadataSchemaSQLSHA256)
	}
	if got := sha256Hex(RegistrySchemaSQL); got != fixture.RegistrySchemaSQLSHA256 {
		t.Fatalf("registry schema sha256 = %s, want %s", got, fixture.RegistrySchemaSQLSHA256)
	}
	if got := strconv.FormatInt(TenantDBApplicationID, 10); got != fixture.ApplicationID {
		t.Fatalf("application id = %s, want %s", got, fixture.ApplicationID)
	}
	if got := strconv.FormatInt(TenantDBMetadataVersion, 10); got != fixture.MetadataUserVersion {
		t.Fatalf("metadata user_version = %s, want %s", got, fixture.MetadataUserVersion)
	}
	if got := strconv.FormatInt(RegistrySchemaVersion, 10); got != fixture.RegistrySchemaVersion {
		t.Fatalf("registry schema version = %s, want %s", got, fixture.RegistrySchemaVersion)
	}
	if fixture.RegistryUserVersion != "1" {
		t.Fatalf("registry user_version fixture = %s, want 1", fixture.RegistryUserVersion)
	}

	db, err := sql.Open(DriverName, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	defer db.Close()
	executeSchemaDDL(t, db, MetadataSchemaSQL)
	requireColumns(t, db, "_tenant_db_identity", fixture.MetadataIdentityColumns)
	requireColumns(t, db, "_tenant_db_schema_state", fixture.MetadataSchemaStateColumns)
	executeSchemaDDL(t, db, RegistrySchemaSQL)
	requireColumns(t, db, "_tenant_registry_metadata", fixture.RegistryMetadataColumns)
	requireColumns(t, db, "_tenant_registry_idempotency", fixture.RegistryIdempotencyColumns)
	for _, table := range fixture.RegistryRecordTables {
		requireColumns(t, db, table, fixture.RegistryRecordColumns)
	}
}
