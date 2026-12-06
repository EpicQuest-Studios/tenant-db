package sqlite

import (
	"context"
	"testing"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func TestGetSchemaUnitNotFoundMarkerIsDistinctFromRegistryDriverErrors(t *testing.T) {
	ctx := context.Background()
	store := openRegistryOwnershipTestStore(t)
	unitID := core.SchemaUnitId("sqlite-db/missing")
	_, err := store.GetSchemaUnit(ctx, unitID)
	if err == nil {
		t.Fatal("missing schema unit returned success")
	}
	if !core.IsRecordNotFound(err) {
		t.Fatalf("genuinely absent schema unit lacks not-found marker: %v", err)
	}
	if !core.IsCode(err, core.ErrorCodeMigrationFailed) {
		t.Fatalf("schema-unit absence lost its typed API code: %v", err)
	}

	if _, err := store.db.ExecContext(ctx, "DROP TABLE schema_units"); err != nil {
		t.Fatal(err)
	}
	_, err = store.GetSchemaUnit(ctx, unitID)
	if err == nil {
		t.Fatal("dropped schema_units table returned success")
	}
	if core.IsRecordNotFound(err) {
		t.Fatalf("registry schema/driver error was conflated with not-found: %v", err)
	}
}
