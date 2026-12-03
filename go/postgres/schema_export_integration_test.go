package postgres

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func TestSchemaExportArchiveAndStagingRestore(t *testing.T) {
	cluster := openTestCluster(t, core.IsolationPostgresSchema)
	ctx := context.Background()
	tenant, err := cluster.ControlPlane().ProvisionTenant(ctx, ProvisionRequest{
		TenantID: "archive-schema-tenant", Isolation: core.IsolationPostgresSchema,
		DesiredSchemaSQL: `CREATE TABLE archive_rows(id bigint PRIMARY KEY, body text)`, TargetSchemaVersion: 1,
	})
	if err != nil {
		t.Fatalf("provision schema archive tenant: %v", err)
	}
	var artifact bytes.Buffer
	result, err := cluster.ControlPlane().ExportSchemaTenant(ctx, &artifact, SchemaExportOptions{SchemaName: tenant.SchemaName, TenantKey: tenant.TenantKey})
	if err != nil {
		t.Fatalf("schema export: %v", err)
	}
	if result.ByteLength == 0 || artifact.Len() == 0 || result.Manifest.ArtifactKind != core.ArtifactKindPostgresSchemaDump {
		t.Fatalf("bad schema export result: %+v artifact=%d", result, artifact.Len())
	}
	objects, err := cluster.ControlPlane().RestoreSchemaDumpToStaging(ctx, bytes.NewReader(artifact.Bytes()), "")
	if err != nil {
		for cur := err; cur != nil; cur = errors.Unwrap(cur) {
			t.Logf("restore layer: %#v", cur)
		}
		t.Fatalf("schema staging restore: %v", err)
	}
	if len(objects) != 1 || objects[0] != "archive_rows" {
		t.Fatalf("restored objects %+v", objects)
	}
	var staging string
	if err := cluster.control.pool.QueryRow(ctx, `SELECT nspname FROM pg_namespace WHERE nspname LIKE 'tdb_stage_%' ORDER BY nspname DESC LIMIT 1`).Scan(&staging); err != nil {
		t.Fatal(err)
	}
	if schemaEvidenceHash(staging, objects) == "" {
		t.Fatal("empty schema evidence hash")
	}
}
