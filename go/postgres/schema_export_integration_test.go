package postgres

import (
	"bytes"
	"context"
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
	quotedSchema, err := QuoteIdentifier(tenant.SchemaName)
	if err != nil {
		t.Fatal(err)
	}
	var pgcryptoPreexisting bool
	if err := cluster.admin.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname='pgcrypto')`).Scan(&pgcryptoPreexisting); err != nil {
		t.Fatal(err)
	}
	if _, err := cluster.admin.pool.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS pgcrypto WITH SCHEMA public`); err != nil {
		t.Fatalf("create extension dependency fixture: %v", err)
	}
	if !pgcryptoPreexisting {
		defer func() {
			_, _ = cluster.admin.pool.Exec(context.Background(), `DROP EXTENSION IF EXISTS pgcrypto`)
		}()
	}
	for _, statement := range []string{
		"CREATE TYPE public.shared_archive_status AS ENUM('shared-ready')",
		"ALTER TYPE public.shared_archive_status OWNER TO tenantdb_owner",
		"CREATE SEQUENCE public.shared_archive_seq START WITH 7 INCREMENT BY 3 MINVALUE 7 MAXVALUE 777 CACHE 2",
		"ALTER SEQUENCE public.shared_archive_seq OWNER TO tenantdb_owner",
		"CREATE TABLE public.shared_archive_ref(id integer NOT NULL)",
		"ALTER TABLE public.shared_archive_ref ADD CONSTRAINT shared_archive_ref_pkey PRIMARY KEY(id)",
		"ALTER TABLE public.shared_archive_ref OWNER TO tenantdb_owner",
		"CREATE FUNCTION public.shared_archive_fn() RETURNS integer LANGUAGE sql AS 'SELECT 1'",
		"ALTER FUNCTION public.shared_archive_fn() OWNER TO tenantdb_owner",
	} {
		if _, err := cluster.admin.pool.Exec(ctx, statement); err != nil {
			t.Fatalf("shared dependency fixture: %v", err)
		}
	}
	defer func() {
		for _, statement := range []string{
			"DROP FUNCTION IF EXISTS public.shared_archive_fn() CASCADE",
			"DROP TABLE IF EXISTS public.shared_archive_ref CASCADE",
			"DROP SEQUENCE IF EXISTS public.shared_archive_seq CASCADE",
			"DROP TYPE IF EXISTS public.shared_archive_status CASCADE",
		} {
			_, _ = cluster.admin.pool.Exec(context.Background(), statement)
		}
	}()
	for _, statement := range []string{
		"CREATE TYPE " + quotedSchema + ".archive_mood AS ENUM('ready','sealed')",
		"ALTER TYPE " + quotedSchema + ".archive_mood OWNER TO tenantdb_owner",
		"CREATE SEQUENCE " + quotedSchema + ".archive_rows_seq START WITH 5 INCREMENT BY 2 MINVALUE 5 MAXVALUE 999 CACHE 3",
		"ALTER SEQUENCE " + quotedSchema + ".archive_rows_seq OWNER TO tenantdb_owner",
		"ALTER TABLE " + quotedSchema + ".archive_rows ADD COLUMN mood " + quotedSchema + ".archive_mood NOT NULL DEFAULT 'ready'",
		"ALTER TABLE " + quotedSchema + ".archive_rows ADD COLUMN seqval bigint NOT NULL DEFAULT nextval('" + quotedSchema + ".archive_rows_seq'::regclass)",
		"ALTER TABLE " + quotedSchema + ".archive_rows ADD COLUMN shared_ref_id integer REFERENCES public.shared_archive_ref(id)",
	} {
		if _, err := cluster.admin.pool.Exec(ctx, statement); err != nil {
			t.Fatalf("schema dependency fixture: %v", err)
		}
	}
	if _, err := cluster.admin.pool.Exec(ctx, "INSERT INTO "+quotedSchema+".archive_rows(id,body) VALUES(42,'archived-row')"); err != nil {
		t.Fatalf("insert archive row: %v", err)
	}
	keyProvider, err := core.NewDeterministicKeyProvider(bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	var artifact bytes.Buffer
	result, err := cluster.ControlPlane().ExportSchemaTenant(ctx, &artifact, SchemaExportOptions{SchemaName: tenant.SchemaName, TenantKey: tenant.TenantKey, KeyProvider: keyProvider, KeyID: "schema-test-key", LocatorURI: "tenantdb-artifact://schema-test"})
	if err != nil {
		t.Fatalf("schema export: %v", err)
	}
	if result.ByteLength == 0 || artifact.Len() == 0 || result.Manifest.ArtifactKind != core.ArtifactKindPostgresSchemaDump {
		t.Fatalf("bad schema export result: %+v artifact=%d", result, artifact.Len())
	}
	if result.Manifest.Encryption == nil || result.Manifest.Encryption.KeyId != "schema-test-key" || result.Manifest.PayloadSha256 != nil {
		t.Fatalf("schema artifact is not encrypted as authenticated evidence: %+v", result.Manifest.Encryption)
	}
	var cataloged, exportAudits int
	if err := cluster.control.pool.QueryRow(ctx, `SELECT count(*) FROM tenantdb_control.artifact_catalog WHERE artifact_id=$1`, string(result.Manifest.ArtifactId)).Scan(&cataloged); err != nil {
		t.Fatal(err)
	}
	if err := cluster.control.pool.QueryRow(ctx, `SELECT count(*) FROM tenantdb_control.control_audit_event WHERE artifact_id=$1 AND event_type='postgres.export.schema'`, string(result.Manifest.ArtifactId)).Scan(&exportAudits); err != nil {
		t.Fatal(err)
	}
	if cataloged != 1 || exportAudits != 1 {
		t.Fatalf("schema export catalog/audit counts %d/%d", cataloged, exportAudits)
	}
	var scratchBefore, stagingBefore int
	if err := cluster.control.pool.QueryRow(ctx, `SELECT count(*) FROM pg_database WHERE datname LIKE 'tdb_stage_db_%'`).Scan(&scratchBefore); err != nil {
		t.Fatal(err)
	}
	if err := cluster.control.pool.QueryRow(ctx, `SELECT count(*) FROM pg_namespace WHERE nspname LIKE 'tdb_stage_%'`).Scan(&stagingBefore); err != nil {
		t.Fatal(err)
	}
	tampered := append([]byte(nil), artifact.Bytes()...)
	tampered[len(tampered)-1] ^= 1
	if _, err := cluster.ControlPlane().RestoreSchemaDumpToStagingWithOptions(ctx, bytes.NewReader(tampered), SchemaRestoreOptions{KeyProvider: keyProvider}); err == nil {
		t.Fatal("tampered encrypted schema artifact was accepted")
	}
	var scratchAfterTamper, stagingAfterTamper int
	if err := cluster.control.pool.QueryRow(ctx, `SELECT count(*) FROM pg_database WHERE datname LIKE 'tdb_stage_db_%'`).Scan(&scratchAfterTamper); err != nil {
		t.Fatal(err)
	}
	if err := cluster.control.pool.QueryRow(ctx, `SELECT count(*) FROM pg_namespace WHERE nspname LIKE 'tdb_stage_%'`).Scan(&stagingAfterTamper); err != nil {
		t.Fatal(err)
	}
	if scratchAfterTamper != scratchBefore || stagingAfterTamper != stagingBefore {
		t.Fatalf("tamper refusal leaked scratch/staging objects: scratch %d->%d staging %d->%d", scratchBefore, scratchAfterTamper, stagingBefore, stagingAfterTamper)
	}
	objects, err := cluster.ControlPlane().RestoreSchemaDumpToStagingWithOptions(ctx, bytes.NewReader(artifact.Bytes()), SchemaRestoreOptions{KeyProvider: keyProvider})
	if err != nil {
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
	var rowCount int64
	if err := cluster.control.pool.QueryRow(ctx, "SELECT count(*) FROM "+mustQuote(staging)+".archive_rows").Scan(&rowCount); err != nil {
		t.Fatalf("staging row-count query: %v", err)
	}
	if rowCount != 1 {
		t.Fatalf("staging row count %d, want 1", rowCount)
	}
	var scratchAfterRestore int
	if err := cluster.control.pool.QueryRow(ctx, `SELECT count(*) FROM pg_database WHERE datname LIKE 'tdb_stage_db_%'`).Scan(&scratchAfterRestore); err != nil {
		t.Fatal(err)
	}
	if scratchAfterRestore != scratchBefore {
		t.Fatalf("scratch database cleanup count %d before, %d after", scratchBefore, scratchAfterRestore)
	}
	if _, err := cluster.migrator.pool.Exec(ctx, "DROP SCHEMA IF EXISTS "+mustQuote(staging)+" CASCADE"); err != nil {
		t.Fatalf("cleanup staging schema: %v", err)
	}
}
