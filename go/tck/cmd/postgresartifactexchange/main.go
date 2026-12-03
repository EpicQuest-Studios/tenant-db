package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/postgres"
	"github.com/jackc/pgx/v5"
)

const exchangeTableSQL = `CREATE TABLE IF NOT EXISTS public.artifact_exchange_items(
	id integer NOT NULL,
	tenant_id uuid NOT NULL,
	payload text,
	nullable text,
	null_literal text NOT NULL,
	int64_min bigint NOT NULL,
	int64_max bigint NOT NULL,
	real_value double precision NOT NULL,
	blob_value bytea NOT NULL
)`
const schemaProofSQL = `SELECT subject || '|' || status::text || '|' || encode(payload,'hex') FROM %s.schema_exchange_items ORDER BY id`
const schemaEnumSQL = `SELECT enumlabel FROM pg_enum e JOIN pg_type t ON t.oid=e.enumtypid JOIN pg_namespace n ON n.oid=t.typnamespace WHERE n.nspname=$1 AND t.typname='schema_exchange_status' ORDER BY e.enumsortorder`

const proofSQL = `SELECT payload || '|' || coalesce(nullable,'<null>') || '|' || null_literal || '|' || int64_min::text || '|' || int64_max::text || '|' || real_value::text || '|' || length(blob_value)::text || '|' || encode(blob_value,'hex') FROM public.artifact_exchange_items WHERE tenant_id=$1::uuid ORDER BY id`

type options struct {
	mode             string
	databaseURL      string
	tenantID         string
	artifactOut      string
	artifact         string
	producerEvidence string
	out              string
	encrypted        bool
	keyID            string
	artifactKind     string
}

type producerEvidence struct {
	SchemaVersion  int             `json:"schemaVersion"`
	Language       string          `json:"language"`
	Mode           string          `json:"mode"`
	TenantID       string          `json:"tenantId"`
	TenantKey      string          `json:"tenantKey"`
	ArtifactID     string          `json:"artifactId"`
	ArtifactFile   string          `json:"artifactFile"`
	RowProof       string          `json:"rowProof"`
	ManifestSha256 string          `json:"manifestSha256"`
	Manifest       json.RawMessage `json:"manifest"`
	ArtifactKind   string          `json:"artifactKind,omitempty"`
	SchemaName     string          `json:"schemaName,omitempty"`
}

type consumerEvidence struct {
	SchemaVersion            int      `json:"schemaVersion"`
	Language                 string   `json:"language"`
	Mode                     string   `json:"mode"`
	ProducerLanguage         string   `json:"producerLanguage"`
	TenantID                 string   `json:"tenantId"`
	TenantKey                string   `json:"tenantKey"`
	ArtifactID               string   `json:"artifactId"`
	Operation                string   `json:"operation"`
	TenantState              string   `json:"tenantState"`
	RowsRestored             string   `json:"rowsRestored"`
	Rows                     []string `json:"rows,omitempty"`
	EnumLabels               []string `json:"enumLabels,omitempty"`
	ArtifactKind             string   `json:"artifactKind,omitempty"`
	SchemaName               string   `json:"schemaName,omitempty"`
	TablesRestored           int      `json:"tablesRestored,omitempty"`
	SchemaRestored           bool     `json:"schemaRestored,omitempty"`
	FunctionResult           int      `json:"functionResult,omitempty"`
	FunctionConfig           string   `json:"functionConfig,omitempty"`
	SubjectUsesDomain        bool     `json:"subjectUsesDomain,omitempty"`
	DomainConstraintEnforced bool     `json:"domainConstraintEnforced,omitempty"`
}

func main() {
	if err := run(os.Args); err != nil {
		fmt.Fprintf(os.Stderr, "postgresartifactexchange: %v\n", err)
		os.Exit(1)
	}
}

func run(argv []string) error {
	if len(argv) < 2 {
		return errors.New("usage: postgresartifactexchange produce|restore [options]")
	}
	opts, err := parseFlags(argv[1], argv[2:])
	if err != nil {
		return err
	}
	ctx := context.Background()
	if opts.artifactKind != "query" && opts.artifactKind != "schema" {
		return fmt.Errorf("unsupported artifact kind %q", opts.artifactKind)
	}
	if opts.mode == "produce" {
		if opts.artifactKind == "schema" {
			return produceSchema(ctx, opts)
		}
		return produce(ctx, opts)
	}
	if opts.mode == "restore" {
		if opts.artifactKind == "schema" {
			return restoreSchema(ctx, opts)
		}
		return restore(ctx, opts)
	}
	return fmt.Errorf("unsupported mode %q", opts.mode)
}

func parseFlags(mode string, args []string) (options, error) {
	fs := flag.NewFlagSet("postgresartifactexchange "+mode, flag.ContinueOnError)
	opts := options{mode: mode, databaseURL: os.Getenv("TENANTDB_PG_URL"), keyID: "artifact-exchange-key"}
	fs.StringVar(&opts.databaseURL, "database-url", opts.databaseURL, "PostgreSQL operator URL")
	fs.StringVar(&opts.tenantID, "tenant-id", "", "tenant id")
	fs.StringVar(&opts.artifactOut, "artifact-out", "", "produced artifact output path")
	fs.StringVar(&opts.artifact, "artifact", "", "artifact input path")
	fs.StringVar(&opts.producerEvidence, "producer-evidence", "", "producer evidence input path")
	fs.StringVar(&opts.out, "out", "", "evidence output path; stdout when empty")
	fs.BoolVar(&opts.encrypted, "encrypted", false, "encrypt artifact")
	fs.StringVar(&opts.artifactKind, "artifact-kind", "query", "artifact exchange kind: query or schema")
	fs.StringVar(&opts.keyID, "key-id", "artifact-exchange-key", "encryption key id")
	if err := fs.Parse(args); err != nil {
		return opts, err
	}
	if opts.databaseURL == "" || opts.tenantID == "" {
		return opts, errors.New("-database-url and -tenant-id are required")
	}
	if mode == "produce" && opts.artifactOut == "" {
		return opts, errors.New("-artifact-out is required")
	}
	if mode == "restore" && (opts.artifact == "" || opts.producerEvidence == "") {
		return opts, errors.New("-artifact and -producer-evidence are required")
	}
	return opts, nil
}

func inventory() core.TenantDataInventory {
	return core.TenantDataInventory{InventoryVersion: "postgres-artifact-exchange-v1", Tables: []core.TenantDataInventoryTable{{Table: "public.artifact_exchange_items", TenantKeyColumn: "tenant_id", Ownership: core.InventoryOwnershipTenant, IncludeInTenantExport: true, ExportOrder: 1, EraseOrder: 1, ForeignKeys: []core.JSONObject{}}}}
}

func roleURL(raw, user, password string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", err
	}
	u.User = url.UserPassword(user, password)
	return u.String(), nil
}

func ensure(ctx context.Context, databaseURL string) error {
	if err := postgres.BootstrapPostgreSQL(ctx, databaseURL); err != nil {
		return err
	}
	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	statements := []string{
		`ALTER ROLE tenantdb_migrator PASSWORD 'migratorpass'`,
		`ALTER ROLE tenantdb_runtime PASSWORD 'runtimepass'`,
		`ALTER ROLE tenantdb_control PASSWORD 'controlpass'`,
		`ALTER ROLE tenantdb_auditor PASSWORD 'auditorpass'`,
		`GRANT CREATE, USAGE ON SCHEMA public TO tenantdb_owner`,
		`GRANT USAGE ON SCHEMA public TO tenantdb_runtime, tenantdb_control`,
		exchangeTableSQL,
		`ALTER TABLE public.artifact_exchange_items OWNER TO tenantdb_owner`,
		`GRANT SELECT, INSERT, UPDATE, DELETE ON public.artifact_exchange_items TO tenantdb_runtime`,
		`GRANT SELECT, INSERT, UPDATE, DELETE ON public.artifact_exchange_items TO tenantdb_control`,
		`REVOKE TRUNCATE, REFERENCES, TRIGGER ON public.artifact_exchange_items FROM tenantdb_runtime`,
		`REVOKE TRUNCATE ON public.artifact_exchange_items FROM tenantdb_control`,
		`ALTER TABLE public.artifact_exchange_items ENABLE ROW LEVEL SECURITY`,
		`ALTER TABLE public.artifact_exchange_items FORCE ROW LEVEL SECURITY`,
		`DROP POLICY IF EXISTS tenant_isolation ON public.artifact_exchange_items`,
		`CREATE POLICY tenant_isolation ON public.artifact_exchange_items FOR ALL TO tenantdb_runtime USING (tenant_id = nullif(current_setting('tenantdb.tenant_key', true), '')::uuid) WITH CHECK (tenant_id = nullif(current_setting('tenantdb.tenant_key', true), '')::uuid)`,
		`CREATE INDEX IF NOT EXISTS artifact_exchange_items_tenant_id_idx ON public.artifact_exchange_items(tenant_id)`,
	}
	for _, statement := range statements {
		if _, err := conn.Exec(ctx, statement); err != nil {
			return err
		}
	}
	return nil
}

func openCluster(ctx context.Context, databaseURL string) (*postgres.Cluster, error) {
	runtimeURL, err := roleURL(databaseURL, "tenantdb_runtime", "runtimepass")
	if err != nil {
		return nil, err
	}
	controlURL, err := roleURL(databaseURL, "tenantdb_control", "controlpass")
	if err != nil {
		return nil, err
	}
	migratorURL, err := roleURL(databaseURL, "tenantdb_migrator", "migratorpass")
	if err != nil {
		return nil, err
	}
	return postgres.OpenCluster(ctx, postgres.Config{RuntimeURL: runtimeURL, ControlURL: controlURL, MigratorURL: migratorURL, AdminURL: databaseURL, Isolation: core.IsolationPostgresQuery, ReleaseMode: postgres.ReleaseStrict, PoolerMode: postgres.PoolerDirect, ApplicationName: "postgres-artifact-exchange", MaxConns: 2, StatementTimeout: 10 * time.Second, LockTimeout: time.Second, IdleInTransactionSessionTimeout: 5 * time.Second, PoolResetTimeout: time.Second, ConnectTimeout: 3 * time.Second})
}

func randomHex(length int) (string, error) {
	buf := make([]byte, length/2)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func produceSchema(ctx context.Context, opts options) error {
	if err := ensure(ctx, opts.databaseURL); err != nil {
		return err
	}
	cluster, err := openCluster(ctx, opts.databaseURL)
	if err != nil {
		return err
	}
	defer cluster.Close()
	control := cluster.ControlPlane()
	tenant, err := control.ProvisionTenant(ctx, postgres.ProvisionRequest{TenantID: core.TenantId(opts.tenantID), Isolation: core.IsolationPostgresSchema, TargetSchemaVersion: 1})
	if err != nil {
		return err
	}
	if tenant.SchemaName == "" {
		return fmt.Errorf("schema provisioning did not return a schema name")
	}
	admin, err := pgx.Connect(ctx, opts.databaseURL)
	if err != nil {
		return err
	}
	defer admin.Close(context.Background())
	quotedSchema, _ := postgres.QuoteIdentifier(tenant.SchemaName)
	for _, statement := range []string{
		`CREATE TYPE ` + quotedSchema + `.schema_exchange_status AS ENUM ('draft','published')`,
		`CREATE DOMAIN ` + quotedSchema + `.schema_exchange_subject AS text CHECK (VALUE <> '')`,
		`CREATE TABLE ` + quotedSchema + `.schema_exchange_items(id integer NOT NULL, tenant_id uuid, subject ` + quotedSchema + `.schema_exchange_subject NOT NULL, payload bytea NOT NULL, status ` + quotedSchema + `.schema_exchange_status NOT NULL)`,
		`CREATE FUNCTION ` + quotedSchema + `.schema_exchange_answer() RETURNS integer LANGUAGE sql IMMUTABLE SET search_path = public AS $$ SELECT 42 $$`,
		`ALTER TYPE ` + quotedSchema + `.schema_exchange_status OWNER TO tenantdb_owner`,
		`ALTER DOMAIN ` + quotedSchema + `.schema_exchange_subject OWNER TO tenantdb_owner`,
		`ALTER FUNCTION ` + quotedSchema + `.schema_exchange_answer() OWNER TO tenantdb_owner`,
		`REVOKE ALL ON FUNCTION ` + quotedSchema + `.schema_exchange_answer() FROM PUBLIC`,
		`ALTER TABLE ` + quotedSchema + `.schema_exchange_items OWNER TO tenantdb_owner`,
		`INSERT INTO ` + quotedSchema + `.schema_exchange_items(id,tenant_id,subject,payload,status) VALUES(1,$1::uuid,'alpha',decode('000102ff','hex'),'draft'),(2,$1::uuid,'beta',decode('fffefdfc','hex'),'published')`,
	} {
		args := []any{}
		if strings.HasPrefix(statement, `INSERT INTO `) {
			args = append(args, string(tenant.TenantKey))
		}
		if _, err := admin.Exec(ctx, statement, args...); err != nil {
			return err
		}
	}
	qualifiedTable := quotedSchema + `.schema_exchange_items`
	for _, statement := range []string{
		`GRANT USAGE ON SCHEMA ` + quotedSchema + ` TO tenantdb_runtime, tenantdb_control`,
		`GRANT SELECT, INSERT, UPDATE, DELETE ON ` + qualifiedTable + ` TO tenantdb_runtime`,
		`GRANT SELECT, INSERT, UPDATE, DELETE ON ` + qualifiedTable + ` TO tenantdb_control`,
		`REVOKE TRUNCATE, REFERENCES, TRIGGER ON ` + qualifiedTable + ` FROM tenantdb_runtime`,
		`REVOKE TRUNCATE ON ` + qualifiedTable + ` FROM tenantdb_control`,
		`ALTER TABLE ` + qualifiedTable + ` ENABLE ROW LEVEL SECURITY`,
		`ALTER TABLE ` + qualifiedTable + ` FORCE ROW LEVEL SECURITY`,
		`DROP POLICY IF EXISTS tenant_isolation ON ` + qualifiedTable,
		`CREATE POLICY tenant_isolation ON ` + qualifiedTable + ` FOR ALL TO tenantdb_runtime USING (tenant_id = nullif(current_setting('tenantdb.tenant_key', true), '')::uuid) WITH CHECK (tenant_id = nullif(current_setting('tenantdb.tenant_key', true), '')::uuid)`,
	} {
		if _, err := admin.Exec(ctx, statement); err != nil {
			return err
		}
	}
	keyProvider, err := core.NewDeterministicKeyProvider(bytes.Repeat([]byte{7}, 32))
	if err != nil {
		return err
	}
	exportOptions := postgres.SchemaExportOptions{TenantKey: tenant.TenantKey, SchemaName: tenant.SchemaName}
	if opts.encrypted {
		exportOptions.KeyProvider = keyProvider
		exportOptions.KeyID = opts.keyID
	}
	var artifact bytes.Buffer
	exported, err := control.ExportSchemaTenant(ctx, &artifact, exportOptions)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(opts.artifactOut), 0o700); err != nil {
		return err
	}
	if err := os.WriteFile(opts.artifactOut, artifact.Bytes(), 0o600); err != nil {
		return err
	}
	manifestJSON, err := core.MarshalCanonical(exported.Manifest)
	if err != nil {
		return err
	}
	manifestSha, err := core.ManifestHeaderSha256(exported.Manifest)
	if err != nil {
		return err
	}
	return emit(opts.out, producerEvidence{SchemaVersion: 1, Language: "go", Mode: "produce", ArtifactKind: "postgres-schema-dump", TenantID: opts.tenantID, TenantKey: string(tenant.TenantKey), SchemaName: tenant.SchemaName, ArtifactID: string(exported.Manifest.ArtifactId), ArtifactFile: filepath.Base(opts.artifactOut), ManifestSha256: manifestSha, Manifest: json.RawMessage(manifestJSON)})
}

func restoreSchema(ctx context.Context, opts options) error {
	producerBytes, err := os.ReadFile(opts.producerEvidence)
	if err != nil {
		return err
	}
	var producer producerEvidence
	if err := json.Unmarshal(producerBytes, &producer); err != nil {
		return err
	}
	if err := ensure(ctx, opts.databaseURL); err != nil {
		return err
	}
	cluster, err := openCluster(ctx, opts.databaseURL)
	if err != nil {
		return err
	}
	defer cluster.Close()
	artifact, err := os.ReadFile(opts.artifact)
	if err != nil {
		return err
	}
	hexToken, err := randomHex(24)
	if err != nil {
		return err
	}
	staging := "tdb_stage_" + hexToken
	keyProvider, err := core.NewDeterministicKeyProvider(bytes.Repeat([]byte{7}, 32))
	if err != nil {
		return err
	}
	objects, err := cluster.ControlPlane().RestoreSchemaDumpToStagingWithOptions(ctx, bytes.NewReader(artifact), postgres.SchemaRestoreOptions{StagingSchema: staging, KeyProvider: keyProvider})
	if err != nil {
		return err
	}
	admin, err := pgx.Connect(ctx, opts.databaseURL)
	if err != nil {
		return err
	}
	defer admin.Close(context.Background())
	lockKey, err := postgres.LifecycleAdvisoryLockKey(core.TenantKey(producer.TenantKey))
	if err != nil {
		return err
	}
	tx, err := admin.Begin(ctx)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(context.Background())
		}
	}()
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1::bigint)`, lockKey); err != nil {
		return err
	}
	quotedStaging, _ := postgres.QuoteIdentifier(staging)
	quotedTarget, _ := postgres.QuoteIdentifier(producer.SchemaName)
	if _, err := tx.Exec(ctx, `DROP SCHEMA IF EXISTS `+quotedTarget+` CASCADE`); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `ALTER SCHEMA `+quotedStaging+` RENAME TO `+quotedTarget); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	committed = true
	var schemaRestored bool
	if err := admin.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relname='schema_exchange_items' AND c.relkind IN ('r','p'))`, producer.SchemaName).Scan(&schemaRestored); err != nil {
		return err
	}
	quotedSchema, _ := postgres.QuoteIdentifier(producer.SchemaName)
	rowRows, err := admin.Query(ctx, fmt.Sprintf(schemaProofSQL, quotedSchema))
	if err != nil {
		return err
	}
	rows := []string{}
	for rowRows.Next() {
		var row string
		if err := rowRows.Scan(&row); err != nil {
			rowRows.Close()
			return err
		}
		rows = append(rows, row)
	}
	rowRows.Close()
	if err := rowRows.Err(); err != nil {
		return err
	}
	enumRows, err := admin.Query(ctx, schemaEnumSQL, producer.SchemaName)
	if err != nil {
		return err
	}
	enumLabels := []string{}
	for enumRows.Next() {
		var label string
		if err := enumRows.Scan(&label); err != nil {
			enumRows.Close()
			return err
		}
		enumLabels = append(enumLabels, label)
	}
	enumRows.Close()
	if err := enumRows.Err(); err != nil {
		return err
	}
	var functionResult int
	if err := admin.QueryRow(ctx, `SELECT `+quotedSchema+`.schema_exchange_answer()`).Scan(&functionResult); err != nil {
		return err
	}
	var functionConfig string
	if err := admin.QueryRow(ctx, `SELECT array_to_string(coalesce(p.proconfig,'{}'::text[]),',') FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname=$1 AND p.proname='schema_exchange_answer' AND pg_get_function_identity_arguments(p.oid)=''`, producer.SchemaName).Scan(&functionConfig); err != nil {
		return err
	}
	var subjectUsesDomain bool
	if err := admin.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid JOIN pg_namespace rn ON rn.oid=c.relnamespace JOIN pg_type t ON t.oid=a.atttypid JOIN pg_namespace tn ON tn.oid=t.typnamespace WHERE rn.nspname=$1 AND c.relname='schema_exchange_items' AND a.attname='subject' AND tn.nspname=$1 AND t.typname='schema_exchange_subject')`, producer.SchemaName).Scan(&subjectUsesDomain); err != nil {
		return err
	}
	domainConstraintEnforced := false
	if _, err := admin.Exec(ctx, `SELECT ''::`+quotedSchema+`.schema_exchange_subject`); err != nil {
		domainConstraintEnforced = true
	}
	return emit(opts.out, consumerEvidence{SchemaVersion: 1, Language: "go", Mode: "restore", ArtifactKind: "postgres-schema-dump", ProducerLanguage: producer.Language, TenantID: producer.TenantID, TenantKey: producer.TenantKey, SchemaName: producer.SchemaName, ArtifactID: producer.ArtifactID, Operation: "completed", TenantState: "", RowsRestored: fmt.Sprint(len(rows)), Rows: rows, EnumLabels: enumLabels, TablesRestored: len(objects), SchemaRestored: schemaRestored, FunctionResult: functionResult, FunctionConfig: functionConfig, SubjectUsesDomain: subjectUsesDomain, DomainConstraintEnforced: domainConstraintEnforced})
}

func produce(ctx context.Context, opts options) error {
	if err := ensure(ctx, opts.databaseURL); err != nil {
		return err
	}
	cluster, err := openCluster(ctx, opts.databaseURL)
	if err != nil {
		return err
	}
	defer cluster.Close()
	control := cluster.ControlPlane()
	tenant, err := control.ProvisionTenant(ctx, postgres.ProvisionRequest{TenantID: core.TenantId(opts.tenantID), Isolation: core.IsolationPostgresQuery, TargetSchemaVersion: 1})
	if err != nil {
		return err
	}
	admin, err := pgx.Connect(ctx, opts.databaseURL)
	if err != nil {
		return err
	}
	defer admin.Close(context.Background())
	if _, err := admin.Exec(ctx, `INSERT INTO public.artifact_exchange_items(id,tenant_id,payload,nullable,null_literal,int64_min,int64_max,real_value,blob_value) VALUES(1,$1::uuid,'cross,"language' || chr(10) || '-row',NULL,'NULL',(-9223372036854775807)::bigint - 1,(9223372036854775807)::bigint,1.5,decode('000102ff','hex'))`, string(tenant.TenantKey)); err != nil {
		return err
	}
	keyProvider, err := core.NewDeterministicKeyProvider(bytes.Repeat([]byte{7}, 32))
	if err != nil {
		return err
	}
	exportOptions := postgres.QueryExportOptions{Inventory: inventory()}
	if opts.encrypted {
		exportOptions.KeyProvider = keyProvider
		exportOptions.KeyID = opts.keyID
	}
	var artifact bytes.Buffer
	exported, err := control.ExportQueryTenant(ctx, tenant.TenantKey, &artifact, exportOptions)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(opts.artifactOut), 0o700); err != nil {
		return err
	}
	if err := os.WriteFile(opts.artifactOut, artifact.Bytes(), 0o600); err != nil {
		return err
	}
	var rowProof string
	if err := admin.QueryRow(ctx, proofSQL, string(tenant.TenantKey)).Scan(&rowProof); err != nil {
		return err
	}
	manifestJSON, err := core.MarshalCanonical(exported.Manifest)
	if err != nil {
		return err
	}
	manifestSha, err := core.ManifestHeaderSha256(exported.Manifest)
	if err != nil {
		return err
	}
	return emit(opts.out, producerEvidence{SchemaVersion: 1, Language: "go", Mode: "produce", TenantID: opts.tenantID, TenantKey: string(tenant.TenantKey), ArtifactID: string(exported.Manifest.ArtifactId), ArtifactFile: filepath.Base(opts.artifactOut), RowProof: rowProof, ManifestSha256: manifestSha, Manifest: json.RawMessage(manifestJSON)})
}

func restore(ctx context.Context, opts options) error {
	producerBytes, err := os.ReadFile(opts.producerEvidence)
	if err != nil {
		return err
	}
	var producer producerEvidence
	if err := json.Unmarshal(producerBytes, &producer); err != nil {
		return err
	}
	if err := ensure(ctx, opts.databaseURL); err != nil {
		return err
	}
	cluster, err := openCluster(ctx, opts.databaseURL)
	if err != nil {
		return err
	}
	defer cluster.Close()
	artifact, err := os.ReadFile(opts.artifact)
	if err != nil {
		return err
	}
	keyProvider, err := core.NewDeterministicKeyProvider(bytes.Repeat([]byte{7}, 32))
	if err != nil {
		return err
	}
	restored, err := cluster.ControlPlane().RestoreQueryTenant(ctx, bytes.NewReader(artifact), postgres.QueryRestoreOptions{Policy: postgres.RestoreReplaceAfterQuiescence, Inventory: inventory(), KeyProvider: keyProvider})
	if err != nil {
		return err
	}
	if string(restored.TargetTenantKey) != producer.TenantKey {
		return fmt.Errorf("restored tenant key %s does not match producer %s", restored.TargetTenantKey, producer.TenantKey)
	}
	admin, err := pgx.Connect(ctx, opts.databaseURL)
	if err != nil {
		return err
	}
	defer admin.Close(context.Background())
	rows := []string{}
	rowsResult, err := admin.Query(ctx, proofSQL, producer.TenantKey)
	if err != nil {
		return err
	}
	defer rowsResult.Close()
	for rowsResult.Next() {
		var row string
		if err := rowsResult.Scan(&row); err != nil {
			return err
		}
		rows = append(rows, row)
	}
	if err := rowsResult.Err(); err != nil {
		return err
	}
	tenant, err := cluster.ControlPlane().GetTenantByKey(ctx, core.TenantKey(producer.TenantKey))
	if err != nil {
		return err
	}
	return emit(opts.out, consumerEvidence{SchemaVersion: 1, Language: "go", Mode: "restore", ProducerLanguage: producer.Language, TenantID: producer.TenantID, TenantKey: producer.TenantKey, ArtifactID: producer.ArtifactID, Operation: "completed", TenantState: string(tenant.State), RowsRestored: fmt.Sprint(restored.RowsRestored), Rows: rows})
}

func emit(path string, evidence any) error {
	encoded, err := json.MarshalIndent(evidence, "", "  ")
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	if path == "" {
		_, err = os.Stdout.Write(encoded)
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	return os.WriteFile(path, encoded, 0o600)
}
