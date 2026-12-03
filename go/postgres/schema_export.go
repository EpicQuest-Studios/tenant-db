package postgres

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/jackc/pgx/v5"
)

type SchemaExportOptions struct {
	SchemaName    string
	TenantKey     core.TenantKey
	ArtifactID    core.ArtifactId
	PgDumpPath    string
	PgRestorePath string
	TempDir       string
}
type SchemaExportResult struct {
	Manifest           core.TenantArtifactManifest
	SharedDependencies []string
	ByteLength         int64
}

type schemaDependencyFile struct {
	Format                string                `json:"format"`
	FormatVersion         int                   `json:"formatVersion"`
	Schema                string                `json:"schema"`
	TenantKey             core.TenantKey        `json:"tenantKey"`
	GeneratedAt           time.Time             `json:"generatedAt"`
	PgDumpVersion         string                `json:"pgDumpVersion"`
	PgRestoreVersion      string                `json:"pgRestoreVersion"`
	Quiescence            core.JSONObject       `json:"quiescence"`
	Extensions            []core.JSONObject     `json:"extensions"`
	Types                 []core.JSONObject     `json:"types"`
	Functions             []core.JSONObject     `json:"functions"`
	Sequences             []core.JSONObject     `json:"sequences"`
	SharedReferenceTables []core.JSONObject     `json:"sharedReferenceTables"`
	Tables                []schemaTableEvidence `json:"tables"`
	Ownership             []core.JSONObject     `json:"ownership"`
	Grants                []core.JSONObject     `json:"grants"`
}

type schemaTableEvidence struct {
	Schema   string `json:"schema"`
	Table    string `json:"table"`
	Owner    string `json:"owner"`
	RowCount int64  `json:"rowCount"`
}

func pgConnectionParts(rawURL string) (env []string, host, port, user, database string, err error) {
	u, parseErr := url.Parse(rawURL)
	if parseErr != nil {
		err = parseErr
		return
	}
	env = os.Environ()
	if u.User != nil {
		if pw, ok := u.User.Password(); ok {
			env = append(env, "PGPASSWORD="+pw)
		}
		user = u.User.Username()
	}
	host, port, database = u.Hostname(), u.Port(), strings.TrimPrefix(u.Path, "/")
	if host == "" || user == "" || database == "" {
		err = fmt.Errorf("PostgreSQL URL requires host, port, user, and database")
	}
	if port == "" {
		port = "5432"
	}
	return
}

func replaceDatabaseInURL(rawURL, database string) (string, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", err
	}
	u.Path = "/" + database
	u.RawPath = ""
	return u.String(), nil
}

func toolMajorVersion(version string) int {
	m := regexp.MustCompile(`\(PostgreSQL\) ([0-9]+)\.`).FindStringSubmatch(version)
	if len(m) != 2 {
		return 0
	}
	var major int
	_, _ = fmt.Sscanf(m[1], "%d", &major)
	return major
}

func executableExists(path string) bool {
	st, err := os.Stat(path)
	return err == nil && !st.IsDir() && st.Mode()&0o111 != 0
}

func resolvePostgres18Tool(ctx context.Context, command, explicit string) (string, string, error) {
	candidates := []string{}
	add := func(path string) {
		if path != "" {
			for _, existing := range candidates {
				if existing == path {
					return
				}
			}
			candidates = append(candidates, path)
		}
	}
	if explicit != "" && explicit != command {
		add(explicit)
	} else {
		if path, err := exec.LookPath(command); err == nil {
			add(path)
			if real, err := filepath.EvalSymlinks(path); err == nil {
				add(filepath.Join(filepath.Dir(real), command))
			}
		}
		if dump, err := exec.LookPath("pg_dump"); err == nil {
			if real, err := filepath.EvalSymlinks(dump); err == nil {
				add(filepath.Join(filepath.Dir(real), command))
			}
		}
		add("/usr/local/opt/postgresql@18/bin/" + command)
		add("/opt/homebrew/opt/postgresql@18/bin/" + command)
	}
	var firstVersion string
	for _, candidate := range candidates {
		if strings.Contains(candidate, string(os.PathSeparator)) && !executableExists(candidate) {
			continue
		}
		cmd := exec.CommandContext(ctx, candidate, "--version")
		out, err := cmd.CombinedOutput()
		if err != nil {
			continue
		}
		version := strings.TrimSpace(string(out))
		if firstVersion == "" {
			firstVersion = version
		}
		if toolMajorVersion(version) == 18 {
			return candidate, version, nil
		}
	}
	if firstVersion != "" {
		return "", "", fmt.Errorf("%s major version is not exactly PostgreSQL 18: %s", command, firstVersion)
	}
	return "", "", fmt.Errorf("%s PostgreSQL 18 tool was not found or is not executable", command)
}

type pgQuerier interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func rowsJSON(rows pgx.Rows) ([]core.JSONObject, error) {
	defer rows.Close()
	out := []core.JSONObject{}
	for rows.Next() {
		values, err := rows.Values()
		if err != nil {
			return nil, err
		}
		fields := rows.FieldDescriptions()
		object := core.JSONObject{}
		for i, field := range fields {
			if values[i] == nil {
				continue
			}
			object[string(field.Name)] = values[i]
		}
		out = append(out, object)
	}
	return out, rows.Err()
}

func queryJSONObjects(ctx context.Context, q pgQuerier, sql string, args ...any) ([]core.JSONObject, error) {
	rows, err := q.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return rowsJSON(rows)
}

func quoteLiteral(value string) string { return "'" + strings.ReplaceAll(value, "'", "''") + "'" }

func sequenceDefinition(schema, name string, row core.JSONObject) string {
	asType, _ := row["data_type"].(string)
	start, _ := row["start_value"].(int64)
	minValue, _ := row["min_value"].(int64)
	maxValue, _ := row["max_value"].(int64)
	increment, _ := row["increment"].(int64)
	cache, _ := row["cache_size"].(int64)
	cycle, _ := row["cycle"].(bool)
	if asType == "" {
		asType = "bigint"
	}
	q, err := QuoteQualifiedIdentifier(schema, name)
	if err != nil {
		return ""
	}
	cycleSQL := " NO CYCLE"
	if cycle {
		cycleSQL = " CYCLE"
	}
	return fmt.Sprintf("CREATE SEQUENCE %s AS %s INCREMENT BY %d MINVALUE %d MAXVALUE %d START WITH %d CACHE %d%s;", q, asType, increment, minValue, maxValue, start, cache, cycleSQL)
}

func captureSharedDependencies(ctx context.Context, tx pgx.Tx, schema string, tenantKey core.TenantKey, dumpVersion, restoreVersion string) (*schemaDependencyFile, []string, error) {
	op := "postgres.export.schema.dependencies"
	result := &schemaDependencyFile{Format: "postgres-shared-dependencies/v1", FormatVersion: 1, Schema: schema, TenantKey: tenantKey, GeneratedAt: time.Now().UTC().Truncate(time.Millisecond), PgDumpVersion: dumpVersion, PgRestoreVersion: restoreVersion, Quiescence: core.JSONObject{"mode": "exclusive-lifecycle-lock", "lock": "pg_advisory_xact_lock"}, Extensions: []core.JSONObject{}, Types: []core.JSONObject{}, Functions: []core.JSONObject{}, Sequences: []core.JSONObject{}, SharedReferenceTables: []core.JSONObject{}, Tables: []schemaTableEvidence{}, Ownership: []core.JSONObject{}, Grants: []core.JSONObject{}}
	var err error
	if result.Extensions, err = queryJSONObjects(ctx, tx, `SELECT e.extname AS name,e.extversion AS version,n.nspname AS schema,pg_get_userbyid(e.extowner) AS owner,true AS required_for_restore FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace WHERE e.extname<>'plpgsql' ORDER BY e.extname`); err != nil {
		return nil, nil, classifyPGError(op, err)
	}
	if result.Types, err = queryJSONObjects(ctx, tx, `SELECT n.nspname AS schema,t.typname AS name,t.typtype AS kind,pg_get_userbyid(t.typowner) AS owner,(n.nspname=$1) AS contained_in_schema,true AS required_for_restore,t.oid::bigint AS oid FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace WHERE n.nspname IN ($1,'public') AND t.typtype IN ('e','c','d') AND NOT EXISTS(SELECT 1 FROM pg_class c WHERE c.reltype=t.oid) ORDER BY n.nspname,t.typname`, schema); err != nil {
		return nil, nil, classifyPGError(op, err)
	}
	for i, object := range result.Types {
		schemaName, _ := object["schema"].(string)
		name, _ := object["name"].(string)
		kind, _ := object["kind"].(string)
		if kind == "e" {
			labels := []string{}
			rows, err := tx.Query(ctx, `SELECT e.enumlabel FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace JOIN pg_enum e ON e.enumtypid=t.oid WHERE n.nspname=$1 AND t.typname=$2 ORDER BY e.enumsortorder`, schemaName, name)
			if err != nil {
				return nil, nil, classifyPGError(op, err)
			}
			for rows.Next() {
				var label string
				if err := rows.Scan(&label); err != nil {
					rows.Close()
					return nil, nil, err
				}
				labels = append(labels, label)
			}
			rows.Close()
			quoted, _ := QuoteQualifiedIdentifier(schemaName, name)
			literals := make([]string, len(labels))
			for j, label := range labels {
				literals[j] = quoteLiteral(label)
			}
			object["definition"] = "CREATE TYPE " + quoted + " AS ENUM (" + strings.Join(literals, ",") + ");"
			object["enumLabels"] = labels
			result.Types[i] = object
		}
	}
	if result.Functions, err = queryJSONObjects(ctx, tx, `SELECT n.nspname AS schema,p.proname AS name,pg_get_function_identity_arguments(p.oid) AS identity_arguments,pg_get_userbyid(p.proowner) AS owner,l.lanname AS language,p.prosecdef AS security_definer,p.provolatile AS volatility,p.prokind::text AS function_kind,(n.nspname=$1) AS contained_in_schema,true AS required_for_restore,pg_get_functiondef(p.oid) AS definition FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace JOIN pg_language l ON l.oid=p.prolang WHERE n.nspname IN ($1,'public') AND p.prokind IN ('f','p') ORDER BY n.nspname,p.proname`, schema); err != nil {
		return nil, nil, classifyPGError(op, err)
	}
	sequenceRows, err := tx.Query(ctx, `SELECT schemaname,sequencename,data_type::text,start_value,min_value,max_value,increment_by,cache_size,cycle,pg_get_userbyid(c.relowner) AS owner,(schemaname=$1) AS contained_in_schema FROM pg_sequences s JOIN pg_namespace n ON n.nspname=s.schemaname JOIN pg_class c ON c.relnamespace=n.oid AND c.relname=s.sequencename AND c.relkind='S' WHERE schemaname IN ($1,'public') ORDER BY schemaname,sequencename`, schema)
	if err != nil {
		return nil, nil, classifyPGError(op, err)
	}
	for sequenceRows.Next() {
		var schemaName, name, dataType, owner string
		var start, minValue, maxValue, increment, cache int64
		var cycle, contained bool
		if err := sequenceRows.Scan(&schemaName, &name, &dataType, &start, &minValue, &maxValue, &increment, &cache, &cycle, &owner, &contained); err != nil {
			sequenceRows.Close()
			return nil, nil, err
		}
		row := core.JSONObject{"schema": schemaName, "name": name, "data_type": dataType, "start_value": start, "min_value": minValue, "max_value": maxValue, "increment": increment, "cache_size": cache, "cycle": cycle, "owner": owner, "contained_in_schema": contained, "required_for_restore": true}
		row["definition"] = sequenceDefinition(schemaName, name, row)
		result.Sequences = append(result.Sequences, row)
	}
	if err := sequenceRows.Err(); err != nil {
		sequenceRows.Close()
		return nil, nil, err
	}
	sequenceRows.Close()
	if result.SharedReferenceTables, err = queryJSONObjects(ctx, tx, `SELECT DISTINCT refns.nspname AS schema,refcls.relname AS name,pg_get_userbyid(refcls.relowner) AS owner,true AS required_for_restore,'shared-reference-table' AS kind FROM pg_constraint con JOIN pg_class child ON child.oid=con.conrelid JOIN pg_namespace childns ON childns.oid=child.relnamespace JOIN pg_class refcls ON refcls.oid=con.confrelid JOIN pg_namespace refns ON refns.oid=refcls.relnamespace WHERE con.contype='f' AND childns.nspname=$1 AND refns.nspname<>$1 ORDER BY 1,2`, schema); err != nil {
		return nil, nil, classifyPGError(op, err)
	}
	tableRows, err := tx.Query(ctx, `SELECT c.relname,pg_get_userbyid(c.relowner) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relkind IN ('r','p') ORDER BY c.relname`, schema)
	if err != nil {
		return nil, nil, classifyPGError(op, err)
	}
	type tableOwnerRow struct{ table, owner string }
	tableOwnerRows := []tableOwnerRow{}
	for tableRows.Next() {
		var table, owner string
		if err := tableRows.Scan(&table, &owner); err != nil {
			tableRows.Close()
			return nil, nil, err
		}
		tableOwnerRows = append(tableOwnerRows, tableOwnerRow{table, owner})
	}
	tableRows.Close()
	for _, row := range tableOwnerRows {
		q, _ := QuoteQualifiedIdentifier(schema, row.table)
		var count int64
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM "+q).Scan(&count); err != nil {
			return nil, nil, classifyPGError(op, err)
		}
		result.Tables = append(result.Tables, schemaTableEvidence{Schema: schema, Table: row.table, Owner: row.owner, RowCount: count})
	}
	if err := tableRows.Err(); err != nil {
		return nil, nil, err
	}
	ownership := []core.JSONObject{{"kind": "schema", "schema": schema, "name": schema, "owner": "tenantdb_owner"}}
	for _, table := range result.Tables {
		ownership = append(ownership, core.JSONObject{"kind": "table", "schema": schema, "name": table.Table, "owner": table.Owner})
	}
	for _, rows := range [][]core.JSONObject{result.Sequences, result.Functions, result.Types} {
		for _, object := range rows {
			objectSchema, _ := object["schema"].(string)
			name, _ := object["name"].(string)
			owner, _ := object["owner"].(string)
			kind := "object"
			if object["identity_arguments"] != nil {
				kind = "function"
			} else if object["data_type"] != nil {
				kind = "sequence"
			} else {
				kind = "type"
			}
			ownership = append(ownership, core.JSONObject{"kind": kind, "schema": objectSchema, "name": name, "owner": owner})
		}
	}
	for _, extension := range result.Extensions {
		name, _ := extension["name"].(string)
		owner, _ := extension["owner"].(string)
		ownership = append(ownership, core.JSONObject{"kind": "extension", "name": name, "owner": owner})
	}
	result.Ownership = ownership
	if result.Grants, err = queryJSONObjects(ctx, tx, `SELECT * FROM (
		SELECT 'schema' AS object_kind,''::text AS object_schema,n.nspname AS object_name,grantee.rolname AS grantee,grantor.rolname AS grantor,acl.privilege_type,acl.is_grantable FROM pg_namespace n CROSS JOIN LATERAL aclexplode(n.nspacl) acl JOIN pg_roles grantee ON grantee.oid=acl.grantee JOIN pg_roles grantor ON grantor.oid=acl.grantor WHERE n.nspname=$1
		UNION ALL
		SELECT c.relkind::text,n.nspname,c.relname,grantee.rolname,grantor.rolname,acl.privilege_type,acl.is_grantable FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace CROSS JOIN LATERAL aclexplode(c.relacl) acl JOIN pg_roles grantee ON grantee.oid=acl.grantee JOIN pg_roles grantor ON grantor.oid=acl.grantor WHERE n.nspname=$1
		UNION ALL
		SELECT 'function',n.nspname,p.proname,grantee.rolname,grantor.rolname,acl.privilege_type,acl.is_grantable FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace CROSS JOIN LATERAL aclexplode(p.proacl) acl JOIN pg_roles grantee ON grantee.oid=acl.grantee JOIN pg_roles grantor ON grantor.oid=acl.grantor WHERE n.nspname=$1
		UNION ALL
		SELECT 'type',n.nspname,t.typname,grantee.rolname,grantor.rolname,acl.privilege_type,acl.is_grantable FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace CROSS JOIN LATERAL aclexplode(t.typacl) acl JOIN pg_roles grantee ON grantee.oid=acl.grantee JOIN pg_roles grantor ON grantor.oid=acl.grantor WHERE n.nspname=$1
	) grants ORDER BY object_kind,object_schema,object_name,grantee,privilege_type`, schema); err != nil {
		return nil, nil, classifyPGError(op, err)
	}
	names := []string{}
	for _, extension := range result.Extensions {
		if name, ok := extension["name"].(string); ok {
			names = append(names, "extension:"+name)
		}
	}
	sort.Strings(names)
	return result, names, nil
}

type portableSchemaDependencyFile struct {
	Format       string                       `json:"format"`
	SchemaName   string                       `json:"schemaName"`
	Dependencies []core.SharedDependencyEntry `json:"dependencies"`
}

func portableSharedDependencyMetadata(raw []byte) (core.JSONObject, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return core.JSONObject{}, nil
	}
	var value any
	if err := core.UnmarshalCanonical(raw, &value); err != nil {
		// PostgreSQL jsonb output is ordinary JSON rather than a typed canonical
		// record; decode it without imposing typed-record unknown-field rules.
		if err := json.Unmarshal(raw, &value); err != nil {
			return nil, err
		}
	}
	object, ok := value.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("dependency metadata is not an object")
	}
	return core.JSONObject(object), nil
}

func capturePortableSharedDependencies(ctx context.Context, tx pgx.Tx, schema string) ([]core.SharedDependencyEntry, []string, error) {
	rows, err := tx.Query(ctx, `SELECT 'sequence' AS kind, c.relname AS name, pg_get_userbyid(c.relowner) AS owner, NULL::text AS version, jsonb_build_object('owner',pg_get_userbyid(c.relowner),'grantees',coalesce((SELECT jsonb_agg(jsonb_build_object('grantee',pg_get_userbyid(a.grantee),'privileges',a.privilege_type)) FROM aclexplode(c.relacl) a),'[]'::jsonb)) AS metadata
		FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relkind='S'
		UNION ALL SELECT 'function', p.proname, pg_get_userbyid(p.proowner), NULL, jsonb_build_object('owner',pg_get_userbyid(p.proowner),'identityArguments',pg_get_function_identity_arguments(p.oid),'grantees',coalesce((SELECT jsonb_agg(jsonb_build_object('grantee',pg_get_userbyid(a.grantee),'privileges',a.privilege_type)) FROM aclexplode(p.proacl) a),'[]'::jsonb)) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname=$1
		UNION ALL SELECT 'type', t.typname, pg_get_userbyid(t.typowner), NULL, jsonb_build_object('owner',pg_get_userbyid(t.typowner)) FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace WHERE n.nspname=$1 AND t.typtype IN ('e','c')
		UNION ALL SELECT 'extension', e.extname, 'internal', e.extversion, jsonb_build_object('owner','internal','schema',(SELECT nspname FROM pg_namespace WHERE oid=e.extnamespace)) FROM pg_extension e WHERE e.extname <> 'plpgsql'
		ORDER BY 1,2`, schema)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	dependencies := []core.SharedDependencyEntry{}
	names := []string{}
	for rows.Next() {
		var kind, name, owner string
		var version *string
		var metadataRaw []byte
		if err := rows.Scan(&kind, &name, &owner, &version, &metadataRaw); err != nil {
			return nil, nil, err
		}
		metadata, err := portableSharedDependencyMetadata(metadataRaw)
		if err != nil {
			return nil, nil, err
		}
		ownership := "tenant"
		if kind == "extension" {
			ownership = "shared"
		}
		entry := core.SharedDependencyEntry{"kind": kind, "name": name, "ownership": ownership, "requiredForRestore": true, "metadata": metadata}
		if version != nil && *version != "" {
			(entry)["version"] = *version
		}
		dependencies = append(dependencies, entry)
		if kind == "extension" {
			names = append(names, "extension:"+name)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	sort.Strings(names)
	return dependencies, names, nil
}

func replaceFixedLengthSchemaToken(dump []byte, source, staging string) ([]byte, error) {
	sourceBytes := []byte(source)
	stagingBytes := []byte(staging)
	if len(sourceBytes) != len(stagingBytes) {
		return nil, core.NewError(core.ErrorCodeArtifactFormatUnsupported, "postgres.schema-restore.transform", "staging schema token length does not match source schema token length", false)
	}
	if bytes.Count(dump, sourceBytes) == 0 {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, "postgres.schema-restore.transform", "custom archive does not contain the authenticated source schema token", false)
	}
	return bytes.ReplaceAll(dump, sourceBytes, stagingBytes), nil
}

func validatePortableSchemaStaging(ctx context.Context, cp *ControlPlane, stagingSchema string) ([]string, error) {
	op := "postgres.schema-restore.validate"
	control := cp.cluster.control
	var badOwners int64
	if err := control.QueryRow(ctx, `SELECT count(*)::bigint FROM pg_class c JOIN pg_namespace ns ON ns.oid=c.relnamespace WHERE ns.nspname=$1 AND c.relkind IN ('r','p') AND pg_get_userbyid(c.relowner)<>'tenantdb_owner'`, stagingSchema).Scan(&badOwners); err != nil {
		return nil, classifyPGError(op, err)
	}
	if badOwners != 0 {
		return nil, core.NewError(core.ErrorCodeRestoreFailed, op, "staged schema contains objects not owned by tenantdb_owner", false)
	}
	rows, err := control.Query(ctx, `SELECT c.relname FROM pg_class c JOIN pg_namespace ns ON ns.oid=c.relnamespace WHERE ns.nspname=$1 AND c.relkind IN ('r','p') ORDER BY c.relname`, stagingSchema)
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	defer rows.Close()
	objects := []string{}
	for rows.Next() {
		var table string
		if err := rows.Scan(&table); err != nil {
			return nil, err
		}
		objects = append(objects, table)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for _, table := range objects {
		q, _ := QuoteQualifiedIdentifier(stagingSchema, table)
		if _, err := control.Exec(ctx, "SELECT 1 FROM "+q+" WHERE false"); err != nil {
			return nil, classifyPGError(op, err)
		}
	}
	return objects, nil
}

func writeSchemaArtifact(ctx context.Context, dst io.Writer, work string, dumpPath string, deps *portableSchemaDependencyFile, manifest core.TenantArtifactManifest, tempRoot string) (*core.EnvelopeWriteResult, error) {
	depBytes, err := core.MarshalCanonical(deps)
	if err != nil {
		return nil, err
	}
	dumpInfo, err := os.Stat(dumpPath)
	if err != nil {
		return nil, err
	}
	dump, err := os.Open(dumpPath)
	if err != nil {
		return nil, err
	}
	defer dump.Close()
	members := []core.TDBTAR1InputMember{{Name: "schema.dump", Size: dumpInfo.Size(), Reader: dump}, {Name: "shared-dependencies.json", Size: int64(len(depBytes)), Reader: bytes.NewReader(depBytes)}}
	tarPath := filepath.Join(work, "payload.tar")
	tarFile, err := os.OpenFile(tarPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	if err := core.WriteTDBTAR1(ctx, tarFile, members); err != nil {
		_ = tarFile.Close()
		return nil, err
	}
	if err := tarFile.Close(); err != nil {
		return nil, err
	}
	input, err := os.Open(tarPath)
	if err != nil {
		return nil, err
	}
	defer input.Close()
	return core.WriteEnvelope(ctx, dst, manifest, input, core.EnvelopeWriteOptions{TempDir: tempRoot})
}

func pgCommand(ctx context.Context, tool string, rawURL string, args ...string) error {
	env, host, port, user, database, err := pgConnectionParts(rawURL)
	if err != nil {
		return err
	}
	all := append([]string{"-h", host, "-p", port, "-U", user, "-d", database}, args...)
	cmd := exec.CommandContext(ctx, tool, all...)
	cmd.Env = env
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%s failed: %s", tool, strings.TrimSpace(stderr.String()))
	}
	return nil
}

// ExportSchemaTenant produces a PostgreSQL 18 custom-format pg_dump plus a
// complete shared-dependencies.json member inside tdbtar1 inside tdba1. Export
// holds the tenant's exclusive lifecycle transaction lock for the full dump so
// concurrent strict writers are quiesced rather than merely observed.
func (cp *ControlPlane) ExportSchemaTenant(ctx context.Context, dst io.Writer, options SchemaExportOptions) (*SchemaExportResult, error) {
	op := "postgres.export.schema"
	if err := cp.cluster.validateOpen(op); err != nil {
		return nil, err
	}
	if dst == nil {
		return nil, fmt.Errorf("destination must not be nil")
	}
	if err := ValidateSchemaName(options.SchemaName); err != nil {
		return nil, err
	}
	if err := options.TenantKey.Validate(); err != nil {
		return nil, err
	}
	if options.ArtifactID == "" {
		id, err := core.NewUUIDv7()
		if err != nil {
			return nil, err
		}
		options.ArtifactID = core.ArtifactId(id)
	}
	expectedSchema, err := SchemaNameForTenantKey(options.TenantKey)
	if err != nil {
		return nil, err
	}
	if options.SchemaName != expectedSchema {
		return nil, core.NewError(core.ErrorCodeTenantStateConflict, op, "schema export schema is not bound to the authenticated tenant key", false)
	}
	if options.PgDumpPath == "" {
		options.PgDumpPath = "pg_dump"
	}
	pgDumpPath, pgDumpVersion, err := resolvePostgres18Tool(ctx, "pg_dump", options.PgDumpPath)
	if err != nil {
		return nil, err
	}
	pgRestorePath, _, err := resolvePostgres18Tool(ctx, "pg_restore", options.PgRestorePath)
	if err != nil {
		return nil, err
	}
	_ = pgRestorePath
	_ = pgDumpVersion
	lockKey, err := LifecycleAdvisoryLockKey(options.TenantKey)
	if err != nil {
		return nil, err
	}
	conn, err := cp.cluster.control.pool.Acquire(ctx)
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	defer conn.Release()
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadWrite})
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(context.Background())
		}
	}()
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1::bigint)", lockKey); err != nil {
		return nil, classifyPGError(op, err)
	}
	var stateText, lifecycleSchema *string
	if err := tx.QueryRow(ctx, `SELECT state,schema_name FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid FOR SHARE`, string(options.TenantKey)).Scan(&stateText, &lifecycleSchema); err != nil {
		if err == pgx.ErrNoRows {
			return nil, core.NewError(core.ErrorCodeTenantNotFound, op, "tenant lifecycle row does not exist", false)
		}
		return nil, classifyPGError(op, err)
	}
	state := core.TenantLifecycleState(*stateText)
	if lifecycleSchema == nil || *lifecycleSchema != options.SchemaName {
		return nil, core.NewError(core.ErrorCodeTenantStateConflict, op, "tenant lifecycle schema does not match the authenticated schema", false)
	}
	if state == core.TenantErasing || state == core.TenantErased || state == core.TenantDeleting || state == core.TenantDeleted || state == core.TenantPurging || state == core.TenantPurged {
		return nil, lifecycleStateError(op, state)
	}
	if err := cp.AssertRestoreNotSuppressed(ctx, options.TenantKey); err != nil {
		return nil, err
	}
	dependencies, names, err := capturePortableSharedDependencies(ctx, tx, options.SchemaName)
	if err != nil {
		return nil, err
	}
	if options.TempDir == "" {
		options.TempDir = os.TempDir()
	}
	work, err := os.MkdirTemp(options.TempDir, "tenantdb-pg-schema-export-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(work)
	dumpPath := filepath.Join(work, "schema.dump")
	dumpURL := cp.cluster.config.AdminURL
	if dumpURL == "" {
		dumpURL = cp.cluster.config.ControlURL
	}
	if err := pgCommand(ctx, pgDumpPath, dumpURL, "--format=custom", "--schema-only", "--schema="+options.SchemaName, "--file="+dumpPath); err != nil {
		return nil, core.WrapError(core.ErrorCodeBackupFailed, op, "pg_dump schema export failed", false, err)
	}
	info, err := os.Stat(dumpPath)
	if err != nil || info.Size() == 0 {
		return nil, core.NewError(core.ErrorCodeBackupFailed, op, "pg_dump produced no archive bytes", false)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, classifyPGError(op, err)
	}
	committed = true
	deps := &portableSchemaDependencyFile{Format: "postgres-shared-dependencies/v1", SchemaName: options.SchemaName, Dependencies: dependencies}
	manifest := core.TenantArtifactManifest{FormatVersion: 1, Envelope: core.ArtifactEnvelopeTDBA1, ArtifactId: options.ArtifactID, Purpose: core.ArtifactPurposeArchive, ArtifactKind: core.ArtifactKindPostgresSchemaDump, Engine: core.EnginePostgres, Isolation: core.IsolationPostgresSchema, TenantKey: &options.TenantKey, SchemaName: &options.SchemaName, Coverage: core.ArtifactCoverageArchivePoint, SharedDependencyManifest: dependencies, PayloadMediaType: "application/vnd.tenantdb.tdbtar1", Compression: core.ArtifactCompressionNone, CreatedAt: time.Now().UTC().Truncate(time.Millisecond)}
	wr, err := writeSchemaArtifact(ctx, dst, work, dumpPath, deps, manifest, options.TempDir)
	if err != nil {
		return nil, err
	}
	return &SchemaExportResult{Manifest: wr.Manifest, SharedDependencies: names, ByteLength: info.Size()}, nil
}

func randomHexBytes(n int) string {
	buf := make([]byte, n)
	_, _ = rand.Read(buf)
	return hex.EncodeToString(buf)
}

func installSharedDependencyShells(ctx context.Context, conn *pgx.Conn, deps *schemaDependencyFile, sourceSchema string) error {
	for _, extension := range deps.Extensions {
		name, _ := extension["name"].(string)
		schema, _ := extension["schema"].(string)
		version, _ := extension["version"].(string)
		if name == "" || schema == "" {
			continue
		}
		qname, _ := QuoteIdentifier(name)
		qschema, _ := QuoteIdentifier(schema)
		sql := "CREATE EXTENSION IF NOT EXISTS " + qname + " WITH SCHEMA " + qschema
		if version != "" {
			sql += " VERSION " + quoteLiteral(version)
		}
		if _, err := conn.Exec(ctx, sql); err != nil {
			return err
		}
	}
	for _, collection := range [][]core.JSONObject{deps.Types, deps.Sequences, deps.Functions} {
		for _, object := range collection {
			contained, _ := object["contained_in_schema"].(bool)
			if contained {
				continue // schema-local objects are restored by pg_restore itself
			}
			definition, _ := object["definition"].(string)
			schema, _ := object["schema"].(string)
			if schema != "" && schema != "public" {
				q, _ := QuoteIdentifier(schema)
				if _, err := conn.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+q); err != nil {
					return err
				}
			}
			if definition != "" {
				if _, err := conn.Exec(ctx, definition); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func canonicalGrantSet(grants []core.JSONObject, sourceSchema, stagedSchema string) ([]string, error) {
	out := make([]string, 0, len(grants))
	for _, grant := range grants {
		copyObject := core.JSONObject{}
		for key, value := range grant {
			if text, ok := value.(string); ok {
				if text == sourceSchema {
					text = stagedSchema
				}
				copyObject[key] = text
			} else {
				copyObject[key] = value
			}
		}
		bytes, err := core.MarshalCanonical(copyObject)
		if err != nil {
			return nil, err
		}
		out = append(out, string(bytes))
	}
	sort.Strings(out)
	return out, nil
}

func validateSchemaStaging(ctx context.Context, cp *ControlPlane, deps *schemaDependencyFile, stagingSchema string) ([]string, error) {
	op := "postgres.restore.schema.validate"
	control := cp.cluster.control
	var owner string
	if err := control.QueryRow(ctx, `SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname=$1`, stagingSchema).Scan(&owner); err != nil {
		return nil, classifyPGError(op, err)
	}
	if owner != "tenantdb_owner" {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "staged schema is not owned by tenantdb_owner", false)
	}
	rows, err := control.Query(ctx, `SELECT c.relname,pg_get_userbyid(c.relowner) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relkind IN ('r','p') ORDER BY c.relname`, stagingSchema)
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	objects := []string{}
	owners := map[string]string{}
	for rows.Next() {
		var table, tableOwner string
		if err := rows.Scan(&table, &tableOwner); err != nil {
			rows.Close()
			return nil, err
		}
		objects = append(objects, table)
		owners[table] = tableOwner
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(objects) != len(deps.Tables) {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "staged table inventory does not match the export manifest", false)
	}
	for i, expected := range deps.Tables {
		if i >= len(objects) || objects[i] != expected.Table {
			return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "staged table set does not match the export manifest", false)
		}
		if owners[expected.Table] != expected.Owner {
			return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "staged object ownership does not match the export manifest", false)
		}
		q, _ := QuoteQualifiedIdentifier(stagingSchema, expected.Table)
		var count int64
		if err := control.QueryRow(ctx, "SELECT count(*) FROM "+q).Scan(&count); err != nil {
			return nil, classifyPGError(op, err)
		}
		if count != expected.RowCount {
			return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "staged row count does not match export evidence", false)
		}
		if _, err := control.Exec(ctx, "SELECT 1 FROM "+q+" WHERE false"); err != nil {
			return nil, classifyPGError(op, err)
		}
	}
	for _, extension := range deps.Extensions {
		name, _ := extension["name"].(string)
		version, _ := extension["version"].(string)
		var found bool
		if err := control.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname=$1 AND extversion=$2)`, name, version).Scan(&found); err != nil {
			return nil, classifyPGError(op, err)
		}
		if !found {
			return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "required extension dependency is missing or has an incompatible version", false)
		}
	}
	checks := []struct {
		items []core.JSONObject
		sql   string
	}{
		{deps.Types, `SELECT EXISTS(SELECT 1 FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace WHERE n.nspname=$1 AND t.typname=$2)`},
		{deps.Sequences, `SELECT EXISTS(SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relname=$2 AND c.relkind='S')`},
		{deps.SharedReferenceTables, `SELECT EXISTS(SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relname=$2 AND c.relkind IN ('r','p'))`},
	}
	for _, check := range checks {
		for _, object := range check.items {
			contained, _ := object["contained_in_schema"].(bool)
			if contained {
				continue
			}
			schema, _ := object["schema"].(string)
			name, _ := object["name"].(string)
			var found bool
			if err := control.QueryRow(ctx, check.sql, schema, name).Scan(&found); err != nil {
				return nil, classifyPGError(op, err)
			}
			if !found {
				return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "required shared dependency is missing", false)
			}
		}
	}
	for _, function := range deps.Functions {
		contained, _ := function["contained_in_schema"].(bool)
		if contained {
			continue
		}
		schema, _ := function["schema"].(string)
		name, _ := function["name"].(string)
		args, _ := function["identity_arguments"].(string)
		var found bool
		if err := control.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname=$1 AND p.proname=$2 AND pg_get_function_identity_arguments(p.oid)=$3)`, schema, name, args).Scan(&found); err != nil {
			return nil, classifyPGError(op, err)
		}
		if !found {
			return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "required shared function dependency is missing", false)
		}
	}
	var unsafeFunctions int
	if err := control.QueryRow(ctx, `SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname=$1 AND strpos(p.prosrc,$2)>0`, stagingSchema, deps.Schema).Scan(&unsafeFunctions); err != nil {
		return nil, classifyPGError(op, err)
	}
	if unsafeFunctions != 0 {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "staged function bodies still reference the source schema and cannot be safely activated", false)
	}
	currentGrants, err := queryJSONObjects(ctx, control, `SELECT * FROM (
		SELECT 'schema' AS object_kind,''::text AS object_schema,n.nspname AS object_name,grantee.rolname AS grantee,grantor.rolname AS grantor,acl.privilege_type,acl.is_grantable FROM pg_namespace n CROSS JOIN LATERAL aclexplode(n.nspacl) acl JOIN pg_roles grantee ON grantee.oid=acl.grantee JOIN pg_roles grantor ON grantor.oid=acl.grantor WHERE n.nspname=$1
		UNION ALL
		SELECT c.relkind::text,n.nspname,c.relname,grantee.rolname,grantor.rolname,acl.privilege_type,acl.is_grantable FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace CROSS JOIN LATERAL aclexplode(c.relacl) acl JOIN pg_roles grantee ON grantee.oid=acl.grantee JOIN pg_roles grantor ON grantor.oid=acl.grantor WHERE n.nspname=$1
		UNION ALL
		SELECT 'function',n.nspname,p.proname,grantee.rolname,grantor.rolname,acl.privilege_type,acl.is_grantable FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace CROSS JOIN LATERAL aclexplode(p.proacl) acl JOIN pg_roles grantee ON grantee.oid=acl.grantee JOIN pg_roles grantor ON grantor.oid=acl.grantor WHERE n.nspname=$1
		UNION ALL
		SELECT 'type',n.nspname,t.typname,grantee.rolname,grantor.rolname,acl.privilege_type,acl.is_grantable FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace CROSS JOIN LATERAL aclexplode(t.typacl) acl JOIN pg_roles grantee ON grantee.oid=acl.grantee JOIN pg_roles grantor ON grantor.oid=acl.grantor WHERE n.nspname=$1
	) grants ORDER BY object_kind,object_schema,object_name,grantee,privilege_type`, stagingSchema)
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	expectedGrants, err := canonicalGrantSet(deps.Grants, deps.Schema, stagingSchema)
	if err != nil {
		return nil, err
	}
	actualGrants, err := canonicalGrantSet(currentGrants, stagingSchema, stagingSchema)
	if err != nil {
		return nil, err
	}
	if strings.Join(expectedGrants, "\n") != strings.Join(actualGrants, "\n") {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "staged grant inventory does not match export evidence", false)
	}
	return objects, nil
}

// RestoreSchemaDumpToStaging restores through pg_restore without textual SQL
// rewriting. The immutable archive is first restored into a disposable scratch
// database, the cataloged schema is renamed there, a schema-native staging dump
// is produced, and that second custom archive is restored directly into the
// unique tdb_stage_<hex> schema in the target database.
func (cp *ControlPlane) RestoreSchemaDumpToStaging(ctx context.Context, src io.Reader, stagingSchema string) ([]string, error) {
	op := "postgres.restore.schema"
	if err := cp.cluster.validateOpen(op); err != nil {
		return nil, err
	}
	if src == nil {
		return nil, fmt.Errorf("schema restore source must not be nil")
	}
	pgRestorePath, _, err := resolvePostgres18Tool(ctx, "pg_restore", "pg_restore")
	if err != nil {
		return nil, err
	}
	work, err := os.MkdirTemp("", "tenantdb-pg-schema-restore-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(work)
	tarPath := filepath.Join(work, "payload.tar")
	out, err := os.OpenFile(tarPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	readResult, readErr := core.ReadEnvelope(ctx, src, out, core.EnvelopeReadOptions{})
	closeErr := out.Close()
	if readErr != nil {
		return nil, readErr
	}
	if closeErr != nil {
		return nil, closeErr
	}
	if readResult.Manifest.ArtifactKind != core.ArtifactKindPostgresSchemaDump || readResult.Manifest.Engine != core.EnginePostgres || readResult.Manifest.Isolation != core.IsolationPostgresSchema || readResult.Manifest.TenantKey == nil || readResult.Manifest.SchemaName == nil || ValidateSchemaName(*readResult.Manifest.SchemaName) != nil {
		return nil, core.NewError(core.ErrorCodeArtifactFormatUnsupported, op, "artifact is not an authenticated tenant schema dump", false)
	}
	var tombstones int
	if err := cp.cluster.control.QueryRow(ctx, `SELECT count(*) FROM tenantdb_control.privacy_tombstone WHERE tenant_key=$1::uuid AND suppression_required_until > now()`, string(*readResult.Manifest.TenantKey)).Scan(&tombstones); err != nil {
		return nil, classifyPGError(op, err)
	}
	if tombstones != 0 {
		return nil, core.NewError(core.ErrorCodeRestoreAfterErasure, op, "schema restore of an erased tenant incarnation is forbidden", false)
	}
	files, err := extractTDBTAR1ToDisk(ctx, tarPath, work)
	if err != nil {
		return nil, err
	}
	if len(files) != 2 || files["schema.dump"] == "" || files["shared-dependencies.json"] == "" {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "schema archive must contain exactly schema.dump and shared-dependencies.json", false)
	}
	depBytes, err := os.ReadFile(files["shared-dependencies.json"])
	if err != nil {
		return nil, err
	}
	var deps portableSchemaDependencyFile
	if err := json.Unmarshal(depBytes, &deps); err != nil {
		return nil, core.WrapError(core.ErrorCodeArtifactCorrupt, op, "shared dependency manifest is malformed", false, err)
	}
	sourceSchema := *readResult.Manifest.SchemaName
	if deps.Format != "postgres-shared-dependencies/v1" || deps.SchemaName != sourceSchema || deps.Dependencies == nil {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "shared dependency manifest does not match the authenticated schema dump", false)
	}
	dump, err := os.ReadFile(files["schema.dump"])
	if err != nil {
		return nil, err
	}
	if len(dump) < 5 || string(dump[:5]) != "PGDMP" {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "schema.dump is not a PostgreSQL custom-format archive", false)
	}
	const stagingPrefix = "tdb_stage_"
	tokenLength := len(sourceSchema) - len(stagingPrefix)
	if tokenLength < 16 || tokenLength > 32 || tokenLength%2 != 0 {
		return nil, core.NewError(core.ErrorCodeArtifactFormatUnsupported, op, "source schema name cannot be staged under a same-length tdb_stage_<opHex> token", false)
	}
	if stagingSchema == "" {
		stagingSchema = stagingPrefix + randomHexBytes(tokenLength/2)
	}
	if !regexp.MustCompile(`^tdb_stage_[0-9a-f]{16,32}$`).MatchString(stagingSchema) || len(stagingSchema) != len(sourceSchema) {
		return nil, fmt.Errorf("staging schema must be a unique same-length non-tenant tdb_stage_<hex> identifier")
	}
	var exists bool
	if err := cp.cluster.control.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname=$1)`, stagingSchema).Scan(&exists); err != nil {
		return nil, classifyPGError(op, err)
	}
	if exists {
		return nil, core.NewError(core.ErrorCodeTenantStateConflict, op, "staging schema already exists", false)
	}
	transformed, err := replaceFixedLengthSchemaToken(dump, sourceSchema, stagingSchema)
	if err != nil {
		return nil, err
	}
	transformedPath := filepath.Join(work, "transformed.dump")
	if err := os.WriteFile(transformedPath, transformed, 0o600); err != nil {
		return nil, err
	}
	targetURL := cp.cluster.config.AdminURL
	if targetURL == "" {
		targetURL = cp.cluster.config.MigratorURL
	}
	if targetURL == "" {
		return nil, core.NewError(core.ErrorCodeArtifactAccessDenied, op, "schema archive staging requires an operator or migrator connection", false)
	}
	stagingComplete := false
	defer func() {
		if !stagingComplete {
			ctx2, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, _ = cp.cluster.migrator.Exec(ctx2, "DROP SCHEMA IF EXISTS "+mustQuote(stagingSchema)+" CASCADE")
		}
	}()
	if err := pgCommand(ctx, pgRestorePath, targetURL, "--exit-on-error", "--single-transaction", transformedPath); err != nil {
		return nil, core.WrapError(core.ErrorCodeRestoreFailed, op, "pg_restore target staging restoration failed", false, err)
	}
	objects, err := validatePortableSchemaStaging(ctx, cp, stagingSchema)
	if err != nil {
		return nil, err
	}
	stagingComplete = true
	return objects, nil
}

func SchemaDumpSHA256(path string) (string, error) {
	_, digest, err := sha256File(path)
	return digest, err
}
func schemaEvidenceHash(schema string, objects []string) string {
	h := sha256.New()
	_, _ = h.Write([]byte(schema))
	for _, o := range objects {
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(o))
	}
	return hex.EncodeToString(h.Sum(nil))
}
