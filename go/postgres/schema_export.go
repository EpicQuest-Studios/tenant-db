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
	"strconv"
	"strings"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/jackc/pgx/v5"
	pgquery "github.com/pganalyze/pg_query_go/v6"
)

type SchemaExportOptions struct {
	SchemaName     string
	TenantKey      core.TenantKey
	ArtifactID     core.ArtifactId
	PgDumpPath     string
	PgRestorePath  string
	TempDir        string
	KeyProvider    core.KeyProvider
	KeyID          string
	LocatorURI     string
	RetentionClass string
	RetainUntil    *time.Time
}
type SchemaExportResult struct {
	Manifest           core.TenantArtifactManifest
	SharedDependencies []string
	ByteLength         int64
}

type schemaDependencyFile struct {
	Format                string                       `json:"format"`
	FormatVersion         int                          `json:"formatVersion"`
	Schema                string                       `json:"schema"`
	SchemaName            string                       `json:"schemaName"`
	TenantKey             core.TenantKey               `json:"tenantKey"`
	Dependencies          []core.SharedDependencyEntry `json:"dependencies"`
	GeneratedAt           time.Time                    `json:"generatedAt"`
	PgDumpVersion         string                       `json:"pgDumpVersion"`
	PgRestoreVersion      string                       `json:"pgRestoreVersion"`
	Quiescence            core.JSONObject              `json:"quiescence"`
	Extensions            []core.JSONObject            `json:"extensions"`
	Types                 []core.JSONObject            `json:"types"`
	Functions             []core.JSONObject            `json:"functions"`
	Sequences             []core.JSONObject            `json:"sequences"`
	SharedReferenceTables []core.JSONObject            `json:"sharedReferenceTables"`
	Tables                []schemaTableEvidence        `json:"tables"`
	Ownership             []core.JSONObject            `json:"ownership"`
	Grants                []core.JSONObject            `json:"grants"`
}

type schemaTableEvidence struct {
	Schema   string `json:"schema"`
	Table    string `json:"table"`
	Owner    string `json:"owner"`
	RowCount int64  `json:"rowCount"`
}

func (e *schemaTableEvidence) UnmarshalJSON(data []byte) error {
	type wire struct {
		Schema   string          `json:"schema"`
		Table    string          `json:"table"`
		Owner    string          `json:"owner"`
		RowCount json.RawMessage `json:"rowCount"`
	}
	var decoded wire
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	e.Schema, e.Table, e.Owner = decoded.Schema, decoded.Table, decoded.Owner
	var numeric int64
	if err := json.Unmarshal(decoded.RowCount, &numeric); err == nil {
		e.RowCount = numeric
		return nil
	}
	var text string
	if err := json.Unmarshal(decoded.RowCount, &text); err != nil {
		return err
	}
	parsed, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return err
	}
	e.RowCount = parsed
	return nil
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

// typeShellDDL reconstructs portable non-table type shells. Enum labels,
// composite attributes, and domain base/default/nullability/check evidence are
// structural dependency inputs for scratch restoration; table rowtypes are not
// portable shared dependencies and remain pg_restore-owned.
func typeShellDDL(ctx context.Context, tx pgx.Tx, schema, name, kind, owner string) (string, error) {
	qualified, err := QuoteQualifiedIdentifier(schema, name)
	if err != nil {
		return "", err
	}
	statements := []string{}
	switch kind {
	case "c":
		rows, err := tx.Query(ctx, `SELECT a.attname,format_type(a.atttypid,a.atttypmod) FROM pg_type t JOIN pg_class c ON c.reltype=t.oid JOIN pg_namespace n ON n.oid=t.typnamespace JOIN pg_attribute a ON a.attrelid=c.oid WHERE n.nspname=$1 AND t.typname=$2 AND c.relkind='c' AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum`, schema, name)
		if err != nil {
			return "", err
		}
		attrs := []string{}
		for rows.Next() {
			var attrName, attrType string
			if err := rows.Scan(&attrName, &attrType); err != nil {
				rows.Close()
				return "", err
			}
			qattr, err := QuoteIdentifier(attrName)
			if err != nil {
				rows.Close()
				return "", err
			}
			attrs = append(attrs, qattr+" "+attrType)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return "", err
		}
		if len(attrs) == 0 {
			return "", fmt.Errorf("composite type %s has no restorable attributes", qualified)
		}
		statements = append(statements, "CREATE TYPE "+qualified+" AS ("+strings.Join(attrs, ", ")+")")
	case "d":
		var baseType string
		var notNull bool
		var defaultExpr *string
		if err := tx.QueryRow(ctx, `SELECT format_type(t.typbasetype,t.typtypmod),t.typnotnull,t.typdefault FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace WHERE n.nspname=$1 AND t.typname=$2`, schema, name).Scan(&baseType, &notNull, &defaultExpr); err != nil {
			return "", err
		}
		definition := "CREATE DOMAIN " + qualified + " AS " + baseType
		if defaultExpr != nil {
			definition += " DEFAULT " + *defaultExpr
		}
		if notNull {
			definition += " NOT NULL"
		}
		constraintRows, err := tx.Query(ctx, `SELECT con.conname,pg_get_constraintdef(con.oid) FROM pg_constraint con JOIN pg_type t ON t.oid=con.contypid JOIN pg_namespace n ON n.oid=t.typnamespace WHERE n.nspname=$1 AND t.typname=$2 ORDER BY con.conname`, schema, name)
		if err != nil {
			return "", err
		}
		constraints := []string{}
		for constraintRows.Next() {
			var constraintName, constraintDef string
			if err := constraintRows.Scan(&constraintName, &constraintDef); err != nil {
				constraintRows.Close()
				return "", err
			}
			qconstraint, err := QuoteIdentifier(constraintName)
			if err != nil {
				constraintRows.Close()
				return "", err
			}
			constraints = append(constraints, " CONSTRAINT "+qconstraint+" "+constraintDef)
		}
		constraintRows.Close()
		if err := constraintRows.Err(); err != nil {
			return "", err
		}
		statements = append(statements, definition+strings.Join(constraints, ""))
	default:
		return "", nil
	}
	if owner != "" {
		qowner, err := QuoteIdentifier(owner)
		if err != nil {
			return "", err
		}
		statements = append(statements, "ALTER TYPE "+qualified+" OWNER TO "+qowner)
	}
	return strings.Join(statements, ";\n") + ";", nil
}

// referenceTableShellDDL reconstructs the schema-only shell of a shared
// reference table. The shell is dependency evidence for the isolated scratch
// database: it preserves column types/defaults/nullability and primary/unique
// constraints needed by foreign-key restoration, but intentionally copies no
// rows and no foreign keys into the scratch database.
func referenceTableShellDDL(ctx context.Context, tx pgx.Tx, schema, table, owner string) (string, error) {
	qualified, err := QuoteQualifiedIdentifier(schema, table)
	if err != nil {
		return "", err
	}
	rows, err := tx.Query(ctx, `SELECT a.attname,format_type(a.atttypid,a.atttypmod),a.attnotnull,pg_get_expr(d.adbin,d.adrelid),a.attidentity,a.attgenerated
		FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_attribute a ON a.attrelid=c.oid
		LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
		WHERE n.nspname=$1 AND c.relname=$2 AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum`, schema, table)
	if err != nil {
		return "", err
	}
	columns := []string{}
	for rows.Next() {
		var name, typ, identity, generated string
		var notnull bool
		var expression *string
		if err := rows.Scan(&name, &typ, &notnull, &expression, &identity, &generated); err != nil {
			rows.Close()
			return "", err
		}
		qname, err := QuoteIdentifier(name)
		if err != nil {
			rows.Close()
			return "", err
		}
		definition := qname + " " + typ
		if generated != "" {
			if expression == nil {
				rows.Close()
				return "", fmt.Errorf("generated column evidence is incomplete")
			}
			definition += " GENERATED ALWAYS AS (" + *expression + ") STORED"
		} else {
			if identity == "a" {
				definition += " GENERATED ALWAYS AS IDENTITY"
			} else if identity == "d" {
				definition += " GENERATED BY DEFAULT AS IDENTITY"
			} else if expression != nil {
				definition += " DEFAULT " + *expression
			}
		}
		if notnull {
			definition += " NOT NULL"
		}
		columns = append(columns, definition)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return "", err
	}
	if len(columns) == 0 {
		return "", fmt.Errorf("shared reference table %s has no restorable columns", qualified)
	}
	statements := []string{"CREATE TABLE " + qualified + " (" + strings.Join(columns, ", ") + ")"}
	constraintRows, err := tx.Query(ctx, `SELECT con.conname,pg_get_constraintdef(con.oid)
		FROM pg_constraint con JOIN pg_class c ON c.oid=con.conrelid JOIN pg_namespace n ON n.oid=c.relnamespace
		WHERE n.nspname=$1 AND c.relname=$2 AND con.contype IN ('p','u') ORDER BY con.conname`, schema, table)
	if err != nil {
		return "", err
	}
	for constraintRows.Next() {
		var name, definition string
		if err := constraintRows.Scan(&name, &definition); err != nil {
			constraintRows.Close()
			return "", err
		}
		qname, err := QuoteIdentifier(name)
		if err != nil {
			constraintRows.Close()
			return "", err
		}
		statements = append(statements, "ALTER TABLE "+qualified+" ADD CONSTRAINT "+qname+" "+definition)
	}
	constraintRows.Close()
	if err := constraintRows.Err(); err != nil {
		return "", err
	}
	if owner != "" {
		qowner, err := QuoteIdentifier(owner)
		if err != nil {
			return "", err
		}
		statements = append(statements, "ALTER TABLE "+qualified+" OWNER TO "+qowner)
	}
	return strings.Join(statements, ";\n") + ";", nil
}

func captureSharedDependencies(ctx context.Context, tx pgx.Tx, schema string, tenantKey core.TenantKey, dumpVersion, restoreVersion string) (*schemaDependencyFile, []string, error) {
	op := "postgres.export.schema.dependencies"
	result := &schemaDependencyFile{Format: "postgres-shared-dependencies/v1", FormatVersion: 1, Schema: schema, SchemaName: schema, TenantKey: tenantKey, GeneratedAt: time.Now().UTC().Truncate(time.Millisecond), PgDumpVersion: dumpVersion, PgRestoreVersion: restoreVersion, Quiescence: core.JSONObject{"mode": "exclusive-lifecycle-lock", "lock": "pg_advisory_xact_lock"}, Extensions: []core.JSONObject{}, Types: []core.JSONObject{}, Functions: []core.JSONObject{}, Sequences: []core.JSONObject{}, SharedReferenceTables: []core.JSONObject{}, Tables: []schemaTableEvidence{}, Ownership: []core.JSONObject{}, Grants: []core.JSONObject{}}
	var err error
	if result.Extensions, err = queryJSONObjects(ctx, tx, `SELECT e.extname AS name,e.extversion AS version,n.nspname AS schema,pg_get_userbyid(e.extowner) AS owner,true AS required_for_restore FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace WHERE e.extname<>'plpgsql' ORDER BY e.extname`); err != nil {
		return nil, nil, classifyPGError(op, err)
	}
	if result.Types, err = queryJSONObjects(ctx, tx, `SELECT n.nspname AS schema,t.typname AS name,t.typtype::text AS kind,pg_get_userbyid(t.typowner) AS owner,(n.nspname=$1) AS contained_in_schema,true AS required_for_restore,t.oid::bigint AS oid FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace WHERE n.nspname IN ($1,'public') AND t.typtype IN ('e','c','d') AND NOT EXISTS(SELECT 1 FROM pg_class c WHERE c.reltype=t.oid AND c.relkind<>'c') AND NOT EXISTS(SELECT 1 FROM pg_depend d WHERE d.objid=t.oid AND d.deptype='e') ORDER BY n.nspname,t.typname`, schema); err != nil {
		return nil, nil, classifyPGError(op, err)
	}
	for i, object := range result.Types {
		kind, _ := object["kind"].(string)
		if kind == "e" {
			continue
		}
		objectSchema, _ := object["schema"].(string)
		name, _ := object["name"].(string)
		owner, _ := object["owner"].(string)
		definition, definitionErr := typeShellDDL(ctx, tx, objectSchema, name, kind, owner)
		if definitionErr != nil {
			return nil, nil, classifyPGError(op, definitionErr)
		}
		if definition != "" {
			object["definition"] = definition
			result.Types[i] = object
		}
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
	for i, object := range result.Types {
		// OIDs are database-local and must not become cross-engine artifact evidence.
		delete(object, "oid")
		if contained, _ := object["contained_in_schema"].(bool); contained {
			delete(object, "definition")
		}
		result.Types[i] = object
	}
	if result.Functions, err = queryJSONObjects(ctx, tx, `SELECT n.nspname AS schema,p.proname AS name,pg_get_function_identity_arguments(p.oid) AS identity_arguments,pg_get_userbyid(p.proowner) AS owner,l.lanname AS language,p.prosecdef AS security_definer,p.provolatile::text AS volatility,p.prokind::text AS function_kind,(n.nspname=$1) AS contained_in_schema,true AS required_for_restore,p.prosrc AS body,coalesce(p.proconfig,'{}'::text[]) AS config,pg_get_functiondef(p.oid) AS definition FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace JOIN pg_language l ON l.oid=p.prolang WHERE n.nspname IN ($1,'public') AND p.prokind IN ('f','p') AND NOT EXISTS(SELECT 1 FROM pg_depend d WHERE d.objid=p.oid AND d.deptype='e') ORDER BY n.nspname,p.proname`, schema); err != nil {
		return nil, nil, classifyPGError(op, err)
	}
	sequenceRows, err := tx.Query(ctx, `SELECT schemaname,sequencename,data_type::text,start_value,min_value,max_value,increment_by,cache_size,cycle,pg_get_userbyid(c.relowner) AS owner,(schemaname=$1) AS contained_in_schema FROM pg_sequences s JOIN pg_namespace n ON n.nspname=s.schemaname JOIN pg_class c ON c.relnamespace=n.oid AND c.relname=s.sequencename AND c.relkind='S' WHERE schemaname IN ($1,'public') AND NOT EXISTS(SELECT 1 FROM pg_depend d WHERE d.objid=c.oid AND d.deptype='e') ORDER BY schemaname,sequencename`, schema)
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
		if !contained {
			row["definition"] = sequenceDefinition(schemaName, name, row)
		}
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
	for i, object := range result.SharedReferenceTables {
		objectSchema, _ := object["schema"].(string)
		name, _ := object["name"].(string)
		owner, _ := object["owner"].(string)
		definition, definitionErr := referenceTableShellDDL(ctx, tx, objectSchema, name, owner)
		if definitionErr != nil {
			return nil, nil, classifyPGError(op, definitionErr)
		}
		object["definition"] = definition
		result.SharedReferenceTables[i] = object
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
	portable, err := capturePortableSharedDependencies(ctx, tx, schema)
	if err != nil {
		return nil, nil, classifyPGError(op, err)
	}
	result.Dependencies = portable
	sort.Strings(names)
	return result, names, nil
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

func capturePortableSharedDependencies(ctx context.Context, tx pgx.Tx, schema string) ([]core.SharedDependencyEntry, error) {
	rows, err := tx.Query(ctx, `SELECT 'sequence' AS kind, c.relname AS name, pg_get_userbyid(c.relowner) AS owner, NULL::text AS version, jsonb_build_object('owner',pg_get_userbyid(c.relowner),'grantees',coalesce((SELECT jsonb_agg(jsonb_build_object('grantee',pg_get_userbyid(a.grantee),'privileges',a.privilege_type)) FROM aclexplode(c.relacl) a),'[]'::jsonb)) AS metadata
		FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relkind='S' AND NOT EXISTS(SELECT 1 FROM pg_depend d WHERE d.objid=c.oid AND d.deptype='e')
		UNION ALL SELECT 'function', p.proname, pg_get_userbyid(p.proowner), NULL, jsonb_build_object('owner',pg_get_userbyid(p.proowner),'identityArguments',pg_get_function_identity_arguments(p.oid),'grantees',coalesce((SELECT jsonb_agg(jsonb_build_object('grantee',pg_get_userbyid(a.grantee),'privileges',a.privilege_type)) FROM aclexplode(p.proacl) a),'[]'::jsonb)) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname=$1 AND p.prokind IN ('f','p') AND NOT EXISTS(SELECT 1 FROM pg_depend d WHERE d.objid=p.oid AND d.deptype='e')
		UNION ALL SELECT 'type', t.typname, pg_get_userbyid(t.typowner), NULL, jsonb_build_object('owner',pg_get_userbyid(t.typowner)) FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace WHERE n.nspname=$1 AND t.typtype IN ('e','c','d') AND NOT EXISTS(SELECT 1 FROM pg_class c WHERE c.oid=t.typrelid AND c.relkind IN ('r','p','v','m','f')) AND NOT EXISTS(SELECT 1 FROM pg_depend d WHERE d.objid=t.oid AND d.deptype='e')
		UNION ALL SELECT 'extension', e.extname, 'internal', e.extversion, jsonb_build_object('owner','internal','schema',(SELECT nspname FROM pg_namespace WHERE oid=e.extnamespace)) FROM pg_extension e WHERE e.extname <> 'plpgsql'
		ORDER BY 1,2`, schema)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	dependencies := []core.SharedDependencyEntry{}
	for rows.Next() {
		var kind, name, owner string
		var version *string
		var metadataRaw []byte
		if err := rows.Scan(&kind, &name, &owner, &version, &metadataRaw); err != nil {
			return nil, err
		}
		metadata, err := portableSharedDependencyMetadata(metadataRaw)
		if err != nil {
			return nil, err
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
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return dependencies, nil
}

func writeSchemaArtifact(ctx context.Context, dst io.Writer, work string, dumpPath string, deps *schemaDependencyFile, manifest core.TenantArtifactManifest, tempRoot string, envelopeOptions core.EnvelopeWriteOptions) (*core.EnvelopeWriteResult, error) {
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
	envelopeOptions.TempDir = tempRoot
	return core.WriteEnvelope(ctx, dst, manifest, input, envelopeOptions)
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
// holds the tenant lifecycle lock for lifecycle fencing and pins one PostgreSQL
// repeatable-read snapshot shared with pg_dump, so dependency row evidence and
// dump rows describe the same committed point in time.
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
	pgRestorePath, pgRestoreVersion, err := resolvePostgres18Tool(ctx, "pg_restore", options.PgRestorePath)
	if err != nil {
		return nil, err
	}
	_ = pgRestorePath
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
	dependencies, names, err := captureSharedDependencies(ctx, tx, options.SchemaName, options.TenantKey, pgDumpVersion, pgRestoreVersion)
	if err != nil {
		return nil, err
	}
	var exportSnapshot string
	if err := tx.QueryRow(ctx, `SELECT pg_export_snapshot()`).Scan(&exportSnapshot); err != nil {
		return nil, classifyPGError(op, err)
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
	if err := pgCommand(ctx, pgDumpPath, dumpURL, "--format=custom", "--schema="+options.SchemaName, "--snapshot="+exportSnapshot, "--file="+dumpPath); err != nil {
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
	deps := dependencies
	manifest := core.TenantArtifactManifest{FormatVersion: 1, Envelope: core.ArtifactEnvelopeTDBA1, ArtifactId: options.ArtifactID, Purpose: core.ArtifactPurposeArchive, ArtifactKind: core.ArtifactKindPostgresSchemaDump, Engine: core.EnginePostgres, Isolation: core.IsolationPostgresSchema, TenantKey: &options.TenantKey, SchemaName: &options.SchemaName, Coverage: core.ArtifactCoverageArchivePoint, SharedDependencyManifest: dependencies.Dependencies, PayloadMediaType: "application/vnd.tenantdb.tdbtar1", Compression: core.ArtifactCompressionNone, CreatedAt: time.Now().UTC().Truncate(time.Millisecond)}
	wr, err := writeSchemaArtifact(ctx, dst, work, dumpPath, deps, manifest, options.TempDir, core.EnvelopeWriteOptions{KeyProvider: options.KeyProvider, KeyID: options.KeyID})
	if err != nil {
		return nil, err
	}
	if err := catalogArtifactPublication(ctx, cp, artifactCatalogPublication{TenantKey: options.TenantKey, ArtifactID: wr.Manifest.ArtifactId, Purpose: wr.Manifest.Purpose, LocatorURI: options.LocatorURI, Manifest: wr.Manifest, RetentionClass: options.RetentionClass, RetainUntil: options.RetainUntil, AuditEventType: "postgres.export.schema"}); err != nil {
		return nil, err
	}
	return &SchemaExportResult{Manifest: wr.Manifest, SharedDependencies: names, ByteLength: info.Size()}, nil
}

func randomHexBytes(n int) string {
	buf := make([]byte, n)
	_, _ = rand.Read(buf)
	return hex.EncodeToString(buf)
}

type dependencyShellClass string

const (
	dependencyShellType     dependencyShellClass = "type"
	dependencyShellSequence dependencyShellClass = "sequence"
	dependencyShellFunction dependencyShellClass = "function"
	dependencyShellTable    dependencyShellClass = "table"
)

type dependencyShellObject struct {
	class  dependencyShellClass
	kind   string
	schema string
	name   string
	owner  string
}

func pgStringNameList(nodes []*pgquery.Node) ([]string, bool) {
	out := make([]string, 0, len(nodes))
	for _, node := range nodes {
		if node == nil || node.GetString_() == nil {
			return nil, false
		}
		out = append(out, node.GetString_().GetSval())
	}
	return out, true
}

func dependencyNameMatches(names []string, object dependencyShellObject) bool {
	return len(names) == 2 && names[0] == object.schema && names[1] == object.name
}

func dependencyRangeMatches(rv *pgquery.RangeVar, object dependencyShellObject) bool {
	return rv != nil && rv.GetCatalogname() == "" && rv.GetSchemaname() == object.schema && rv.GetRelname() == object.name
}

func allowedShellConstraint(constraint *pgquery.Constraint) bool {
	if constraint == nil {
		return false
	}
	switch constraint.GetContype() {
	case pgquery.ConstrType_CONSTR_NULL, pgquery.ConstrType_CONSTR_NOTNULL, pgquery.ConstrType_CONSTR_DEFAULT,
		pgquery.ConstrType_CONSTR_IDENTITY, pgquery.ConstrType_CONSTR_GENERATED, pgquery.ConstrType_CONSTR_CHECK,
		pgquery.ConstrType_CONSTR_PRIMARY, pgquery.ConstrType_CONSTR_UNIQUE, pgquery.ConstrType_CONSTR_ATTR_DEFERRABLE,
		pgquery.ConstrType_CONSTR_ATTR_NOT_DEFERRABLE, pgquery.ConstrType_CONSTR_ATTR_DEFERRED, pgquery.ConstrType_CONSTR_ATTR_IMMEDIATE:
		return true
	default:
		return false
	}
}

func validateShellConstraints(nodes []*pgquery.Node) error {
	for _, node := range nodes {
		if node == nil {
			return fmt.Errorf("malformed constraint node")
		}
		if constraint := node.GetConstraint(); constraint != nil {
			if !allowedShellConstraint(constraint) {
				return fmt.Errorf("constraint type %s is outside the shared-dependency shell allowlist", constraint.GetContype().String())
			}
			continue
		}
		if column := node.GetColumnDef(); column != nil {
			if err := validateShellConstraints(column.GetConstraints()); err != nil {
				return err
			}
			continue
		}
		return fmt.Errorf("table element is outside the shared-dependency shell allowlist")
	}
	return nil
}

func validateCreateTableShell(stmt *pgquery.CreateStmt, object dependencyShellObject) error {
	if object.class != dependencyShellTable || !dependencyRangeMatches(stmt.GetRelation(), object) {
		return fmt.Errorf("CREATE TABLE does not identify the authenticated shared reference table")
	}
	relation := stmt.GetRelation()
	if relation.GetRelpersistence() != "p" || stmt.GetOncommit() != pgquery.OnCommitAction_ONCOMMIT_NOOP || len(stmt.GetInhRelations()) != 0 || stmt.GetPartbound() != nil || stmt.GetPartspec() != nil || stmt.GetOfTypename() != nil || len(stmt.GetOptions()) != 0 || stmt.GetTablespacename() != "" || stmt.GetAccessMethod() != "" {
		return fmt.Errorf("CREATE TABLE uses persistence, partitioning, inheritance, or storage options outside the shell allowlist")
	}
	if len(stmt.GetTableElts()) == 0 {
		return fmt.Errorf("CREATE TABLE shell has no column evidence")
	}
	if err := validateShellConstraints(stmt.GetTableElts()); err != nil {
		return err
	}
	return validateShellConstraints(stmt.GetConstraints())
}

func validateAlterTableShell(stmt *pgquery.AlterTableStmt, object dependencyShellObject) error {
	if object.class != dependencyShellTable && object.class != dependencyShellSequence {
		return fmt.Errorf("ALTER TABLE appears in a non-table/non-sequence dependency definition")
	}
	if !dependencyRangeMatches(stmt.GetRelation(), object) {
		return fmt.Errorf("ALTER TABLE does not identify the authenticated dependency object")
	}
	if object.class == dependencyShellTable && stmt.GetObjtype() != pgquery.ObjectType_OBJECT_TABLE {
		return fmt.Errorf("ALTER TABLE object type is not a table")
	}
	if object.class == dependencyShellSequence && stmt.GetObjtype() != pgquery.ObjectType_OBJECT_SEQUENCE {
		return fmt.Errorf("ALTER SEQUENCE object type is not a sequence")
	}
	if len(stmt.GetCmds()) == 0 {
		return fmt.Errorf("ALTER TABLE has no commands")
	}
	for _, node := range stmt.GetCmds() {
		cmd := node.GetAlterTableCmd()
		if cmd == nil {
			return fmt.Errorf("ALTER TABLE contains a non-table command")
		}
		switch cmd.GetSubtype() {
		case pgquery.AlterTableType_AT_AddConstraint:
			constraint := cmd.GetDef().GetConstraint()
			if constraint == nil || !allowedShellConstraint(constraint) || (object.class == dependencyShellTable && constraint.GetContype() != pgquery.ConstrType_CONSTR_PRIMARY && constraint.GetContype() != pgquery.ConstrType_CONSTR_UNIQUE) {
				return fmt.Errorf("ALTER TABLE ADD CONSTRAINT is outside the shell allowlist")
			}
		case pgquery.AlterTableType_AT_ChangeOwner:
			if cmd.GetNewowner() == nil || cmd.GetNewowner().GetRolename() == "" {
				return fmt.Errorf("ALTER TABLE owner command lacks a role")
			}
			if object.owner != "" && cmd.GetNewowner().GetRolename() != object.owner {
				return fmt.Errorf("ALTER TABLE owner does not match authenticated ownership evidence")
			}
		default:
			return fmt.Errorf("ALTER TABLE command %s is outside the shell allowlist", cmd.GetSubtype().String())
		}
	}
	return nil
}

func validateAlterOwnerShell(stmt *pgquery.AlterOwnerStmt, object dependencyShellObject) error {
	if stmt.GetNewowner() == nil || stmt.GetNewowner().GetRolename() == "" {
		return fmt.Errorf("ALTER OWNER lacks a role")
	}
	if object.owner != "" && stmt.GetNewowner().GetRolename() != object.owner {
		return fmt.Errorf("ALTER OWNER role does not match authenticated ownership evidence")
	}
	switch stmt.GetObjectType() {
	case pgquery.ObjectType_OBJECT_TYPE:
		if object.class != dependencyShellType {
			return fmt.Errorf("ALTER TYPE OWNER appears in a non-type dependency definition")
		}
		list := stmt.GetObject().GetList()
		if list == nil {
			return fmt.Errorf("ALTER TYPE OWNER object is malformed")
		}
		names, ok := pgStringNameList(list.GetItems())
		if !ok || !dependencyNameMatches(names, object) {
			return fmt.Errorf("ALTER TYPE OWNER does not identify the authenticated type")
		}
	case pgquery.ObjectType_OBJECT_FUNCTION, pgquery.ObjectType_OBJECT_PROCEDURE, pgquery.ObjectType_OBJECT_ROUTINE:
		if object.class != dependencyShellFunction {
			return fmt.Errorf("ALTER ROUTINE OWNER appears in a non-function dependency definition")
		}
		withArgs := stmt.GetObject().GetObjectWithArgs()
		if withArgs == nil {
			return fmt.Errorf("ALTER ROUTINE OWNER object is malformed")
		}
		names, ok := pgStringNameList(withArgs.GetObjname())
		if !ok || !dependencyNameMatches(names, object) {
			return fmt.Errorf("ALTER ROUTINE OWNER does not identify the authenticated function")
		}
	default:
		return fmt.Errorf("ALTER OWNER object type %s is outside the shell allowlist", stmt.GetObjectType().String())
	}
	return nil
}

func pgStringLiteral(node *pgquery.Node) (string, bool) {
	if node == nil || node.GetString_() == nil {
		return "", false
	}
	return node.GetString_().GetSval(), true
}

func validateCreateFunctionShell(stmt *pgquery.CreateFunctionStmt, object dependencyShellObject) error {
	names, ok := pgStringNameList(stmt.GetFuncname())
	if !ok || object.class != dependencyShellFunction || !dependencyNameMatches(names, object) {
		return fmt.Errorf("CREATE FUNCTION does not identify the authenticated function dependency")
	}
	language := ""
	for _, optionNode := range stmt.GetOptions() {
		option := optionNode.GetDefElem()
		if option == nil {
			return fmt.Errorf("CREATE FUNCTION contains a malformed option")
		}
		switch strings.ToLower(option.GetDefname()) {
		case "language":
			value, ok := pgStringLiteral(option.GetArg())
			if !ok {
				return fmt.Errorf("CREATE FUNCTION language is malformed")
			}
			language = strings.ToLower(value)
		case "set":
			set := option.GetArg().GetVariableSetStmt()
			if set == nil || (set.GetKind() != pgquery.VariableSetKind_VAR_SET_VALUE && set.GetKind() != pgquery.VariableSetKind_VAR_SET_DEFAULT) || set.GetName() == "" {
				return fmt.Errorf("CREATE FUNCTION configuration uses a non-value or malformed SET clause")
			}
		case "as":
			list := option.GetArg().GetList()
			if list == nil || len(list.GetItems()) == 0 {
				return fmt.Errorf("CREATE FUNCTION body option is malformed")
			}
		}
	}
	// The scratch database is a superuser-controlled transformation boundary.
	// Native/internal and untrusted procedural languages are therefore outside
	// the portable dependency-shell profile even though CREATE FUNCTION itself is DDL.
	if language != "sql" && language != "plpgsql" {
		return fmt.Errorf("CREATE FUNCTION language %q is outside the portable shell allowlist", language)
	}
	return nil
}

// validateDependencyDefinitionSQL parses dependency-carried SQL with the real
// PostgreSQL grammar and admits only the narrow DDL shell shapes produced from
// catalog evidence. In particular SELECT/DML, DROP/GRANT/transaction control,
// arbitrary CREATE statements, foreign keys, and object identities other than
// the authenticated dependency are rejected before scratch execution.
func validateDependencyDefinitionSQL(definition string, object dependencyShellObject) error {
	if strings.TrimSpace(definition) == "" {
		return fmt.Errorf("dependency definition SQL is empty")
	}
	if len(definition) > 4*1024*1024 {
		return fmt.Errorf("dependency definition SQL exceeds the 4 MiB shell limit")
	}
	tree, err := pgquery.Parse(definition)
	if err != nil {
		return fmt.Errorf("dependency definition SQL does not parse: %w", err)
	}
	if len(tree.GetStmts()) == 0 {
		return fmt.Errorf("dependency definition SQL contains no statements")
	}
	creates := 0
	for _, raw := range tree.GetStmts() {
		stmt := raw.GetStmt()
		if stmt == nil {
			return fmt.Errorf("dependency definition SQL contains a malformed statement")
		}
		switch node := stmt.GetNode().(type) {
		case *pgquery.Node_CompositeTypeStmt:
			if object.class != dependencyShellType || object.kind != "c" || !dependencyRangeMatches(node.CompositeTypeStmt.GetTypevar(), object) {
				return fmt.Errorf("composite type statement does not match the authenticated type dependency")
			}
			creates++
		case *pgquery.Node_CreateEnumStmt:
			names, ok := pgStringNameList(node.CreateEnumStmt.GetTypeName())
			if object.class != dependencyShellType || object.kind != "e" || !ok || !dependencyNameMatches(names, object) || len(node.CreateEnumStmt.GetVals()) == 0 {
				return fmt.Errorf("enum type statement does not match the authenticated type dependency")
			}
			creates++
		case *pgquery.Node_CreateDomainStmt:
			names, ok := pgStringNameList(node.CreateDomainStmt.GetDomainname())
			if object.class != dependencyShellType || object.kind != "d" || !ok || !dependencyNameMatches(names, object) {
				return fmt.Errorf("domain statement does not match the authenticated type dependency")
			}
			if err := validateShellConstraints(node.CreateDomainStmt.GetConstraints()); err != nil {
				return err
			}
			creates++
		case *pgquery.Node_CreateSeqStmt:
			if object.class != dependencyShellSequence || !dependencyRangeMatches(node.CreateSeqStmt.GetSequence(), object) || node.CreateSeqStmt.GetSequence().GetRelpersistence() != "p" {
				return fmt.Errorf("sequence statement does not match the authenticated sequence dependency")
			}
			creates++
		case *pgquery.Node_CreateStmt:
			if err := validateCreateTableShell(node.CreateStmt, object); err != nil {
				return err
			}
			creates++
		case *pgquery.Node_AlterTableStmt:
			if err := validateAlterTableShell(node.AlterTableStmt, object); err != nil {
				return err
			}
		case *pgquery.Node_AlterOwnerStmt:
			if err := validateAlterOwnerShell(node.AlterOwnerStmt, object); err != nil {
				return err
			}
		case *pgquery.Node_CreateFunctionStmt:
			if err := validateCreateFunctionShell(node.CreateFunctionStmt, object); err != nil {
				return err
			}
			creates++
		default:
			return fmt.Errorf("dependency definition statement type %T is outside the DDL shell allowlist", node)
		}
	}
	if creates != 1 {
		return fmt.Errorf("dependency definition SQL must contain exactly one matching CREATE statement")
	}
	return nil
}

func dependencyDefinitionObject(object core.JSONObject, class dependencyShellClass) (dependencyShellObject, error) {
	out := dependencyShellObject{class: class}
	out.schema, _ = object["schema"].(string)
	out.name, _ = object["name"].(string)
	out.owner, _ = object["owner"].(string)
	out.kind, _ = object["kind"].(string)
	if out.schema == "" || out.name == "" {
		return out, fmt.Errorf("dependency evidence lacks schema/name identity")
	}
	definition, hasDefinition := object["definition"].(string)
	contained, _ := object["contained_in_schema"].(bool)
	if !hasDefinition {
		if contained {
			// Schema-local objects are restored by the authenticated pg_dump archive itself;
			// they do not need portable shell SQL in cross-language evidence.
			return out, nil
		}
		return out, fmt.Errorf("shared dependency evidence lacks shell definition SQL")
	}
	if err := validateDependencyDefinitionSQL(definition, out); err != nil {
		return out, err
	}
	return out, nil
}

func validateSchemaDependencyDefinitions(deps *schemaDependencyFile) error {
	for _, object := range deps.Types {
		if _, err := dependencyDefinitionObject(object, dependencyShellType); err != nil {
			return err
		}
	}
	for _, object := range deps.Sequences {
		if _, err := dependencyDefinitionObject(object, dependencyShellSequence); err != nil {
			return err
		}
	}
	for _, object := range deps.Functions {
		if _, err := dependencyDefinitionObject(object, dependencyShellFunction); err != nil {
			return err
		}
	}
	for _, object := range deps.SharedReferenceTables {
		if _, err := dependencyDefinitionObject(object, dependencyShellTable); err != nil {
			return err
		}
	}
	return nil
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
	for _, collection := range [][]core.JSONObject{deps.Types, deps.Sequences, deps.Functions, deps.SharedReferenceTables} {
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

func sqlSpaceByte(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == '\v' || b == '\f'
}

func nextSQLNonSpace(input string, pos int) int {
	for pos < len(input) && sqlSpaceByte(input[pos]) {
		pos++
	}
	return pos
}

func sqlIdentifierByte(b byte) bool {
	return b == '_' || b == '$' || (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b >= 0x80
}

func dollarQuoteTagAt(input string, pos int) string {
	if pos >= len(input) || input[pos] != '$' {
		return ""
	}
	end := pos + 1
	for end < len(input) && input[end] != '$' {
		b := input[end]
		if !(b == '_' || (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9')) {
			return ""
		}
		end++
	}
	if end >= len(input) || end == pos+1 && end < len(input) && input[end] != '$' {
		return ""
	}
	if end == pos+1 {
		return "$$"
	}
	if end < len(input) && input[end] == '$' {
		return input[pos : end+1]
	}
	return ""
}

// transformSQLSchemaReferences rewrites qualified references to a simple
// schema identifier while skipping strings, quoted literals, comments, and
// dollar-quoted bodies. It is used only for evidence comparison; execution
// never consumes the rewritten text. The boolean reports whether a qualified
// reference was present, which lets restoration fail closed instead of
// activating a function whose body/configuration still names the source schema.
func transformSQLSchemaReferences(input, from, to string) (string, bool) {
	if from == "" {
		return input, false
	}
	var out strings.Builder
	out.Grow(len(input))
	found := false
	for i := 0; i < len(input); {
		if strings.HasPrefix(input[i:], "--") {
			end := strings.IndexByte(input[i:], '\n')
			if end < 0 {
				out.WriteString(input[i:])
				break
			}
			out.WriteString(input[i : i+end+1])
			i += end + 1
			continue
		}
		if strings.HasPrefix(input[i:], "/*") {
			depth := 1
			j := i + 2
			for j < len(input) && depth > 0 {
				if strings.HasPrefix(input[j:], "/*") {
					depth++
					j += 2
				} else if strings.HasPrefix(input[j:], "*/") {
					depth--
					j += 2
				} else {
					j++
				}
			}
			out.WriteString(input[i:min(j, len(input))])
			i = min(j, len(input))
			continue
		}
		if input[i] == '\'' {
			j := i + 1
			for j < len(input) {
				if input[j] == '\'' {
					if j+1 < len(input) && input[j+1] == '\'' {
						j += 2
						continue
					}
					j++
					break
				}
				j++
			}
			out.WriteString(input[i:min(j, len(input))])
			i = min(j, len(input))
			continue
		}
		if tag := dollarQuoteTagAt(input, i); tag != "" {
			close := strings.Index(input[i+len(tag):], tag)
			end := len(input)
			if close >= 0 {
				end = i + len(tag) + close + len(tag)
			}
			out.WriteString(input[i:end])
			i = end
			continue
		}
		if input[i] == '"' {
			j := i + 1
			var ident strings.Builder
			for j < len(input) {
				if input[j] == '"' {
					if j+1 < len(input) && input[j+1] == '"' {
						ident.WriteByte('"')
						j += 2
						continue
					}
					break
				}
				ident.WriteByte(input[j])
				j++
			}
			end := min(j+1, len(input))
			next := nextSQLNonSpace(input, end)
			if ident.String() == from && next < len(input) && input[next] == '.' {
				out.WriteString(to)
				found = true
			} else {
				out.WriteString(input[i:end])
			}
			i = end
			continue
		}
		if sqlIdentifierByte(input[i]) && (input[i] == '_' || (input[i] >= 'a' && input[i] <= 'z') || (input[i] >= 'A' && input[i] <= 'Z') || input[i] >= 0x80) {
			j := i + 1
			for j < len(input) && sqlIdentifierByte(input[j]) {
				j++
			}
			token := input[i:j]
			next := nextSQLNonSpace(input, j)
			if strings.EqualFold(token, from) && next < len(input) && input[next] == '.' {
				out.WriteString(to)
				found = true
			} else {
				out.WriteString(token)
			}
			i = j
			continue
		}
		out.WriteByte(input[i])
		i++
	}
	return out.String(), found
}

func normalizeSQLSchemaReferences(input, from, to string) string {
	normalized, _ := transformSQLSchemaReferences(input, from, to)
	return normalized
}

func sqlTextReferencesSchema(input, schema string) bool {
	_, found := transformSQLSchemaReferences(input, schema, schema+"__renamed")
	return found
}

func normalizeFunctionConfigEntry(entry, from, to string) (string, bool) {
	key, value, ok := strings.Cut(entry, "=")
	if !ok {
		return entry, false
	}
	if strings.EqualFold(strings.TrimSpace(key), "search_path") {
		parts := strings.Split(value, ",")
		found := false
		for i, part := range parts {
			trimmed := strings.TrimSpace(part)
			unquoted := trimmed
			if len(unquoted) >= 2 && unquoted[0] == '"' && unquoted[len(unquoted)-1] == '"' {
				unquoted = strings.ReplaceAll(unquoted[1:len(unquoted)-1], `""`, `"`)
			}
			if unquoted == from {
				parts[i] = strings.Repeat(" ", len(trimmed)-len(strings.TrimLeft(trimmed, " \t\r\n"))) + to
				found = true
			}
		}
		if found {
			return key + "=" + strings.Join(parts, ","), true
		}
		return entry, false
	}
	if strings.TrimSpace(value) == from {
		return key + "=" + to, true
	}
	normalized, found := transformSQLSchemaReferences(value, from, to)
	if found {
		return key + "=" + normalized, true
	}
	return entry, false
}

func normalizeFunctionConfigEntries(entries []string, from, to string) ([]string, bool) {
	out := make([]string, len(entries))
	foundAny := false
	for i, entry := range entries {
		normalized, found := normalizeFunctionConfigEntry(entry, from, to)
		out[i] = normalized
		foundAny = foundAny || found
	}
	return out, foundAny
}

func equalStringSlices(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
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
		schema, _ := extension["schema"].(string)
		if err := control.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace WHERE e.extname=$1 AND e.extversion=$2 AND n.nspname=$3)`, name, version, schema).Scan(&found); err != nil {
			return nil, classifyPGError(op, err)
		}
		if !found {
			return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "required extension dependency is missing or has an incompatible version", false)
		}
	}
	validateObjectSchema := func(object core.JSONObject) string {
		contained, _ := object["contained_in_schema"].(bool)
		if contained {
			return stagingSchema
		}
		schema, _ := object["schema"].(string)
		return schema
	}
	for _, object := range deps.Types {
		schema := validateObjectSchema(object)
		name, _ := object["name"].(string)
		kind, _ := object["kind"].(string)
		owner, _ := object["owner"].(string)
		var actualKind, actualOwner string
		if err := control.QueryRow(ctx, `SELECT t.typtype,pg_get_userbyid(t.typowner) FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace WHERE n.nspname=$1 AND t.typname=$2`, schema, name).Scan(&actualKind, &actualOwner); err != nil {
			return nil, classifyPGError(op, err)
		}
		if actualKind != kind || actualOwner != owner {
			return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "staged type dependency fidelity does not match export evidence", false).WithDetails(core.JSONObject{"schema": schema, "type": name, "expectedOwner": owner, "actualOwner": actualOwner, "expectedKind": kind, "actualKind": actualKind})
		}
		if kind == "e" {
			expectedLabels, _ := object["enumLabels"].([]any)
			actualRows, err := control.Query(ctx, `SELECT e.enumlabel FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace JOIN pg_enum e ON e.enumtypid=t.oid WHERE n.nspname=$1 AND t.typname=$2 ORDER BY e.enumsortorder`, schema, name)
			if err != nil {
				return nil, classifyPGError(op, err)
			}
			actualLabels := []string{}
			for actualRows.Next() {
				var label string
				if err := actualRows.Scan(&label); err != nil {
					actualRows.Close()
					return nil, err
				}
				actualLabels = append(actualLabels, label)
			}
			actualRows.Close()
			if len(actualLabels) != len(expectedLabels) {
				return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "staged enum label count does not match export evidence", false)
			}
			for i, label := range expectedLabels {
				text, _ := label.(string)
				if i >= len(actualLabels) || actualLabels[i] != text {
					return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "staged enum labels do not match export evidence", false)
				}
			}
		}
	}
	for _, object := range deps.Sequences {
		schema := validateObjectSchema(object)
		name, _ := object["name"].(string)
		owner, _ := object["owner"].(string)
		var actualOwner, dataType string
		var start, minValue, maxValue, increment, cache int64
		var cycle bool
		if err := control.QueryRow(ctx, `SELECT pg_get_userbyid(c.relowner),s.data_type::text,s.start_value,s.min_value,s.max_value,s.increment_by,s.cache_size,s.cycle FROM pg_sequences s JOIN pg_namespace n ON n.nspname=s.schemaname JOIN pg_class c ON c.relnamespace=n.oid AND c.relname=s.sequencename AND c.relkind='S' WHERE s.schemaname=$1 AND s.sequencename=$2`, schema, name).Scan(&actualOwner, &dataType, &start, &minValue, &maxValue, &increment, &cache, &cycle); err != nil {
			return nil, classifyPGError(op, err)
		}
		if actualOwner != owner || dataType != object["data_type"] || !evidenceInt64Equal(object["start_value"], start) || !evidenceInt64Equal(object["min_value"], minValue) || !evidenceInt64Equal(object["max_value"], maxValue) || !evidenceInt64Equal(object["increment"], increment) || !evidenceInt64Equal(object["cache_size"], cache) || cycle != object["cycle"] {
			return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "staged sequence dependency fidelity does not match export evidence", false)
		}
	}
	for _, object := range deps.SharedReferenceTables {
		schema, _ := object["schema"].(string)
		name, _ := object["name"].(string)
		owner, _ := object["owner"].(string)
		var actualOwner string
		if err := control.QueryRow(ctx, `SELECT pg_get_userbyid(c.relowner) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relname=$2 AND c.relkind IN ('r','p')`, schema, name).Scan(&actualOwner); err != nil {
			return nil, classifyPGError(op, err)
		}
		if actualOwner != owner {
			return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "shared reference table ownership does not match export evidence", false)
		}
	}
	for _, function := range deps.Functions {
		schema := validateObjectSchema(function)
		name, _ := function["name"].(string)
		args, _ := function["identity_arguments"].(string)
		owner, _ := function["owner"].(string)
		language, _ := function["language"].(string)
		volatility, _ := function["volatility"].(string)
		securityDefiner, _ := function["security_definer"].(bool)
		functionKind, _ := function["function_kind"].(string)
		expectedBody, _ := function["body"].(string)
		expectedConfig, configOK := evidenceStringSlice(function["config"])
		expectedDefinition, _ := function["definition"].(string)
		if !configOK {
			return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "function dependency configuration evidence is malformed", false)
		}
		var actualOwner, actualLanguage, actualVolatility, actualArgs, actualKind, actualBody, actualDefinition string
		var actualSecurityDefiner bool
		var actualConfig []string
		if err := control.QueryRow(ctx, `SELECT pg_get_userbyid(p.proowner),l.lanname,p.provolatile,pg_get_function_identity_arguments(p.oid),p.prosecdef,p.prokind::text,p.prosrc,coalesce(p.proconfig,'{}'::text[]),pg_get_functiondef(p.oid) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace JOIN pg_language l ON l.oid=p.prolang WHERE n.nspname=$1 AND p.proname=$2 AND pg_get_function_identity_arguments(p.oid)=$3`, schema, name, args).Scan(&actualOwner, &actualLanguage, &actualVolatility, &actualArgs, &actualSecurityDefiner, &actualKind, &actualBody, &actualConfig, &actualDefinition); err != nil {
			return nil, classifyPGError(op, err)
		}
		if actualOwner != owner || actualLanguage != language || actualVolatility != volatility || actualArgs != args || actualSecurityDefiner != securityDefiner || actualKind != functionKind {
			return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "function dependency fidelity does not match export evidence", false)
		}
		normalizedExpectedDefinition := normalizeSQLSchemaReferences(expectedDefinition, deps.Schema, stagingSchema)
		normalizedActualDefinition := normalizeSQLSchemaReferences(actualDefinition, deps.Schema, stagingSchema)
		normalizedExpectedBody := normalizeSQLSchemaReferences(expectedBody, deps.Schema, stagingSchema)
		normalizedActualBody := normalizeSQLSchemaReferences(actualBody, deps.Schema, stagingSchema)
		normalizedExpectedConfig, _ := normalizeFunctionConfigEntries(expectedConfig, deps.Schema, stagingSchema)
		normalizedActualConfig, _ := normalizeFunctionConfigEntries(actualConfig, deps.Schema, stagingSchema)
		if sqlTextReferencesSchema(actualBody, deps.Schema) {
			return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "staged function body still references the source schema and cannot be safely activated", false)
		}
		configReferencesSource := false
		for _, entry := range actualConfig {
			_, references := normalizeFunctionConfigEntry(entry, deps.Schema, stagingSchema)
			configReferencesSource = configReferencesSource || references
		}
		if configReferencesSource {
			return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "staged function configuration still references the source schema and cannot be safely activated", false)
		}
		if normalizedExpectedDefinition != normalizedActualDefinition || normalizedExpectedBody != normalizedActualBody || !equalStringSlices(normalizedExpectedConfig, normalizedActualConfig) {
			return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "function body or configuration does not match normalized export evidence", false)
		}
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

// SchemaRestoreOptions controls authenticated SCHEMA artifact staging. Key
// material is optional for plaintext artifacts and mandatory for encrypted ones.
type SchemaRestoreOptions struct {
	StagingSchema   string
	KeyProvider     core.KeyProvider
	DataKey         []byte
	TempDir         string
	MaxPayloadBytes int64
}

func evidenceStringSlice(value any) ([]string, bool) {
	switch typed := value.(type) {
	case []string:
		out := append([]string(nil), typed...)
		return out, true
	case []any:
		out := make([]string, 0, len(typed))
		for _, item := range typed {
			text, ok := item.(string)
			if !ok {
				return nil, false
			}
			out = append(out, text)
		}
		return out, true
	default:
		return nil, false
	}
}

func evidenceInt64(value any) (int64, bool) {
	switch typed := value.(type) {
	case int64:
		return typed, true
	case int:
		return int64(typed), true
	case float64:
		if typed == float64(int64(typed)) {
			return int64(typed), true
		}
	case string:
		parsed, err := strconv.ParseInt(typed, 10, 64)
		if err == nil {
			return parsed, true
		}
	}
	return 0, false
}

func evidenceInt64Equal(value any, want int64) bool {
	got, ok := evidenceInt64(value)
	return ok && got == want
}

func validateSchemaDependencyFile(deps *schemaDependencyFile, sourceSchema string, tenantKey core.TenantKey) error {
	op := "postgres.schema-restore.dependencies"
	if deps.Format != "postgres-shared-dependencies/v1" || deps.FormatVersion != 1 || deps.Schema != sourceSchema || deps.SchemaName != sourceSchema || deps.TenantKey != tenantKey {
		return core.NewError(core.ErrorCodeArtifactCorrupt, op, "shared dependency manifest does not match the authenticated schema dump", false)
	}
	if deps.Dependencies == nil || deps.Extensions == nil || deps.Types == nil || deps.Functions == nil || deps.Sequences == nil || deps.SharedReferenceTables == nil || deps.Tables == nil || deps.Ownership == nil || deps.Grants == nil {
		return core.NewError(core.ErrorCodeArtifactCorrupt, op, "shared dependency manifest is missing required fidelity evidence", false)
	}
	if toolMajorVersion(deps.PgDumpVersion) != 18 || toolMajorVersion(deps.PgRestoreVersion) != 18 {
		return core.NewError(core.ErrorCodeArtifactFormatUnsupported, op, "shared dependency manifest lacks pinned PostgreSQL 18 tool evidence", false)
	}
	for _, table := range deps.Tables {
		if table.Schema != sourceSchema || table.Table == "" || table.RowCount < 0 {
			return core.NewError(core.ErrorCodeArtifactCorrupt, op, "shared dependency table evidence is malformed", false)
		}
	}
	for _, extension := range deps.Extensions {
		name, _ := extension["name"].(string)
		schema, _ := extension["schema"].(string)
		version, _ := extension["version"].(string)
		if name == "" || schema == "" || version == "" {
			return core.NewError(core.ErrorCodeArtifactCorrupt, op, "extension dependency evidence lacks schema, name, or version", false)
		}
		if schema == sourceSchema {
			return core.NewError(core.ErrorCodeArtifactFormatUnsupported, op, "extensions installed inside the tenant schema cannot be staged as shared dependencies", false)
		}
	}
	for _, object := range deps.Types {
		kind, _ := object["kind"].(string)
		if kind == "e" {
			labels, ok := evidenceStringSlice(object["enumLabels"])
			if !ok || len(labels) == 0 {
				return core.NewError(core.ErrorCodeArtifactCorrupt, op, "enum dependency evidence lacks camelCase enumLabels", false)
			}
		}
	}
	for _, object := range deps.Functions {
		if _, ok := object["body"].(string); !ok {
			return core.NewError(core.ErrorCodeArtifactCorrupt, op, "function dependency evidence lacks a complete body", false)
		}
		if _, ok := evidenceStringSlice(object["config"]); !ok {
			return core.NewError(core.ErrorCodeArtifactCorrupt, op, "function dependency evidence lacks complete configuration", false)
		}
	}
	if err := validateSchemaDependencyDefinitions(deps); err != nil {
		return core.WrapError(core.ErrorCodeArtifactCorrupt, op, "dependency definition SQL is outside the validated DDL shell allowlist", false, err)
	}
	return nil
}

func createSchemaTransformDatabase(ctx context.Context, adminURL string) (string, string, func(), error) {
	database := "tdb_stage_db_" + randomHexBytes(12)
	quoted, err := QuoteIdentifier(database)
	if err != nil {
		return "", "", nil, err
	}
	admin, err := pgx.Connect(ctx, adminURL)
	if err != nil {
		return "", "", nil, classifyPGError("postgres.schema-restore.scratch", err)
	}
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+quoted); err != nil {
		_ = admin.Close(context.Background())
		return "", "", nil, classifyPGError("postgres.schema-restore.scratch", err)
	}
	if err := admin.Close(context.Background()); err != nil {
		return "", "", nil, err
	}
	scratchURL, err := replaceDatabaseInURL(adminURL, database)
	if err != nil {
		return "", "", nil, err
	}
	cleanup := func() {
		ctx2, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		conn, err := pgx.Connect(ctx2, adminURL)
		if err != nil {
			return
		}
		defer conn.Close(context.Background())
		_, _ = conn.Exec(ctx2, "DROP DATABASE IF EXISTS "+quoted)
	}
	return database, scratchURL, cleanup, nil
}

// RestoreSchemaDumpToStagingWithOptions restores through pg_restore without
// textual SQL rewriting and without binary archive byte substitution. The
// immutable artifact is restored unchanged into a newly created, disposable
// tdb_stage_db_<hex> database; the schema is renamed there with structured DDL;
// pg_dump then produces a new schema-native custom archive for the unique
// staging schema. Only that pg_dump-generated archive is restored into the
// target database, where catalog/grant/dependency/row-count fidelity is checked
// before the staging schema is exposed to the caller's atomic rename boundary.
func (cp *ControlPlane) RestoreSchemaDumpToStagingWithOptions(ctx context.Context, src io.Reader, options SchemaRestoreOptions) ([]string, error) {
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
	pgDumpPath, _, err := resolvePostgres18Tool(ctx, "pg_dump", "pg_dump")
	if err != nil {
		return nil, err
	}
	tempRoot := options.TempDir
	if tempRoot == "" {
		tempRoot = os.TempDir()
	}
	work, err := os.MkdirTemp(tempRoot, "tenantdb-pg-schema-restore-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(work)
	tarPath := filepath.Join(work, "payload.tar")
	out, err := os.OpenFile(tarPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	readResult, readErr := core.ReadEnvelope(ctx, src, out, core.EnvelopeReadOptions{KeyProvider: options.KeyProvider, DataKey: options.DataKey, MaxPayloadBytes: options.MaxPayloadBytes})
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
	if err := cp.AssertRestoreNotSuppressed(ctx, *readResult.Manifest.TenantKey); err != nil {
		return nil, err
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
	var deps schemaDependencyFile
	if err := json.Unmarshal(depBytes, &deps); err != nil {
		return nil, core.WrapError(core.ErrorCodeArtifactCorrupt, op, "shared dependency manifest is malformed", false, err)
	}
	sourceSchema := *readResult.Manifest.SchemaName
	if err := validateSchemaDependencyFile(&deps, sourceSchema, *readResult.Manifest.TenantKey); err != nil {
		return nil, err
	}
	dumpInfo, err := os.Stat(files["schema.dump"])
	if err != nil {
		return nil, err
	}
	if dumpInfo.Size() < 5 {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "schema.dump is truncated", false)
	}
	dumpFile, err := os.Open(files["schema.dump"])
	if err != nil {
		return nil, err
	}
	prefix := make([]byte, 5)
	if _, err := io.ReadFull(dumpFile, prefix); err != nil {
		_ = dumpFile.Close()
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "schema.dump archive header is truncated", false)
	}
	if err := dumpFile.Close(); err != nil {
		return nil, err
	}
	if string(prefix) != "PGDMP" {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "schema.dump is not a PostgreSQL custom-format archive", false)
	}
	stagingSchema := options.StagingSchema
	if stagingSchema == "" {
		stagingSchema = "tdb_stage_" + randomHexBytes(12)
	}
	if !regexp.MustCompile(`^tdb_stage_[0-9a-f]{16,32}$`).MatchString(stagingSchema) || len(stagingSchema) > 63 {
		return nil, fmt.Errorf("staging schema must be a unique non-tenant tdb_stage_<hex> identifier")
	}
	var exists bool
	if err := cp.cluster.control.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname=$1)`, stagingSchema).Scan(&exists); err != nil {
		return nil, classifyPGError(op, err)
	}
	if exists {
		return nil, core.NewError(core.ErrorCodeTenantStateConflict, op, "staging schema already exists", false)
	}
	targetURL := cp.cluster.config.AdminURL
	if targetURL == "" {
		return nil, core.NewError(core.ErrorCodeArtifactAccessDenied, op, "schema archive staging requires an operator connection because scratch-database transformation is mandatory", false)
	}
	_, scratchURL, cleanupScratch, err := createSchemaTransformDatabase(ctx, targetURL)
	if err != nil {
		return nil, err
	}
	defer cleanupScratch()
	scratch, err := pgx.Connect(ctx, scratchURL)
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	if err := installSharedDependencyShells(ctx, scratch, &deps, sourceSchema); err != nil {
		_ = scratch.Close(context.Background())
		return nil, core.WrapError(core.ErrorCodeRestoreFailed, op, "scratch shared dependency reconstruction failed", false, err)
	}
	if err := scratch.Close(context.Background()); err != nil {
		return nil, err
	}
	if err := pgCommand(ctx, pgRestorePath, scratchURL, "--exit-on-error", "--single-transaction", files["schema.dump"]); err != nil {
		return nil, core.WrapError(core.ErrorCodeRestoreFailed, op, "pg_restore scratch restoration of the immutable archive failed", false, err)
	}
	scratch, err = pgx.Connect(ctx, scratchURL)
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	var sourceExists bool
	if err := scratch.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname=$1)`, sourceSchema).Scan(&sourceExists); err != nil {
		_ = scratch.Close(context.Background())
		return nil, classifyPGError(op, err)
	}
	if !sourceExists {
		_ = scratch.Close(context.Background())
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "immutable archive did not restore its authenticated source schema in scratch", false)
	}
	quotedSource, _ := QuoteIdentifier(sourceSchema)
	quotedStaging, _ := QuoteIdentifier(stagingSchema)
	if _, err := scratch.Exec(ctx, "ALTER SCHEMA "+quotedSource+" RENAME TO "+quotedStaging); err != nil {
		_ = scratch.Close(context.Background())
		return nil, core.WrapError(core.ErrorCodeRestoreFailed, op, "structured scratch schema rename failed", false, classifyPGError(op, err))
	}
	if err := scratch.Close(context.Background()); err != nil {
		return nil, err
	}
	stagedDumpPath := filepath.Join(work, "schema-staged.dump")
	if err := pgCommand(ctx, pgDumpPath, scratchURL, "--format=custom", "--schema="+stagingSchema, "--file="+stagedDumpPath); err != nil {
		return nil, core.WrapError(core.ErrorCodeRestoreFailed, op, "pg_dump scratch staging transformation failed", false, err)
	}
	stagedInfo, err := os.Stat(stagedDumpPath)
	if err != nil || stagedInfo.Size() == 0 {
		return nil, core.NewError(core.ErrorCodeRestoreFailed, op, "scratch pg_dump produced no staging archive bytes", false)
	}
	stagingComplete := false
	defer func() {
		if !stagingComplete {
			ctx2, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, _ = cp.cluster.migrator.Exec(ctx2, "DROP SCHEMA IF EXISTS "+mustQuote(stagingSchema)+" CASCADE")
		}
	}()
	if err := pgCommand(ctx, pgRestorePath, targetURL, "--exit-on-error", "--single-transaction", stagedDumpPath); err != nil {
		return nil, core.WrapError(core.ErrorCodeRestoreFailed, op, "pg_restore target staging restoration failed", false, err)
	}
	objects, err := validateSchemaStaging(ctx, cp, &deps, stagingSchema)
	if err != nil {
		return nil, err
	}
	eventID, eventErr := core.NewUUIDv7()
	if eventErr == nil {
		_, _ = cp.cluster.control.Exec(ctx, `INSERT INTO tenantdb_control.control_audit_event(event_id,event_type,actor_ref,tenant_key,operation_id,artifact_id,outcome,created_at,privacy_class) VALUES($1,'postgres.restore.schema.staged','tenantdb_control',$2::uuid,$1,$3,'success',now(),'pseudonymous') ON CONFLICT(event_id) DO NOTHING`, eventID, string(*readResult.Manifest.TenantKey), string(readResult.Manifest.ArtifactId))
	}
	stagingComplete = true
	return objects, nil
}

// RestoreSchemaDumpToStaging is the plaintext-compatible wrapper retained for
// existing callers. New callers should use RestoreSchemaDumpToStagingWithOptions
// so encrypted artifacts and explicit temporary storage are represented.
func (cp *ControlPlane) RestoreSchemaDumpToStaging(ctx context.Context, src io.Reader, stagingSchema string) ([]string, error) {
	return cp.RestoreSchemaDumpToStagingWithOptions(ctx, src, SchemaRestoreOptions{StagingSchema: stagingSchema})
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
