import { execFile } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { access, mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { canonicalJson, canonicalJsonBytes, parseCanonicalJsonBytes, type JsonValue } from "../core/canonical-json.js";
import { createUuidV7, parseTenantKey, type TenantKey } from "../core/ids.js";
import type { KeyProvider } from "../core/ports.js";
import type { SharedDependencyEntry, TenantArtifactManifestHeader } from "../core/records.js";
import { base64UrlToBytes } from "../core/bytes.js";
import { canonicalTdba1HeaderJson, decodeTdba1Envelope, deserializeTdba1Header, encodeTdba1Envelope, TDBA1_MAGIC_BYTES, TDBA1_MAX_HEADER_BYTES, TDBA1_PREFIX_LENGTH, type Tdba1EncryptionMaterial } from "../core/tdba1.js";
import { buildTdbtar1Archive, validateTdbtar1Archive } from "../core/tdbtar1.js";
import { createPostgresJsPool, type PostgresLowLevelConnection } from "./driver.js";
import { assertPostgresRestoreNotSuppressed, emitPostgresControlAuditEvent, quiescePostgresTenant, recordPostgresLifecycleOperation, transitionPostgresTenantLifecycle } from "./control.js";
import { postgresError, postgresSchemaNameForTenantKey, quotePostgresIdentifier, quotePostgresQualifiedName, tenantLifecycleAdvisoryLockKey } from "./keys.js";
import type { PostgresConnectionConfig } from "./types.js";
import { parsePostgresAst, statementNodes } from "./sql-ast.js";

const execFileAsync = promisify(execFile);
const sha256 = (data: Uint8Array) => createHash("sha256").update(data).digest("hex");
const RESTORE_PUBLICATION_STATES = ["active", "suspended", "archived"] as const;
type RestorePublicationState = (typeof RESTORE_PUBLICATION_STATES)[number];

function pgEnv(config: PostgresConnectionConfig): NodeJS.ProcessEnv {
  const url = new URL(config.url);
  return { ...process.env, PGPASSWORD: decodeURIComponent(url.password) };
}

function pgArgs(config: PostgresConnectionConfig): string[] {
  const url = new URL(config.url);
  const args = ["--host", url.hostname, "--port", url.port || "5432", "--username", decodeURIComponent(url.username), "--dbname", decodeURIComponent(url.pathname.slice(1))];
  if (url.password.length === 0) throw postgresError("TENANT_UNAUTHORIZED", "postgres.schema-export.credentials", "PostgreSQL URL must carry a password supplied through PGPASSWORD, never argv");
  return args;
}

function configForDatabase(config: PostgresConnectionConfig, database: string, applicationName: string): PostgresConnectionConfig {
  const url = new URL(config.url);
  url.pathname = `/${database}`;
  return { ...config, url: url.toString(), applicationName, maxConnections: 1, purpose: "operator" };
}

async function executablePath(command: string): Promise<string | undefined> {
  if (command.includes(path.sep)) {
    try { await access(command); return command; } catch { return undefined; }
  }
  for (const directory of (process.env.PATH ?? "").split(path.delimiter)) {
    if (directory.length === 0) continue;
    const candidate = path.join(directory, command);
    try { await access(candidate); return candidate; } catch { /* keep searching PATH */ }
  }
  return undefined;
}

function toolMajor(version: string): number {
  return Number(/(\d+)/.exec(version)?.[1] ?? 0);
}

async function versionOfTool(toolPath: string): Promise<string> {
  return (await execFileAsync(toolPath, ["--version"], { env: { ...process.env } })).stdout.trim();
}

/** Resolve a PostgreSQL 18-compatible client binary. Bare PATH entries are not
 * trusted on development hosts where libpq and postgresql@18 are mixed. */
export async function resolvePostgresClientTool(command: "pg_dump" | "psql" | "pg_restore", explicitPath?: string): Promise<{ path: string; version: string }> {
  const candidates: string[] = [];
  const add = (candidate: string | undefined) => { if (candidate !== undefined && !candidates.includes(candidate)) candidates.push(candidate); };
  if (explicitPath !== undefined) {
    add(explicitPath);
  } else {
    add(await executablePath(command));
    const dumpPath = await executablePath("pg_dump");
    if (dumpPath !== undefined) {
      try { add(path.join(path.dirname(await realpath(dumpPath)), command)); } catch { /* no canonical pg_dump directory */ }
    }
    add(`/usr/local/opt/postgresql@18/bin/${command}`);
    add(`/opt/homebrew/opt/postgresql@18/bin/${command}`);
  }
  let first: { path: string; version: string } | undefined;
  for (const candidate of candidates) {
    try {
      const version = await versionOfTool(candidate);
      const resolved = { path: candidate, version };
      first ??= resolved;
      if (toolMajor(version) >= 18) return resolved;
    } catch { /* try the next candidate */ }
  }
  if (explicitPath !== undefined || first !== undefined) {
    if (first !== undefined) throw postgresError("ARTIFACT_FORMAT_UNSUPPORTED", "postgres.schema-tools.resolve", `${command} major version must be PostgreSQL 18-compatible (found ${first.version})`);
    throw postgresError("BACKUP_FAILED", "postgres.schema-tools.resolve", `${command} tooling is not executable`);
  }
  throw postgresError("BACKUP_FAILED", "postgres.schema-tools.resolve", `${command} tooling was not found`);
}

export async function assertPostgresDumpTooling(config: PostgresConnectionConfig, pgDumpPath = "pg_dump", pgRestorePath = "pg_restore"): Promise<{ pgDumpVersion: string; pgRestoreVersion: string }> {
  void config;
  const [dump, restore] = await Promise.all([
    resolvePostgresClientTool("pg_dump", pgDumpPath === "pg_dump" ? undefined : pgDumpPath),
    resolvePostgresClientTool("pg_restore", pgRestorePath === "pg_restore" ? undefined : pgRestorePath),
  ]);
  if (toolMajor(dump.version) !== 18) throw postgresError("ARTIFACT_FORMAT_UNSUPPORTED", "postgres.schema-export.tools", `pg_dump major version must be exactly PostgreSQL 18 (found ${dump.version})`);
  if (toolMajor(restore.version) !== 18) throw postgresError("ARTIFACT_FORMAT_UNSUPPORTED", "postgres.schema-export.tools", `pg_restore major version must be exactly PostgreSQL 18 (found ${restore.version})`);
  return { pgDumpVersion: dump.version, pgRestoreVersion: restore.version };
}

function jsonValue(value: unknown): JsonValue | undefined {
  if (value === undefined) return undefined;
  if (value === null || typeof value === "string" || typeof value === "boolean") return value;
  if (typeof value === "bigint") return value.toString();
  if (typeof value === "number") return Number.isFinite(value) ? value : undefined;
  if (value instanceof Date) return value.toISOString();
  if (Array.isArray(value)) {
    const out: JsonValue[] = [];
    for (const item of value) {
      const converted = jsonValue(item);
      if (converted !== undefined) out.push(converted);
    }
    return out;
  }
  if (typeof value === "object") {
    const out: Record<string, JsonValue> = {};
    for (const [key, item] of Object.entries(value as Record<string, unknown>)) {
      const converted = jsonValue(item);
      if (converted !== undefined) out[key] = converted;
    }
    return out as never;
  }
  return String(value);
}

function jsonObject(row: Record<string, unknown>): Record<string, JsonValue> {
  const out: Record<string, JsonValue> = {};
  for (const [key, value] of Object.entries(row)) {
    const converted = jsonValue(value);
    if (converted !== undefined) out[key] = converted;
  }
  return out;
}

function quoteSqlTextLiteral(value: string): string {
  if (value.includes("\0")) throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-dependencies.definition", "SQL literal contains NUL");
  return `'${value.replaceAll("'", "''")}'`;
}

function evidenceIntegerText(value: unknown, fallback: string): string {
  if (typeof value === "bigint") return value.toString();
  if (typeof value === "number" && Number.isSafeInteger(value)) return String(value);
  if (typeof value === "string" && /^-?\d+$/.test(value)) return value;
  return fallback;
}

function sequenceDefinition(schemaName: string, name: string, row: Record<string, JsonValue>): string {
  const dataType = typeof row.data_type === "string" && row.data_type.length !== 0 ? row.data_type : "bigint";
  const increment = evidenceIntegerText(row.increment, "1");
  const minValue = evidenceIntegerText(row.min_value, "1");
  const maxValue = evidenceIntegerText(row.max_value, dataType === "integer" ? "2147483647" : dataType === "smallint" ? "32767" : "9223372036854775807");
  const start = evidenceIntegerText(row.start_value, minValue);
  const cache = evidenceIntegerText(row.cache_size, "1");
  return `CREATE SEQUENCE ${quotePostgresQualifiedName(schemaName, name)} AS ${dataType} INCREMENT BY ${increment} MINVALUE ${minValue} MAXVALUE ${maxValue} START WITH ${start} CACHE ${cache}${row.cycle === true ? " CYCLE" : " NO CYCLE"};`;
}

async function typeShellDDL(
  connection: PostgresLowLevelConnection,
  schemaName: string,
  name: string,
  kind: string,
  owner: string,
): Promise<string | undefined> {
  const qualified = quotePostgresQualifiedName(schemaName, name);
  const statements: string[] = [];
  if (kind === "c") {
    const rows = await connection.query<{ attname: string; type: string }>(
      `SELECT a.attname,format_type(a.atttypid,a.atttypmod) AS type
       FROM pg_type t JOIN pg_class c ON c.reltype=t.oid JOIN pg_namespace n ON n.oid=t.typnamespace JOIN pg_attribute a ON a.attrelid=c.oid
       WHERE n.nspname=$1 AND t.typname=$2 AND c.relkind='c' AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum`,
      [schemaName, name],
    );
    if (rows.length === 0) throw postgresError("BACKUP_FAILED", "postgres.schema-export.dependencies", `composite type ${qualified} has no restorable attributes`);
    statements.push(`CREATE TYPE ${qualified} AS (${rows.map((row) => `${quotePostgresIdentifier(row.attname)} ${row.type}`).join(", ")})`);
  } else if (kind === "d") {
    const rows = await connection.query<{ base_type: string; not_null: boolean; default_expr: string | null }>(
      `SELECT format_type(t.typbasetype,t.typtypmod) AS base_type,t.typnotnull AS not_null,t.typdefault AS default_expr
       FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace WHERE n.nspname=$1 AND t.typname=$2`,
      [schemaName, name],
    );
    const row = rows[0];
    if (row === undefined) throw postgresError("BACKUP_FAILED", "postgres.schema-export.dependencies", `domain type ${qualified} is missing`);
    let definition = `CREATE DOMAIN ${qualified} AS ${row.base_type}`;
    if (row.default_expr !== null) definition += ` DEFAULT ${row.default_expr}`;
    if (row.not_null) definition += " NOT NULL";
    const constraints = await connection.query<{ conname: string; definition: string }>(
      `SELECT con.conname,pg_get_constraintdef(con.oid) AS definition
       FROM pg_constraint con JOIN pg_type t ON t.oid=con.contypid JOIN pg_namespace n ON n.oid=t.typnamespace
       WHERE n.nspname=$1 AND t.typname=$2 ORDER BY con.conname`,
      [schemaName, name],
    );
    for (const constraint of constraints) definition += ` CONSTRAINT ${quotePostgresIdentifier(constraint.conname)} ${constraint.definition}`;
    statements.push(definition);
  } else {
    return undefined;
  }
  if (owner.length !== 0) statements.push(`ALTER TYPE ${qualified} OWNER TO ${quotePostgresIdentifier(owner)}`);
  return `${statements.join(";\n")};`;
}

async function referenceTableShellDDL(
  connection: PostgresLowLevelConnection,
  schemaName: string,
  tableName: string,
  owner: string,
): Promise<string> {
  const qualified = quotePostgresQualifiedName(schemaName, tableName);
  const rows = await connection.query<{ attname: string; type: string; not_null: boolean; default_expr: string | null; identity: string; generated: string }>(
    `SELECT a.attname,format_type(a.atttypid,a.atttypmod) AS type,a.attnotnull AS not_null,pg_get_expr(d.adbin,d.adrelid) AS default_expr,a.attidentity AS identity,a.attgenerated AS generated
     FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_attribute a ON a.attrelid=c.oid
     LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
     WHERE n.nspname=$1 AND c.relname=$2 AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum`,
    [schemaName, tableName],
  );
  if (rows.length === 0) throw postgresError("BACKUP_FAILED", "postgres.schema-export.dependencies", `shared reference table ${qualified} has no restorable columns`);
  const columns = rows.map((row) => {
    let definition = `${quotePostgresIdentifier(row.attname)} ${row.type}`;
    if (row.generated !== "") {
      if (row.default_expr === null) throw postgresError("BACKUP_FAILED", "postgres.schema-export.dependencies", "generated column evidence is incomplete");
      definition += ` GENERATED ALWAYS AS (${row.default_expr}) STORED`;
    } else if (row.identity === "a") {
      definition += " GENERATED ALWAYS AS IDENTITY";
    } else if (row.identity === "d") {
      definition += " GENERATED BY DEFAULT AS IDENTITY";
    } else if (row.default_expr !== null) {
      definition += ` DEFAULT ${row.default_expr}`;
    }
    if (row.not_null) definition += " NOT NULL";
    return definition;
  });
  const statements = [`CREATE TABLE ${qualified} (${columns.join(", ")})`];
  const constraints = await connection.query<{ conname: string; definition: string }>(
    `SELECT con.conname,pg_get_constraintdef(con.oid) AS definition
     FROM pg_constraint con JOIN pg_class c ON c.oid=con.conrelid JOIN pg_namespace n ON n.oid=c.relnamespace
     WHERE n.nspname=$1 AND c.relname=$2 AND con.contype IN ('p','u') ORDER BY con.conname`,
    [schemaName, tableName],
  );
  for (const constraint of constraints) statements.push(`ALTER TABLE ${qualified} ADD CONSTRAINT ${quotePostgresIdentifier(constraint.conname)} ${constraint.definition}`);
  if (owner.length !== 0) statements.push(`ALTER TABLE ${qualified} OWNER TO ${quotePostgresIdentifier(owner)}`);
  return `${statements.join(";\n")};`;
}

async function dependencyManifest(connection: PostgresLowLevelConnection, schemaName: string): Promise<readonly SharedDependencyEntry[]> {
  const rows = await connection.query<Record<string, unknown>>(
    `SELECT 'sequence' AS kind, c.relname AS name, pg_get_userbyid(c.relowner) AS owner, NULL::text AS version, jsonb_build_object('owner',pg_get_userbyid(c.relowner),'grantees',coalesce((SELECT jsonb_agg(jsonb_build_object('grantee',pg_get_userbyid(a.grantee),'privileges',a.privilege_type)) FROM aclexplode(c.relacl) a),'[]'::jsonb)) AS metadata
     FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relkind='S' AND NOT EXISTS(SELECT 1 FROM pg_depend d WHERE d.objid=c.oid AND d.deptype='e')
     UNION ALL SELECT 'function', p.proname, pg_get_userbyid(p.proowner), NULL, jsonb_build_object('owner',pg_get_userbyid(p.proowner),'identityArguments',pg_get_function_identity_arguments(p.oid),'grantees',coalesce((SELECT jsonb_agg(jsonb_build_object('grantee',pg_get_userbyid(a.grantee),'privileges',a.privilege_type)) FROM aclexplode(p.proacl) a),'[]'::jsonb)) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname=$1 AND p.prokind IN ('f','p') AND NOT EXISTS(SELECT 1 FROM pg_depend d WHERE d.objid=p.oid AND d.deptype='e')
     UNION ALL SELECT 'type', t.typname, pg_get_userbyid(t.typowner), NULL, jsonb_build_object('owner',pg_get_userbyid(t.typowner)) FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace WHERE n.nspname=$1 AND t.typtype IN ('e','c','d') AND NOT EXISTS(SELECT 1 FROM pg_class c WHERE c.reltype=t.oid AND c.relkind<>'c') AND NOT EXISTS(SELECT 1 FROM pg_depend d WHERE d.objid=t.oid AND d.deptype='e')
     UNION ALL SELECT 'extension', e.extname, 'internal', e.extversion, jsonb_build_object('owner','internal','schema',(SELECT nspname FROM pg_namespace WHERE oid=e.extnamespace)) FROM pg_extension e WHERE e.extname <> 'plpgsql'
     ORDER BY 1,2`,
    [schemaName],
  );
  return rows.map((row) => ({ kind: row.kind as never, name: String(row.name), ownership: row.kind === "extension" ? "shared" : "tenant", ...(row.version === null || row.version === undefined ? {} : { version: String(row.version) }), requiredForRestore: true, metadata: row.metadata as never }));
}

async function captureSchemaDependencyEvidence(
  connection: PostgresLowLevelConnection,
  schemaName: string,
  tenantKey: TenantKey,
  versions: { pgDumpVersion: string; pgRestoreVersion: string },
  quiesced: boolean,
): Promise<Record<string, JsonValue>> {
  const dependencies = await dependencyManifest(connection, schemaName);
  const extensions = (await connection.query<Record<string, unknown>>(`SELECT e.extname AS name,e.extversion AS version,n.nspname AS schema,pg_get_userbyid(e.extowner) AS owner,true AS required_for_restore FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace WHERE e.extname<>'plpgsql' ORDER BY e.extname`)).map(jsonObject);
  const types = (await connection.query<Record<string, unknown>>(
    `SELECT n.nspname AS schema,t.typname AS name,t.typtype::text AS kind,pg_get_userbyid(t.typowner) AS owner,(n.nspname=$1) AS contained_in_schema,true AS required_for_restore,
       (SELECT coalesce(jsonb_agg(e.enumlabel ORDER BY e.enumsortorder),'[]'::jsonb) FROM pg_enum e WHERE e.enumtypid=t.oid) AS "enumLabels",
       (SELECT coalesce(jsonb_agg(jsonb_build_object('name',a.attname,'type',format_type(a.atttypid,a.atttypmod)) ORDER BY a.attnum),'[]'::jsonb) FROM pg_attribute a WHERE a.attrelid=t.typrelid AND a.attnum>0 AND NOT a.attisdropped) AS composite_attributes
     FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace
     WHERE n.nspname IN ($1,'public') AND t.typtype IN ('e','c','d') AND NOT EXISTS(SELECT 1 FROM pg_class c WHERE c.reltype=t.oid AND c.relkind<>'c') AND NOT EXISTS(SELECT 1 FROM pg_depend d WHERE d.objid=t.oid AND d.deptype='e')
     ORDER BY n.nspname,t.typname`, [schemaName])).map(jsonObject);
  for (const object of types) {
    const objectSchema = String(object.schema ?? "");
    const objectName = String(object.name ?? "");
    const objectKind = String(object.kind ?? "");
    const owner = String(object.owner ?? "");
    if (objectKind === "e") {
      const labels = Array.isArray(object.enumLabels) ? object.enumLabels.map((label) => String(label)) : [];
      object.definition = `CREATE TYPE ${quotePostgresQualifiedName(objectSchema, objectName)} AS ENUM (${labels.map(quoteSqlTextLiteral).join(",")});`;
    } else {
      const definition = await typeShellDDL(connection, objectSchema, objectName, objectKind, owner);
      if (definition !== undefined) object.definition = definition;
    }
  }
  const functions = (await connection.query<Record<string, unknown>>(
    `SELECT n.nspname AS schema,p.proname AS name,pg_get_function_identity_arguments(p.oid) AS identity_arguments,pg_get_userbyid(p.proowner) AS owner,l.lanname AS language,p.prosecdef AS security_definer,p.provolatile::text AS volatility,p.prokind::text AS function_kind,(n.nspname=$1) AS contained_in_schema,true AS required_for_restore,p.prosrc AS body,to_jsonb(coalesce(p.proconfig,'{}'::text[])) AS config,pg_get_functiondef(p.oid) AS definition
     FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace JOIN pg_language l ON l.oid=p.prolang
     WHERE n.nspname IN ($1,'public') AND p.prokind IN ('f','p') AND NOT EXISTS(SELECT 1 FROM pg_depend d WHERE d.objid=p.oid AND d.deptype='e') ORDER BY n.nspname,p.proname,identity_arguments`, [schemaName])).map(jsonObject);
  const sequences = (await connection.query<Record<string, unknown>>(
    `SELECT s.schemaname AS schema,s.sequencename AS name,s.data_type::text,s.start_value,s.min_value,s.max_value,s.increment_by AS increment,s.cache_size,s.cycle,pg_get_userbyid(c.relowner) AS owner,(s.schemaname=$1) AS contained_in_schema,true AS required_for_restore
     FROM pg_sequences s JOIN pg_namespace n ON n.nspname=s.schemaname JOIN pg_class c ON c.relnamespace=n.oid AND c.relname=s.sequencename AND c.relkind='S'
     WHERE s.schemaname IN ($1,'public') AND NOT EXISTS(SELECT 1 FROM pg_depend d WHERE d.objid=c.oid AND d.deptype='e') ORDER BY s.schemaname,s.sequencename`, [schemaName])).map(jsonObject);
  for (const object of sequences) object.definition = sequenceDefinition(String(object.schema ?? ""), String(object.name ?? ""), object);
  const sharedReferenceTables = (await connection.query<Record<string, unknown>>(
    `SELECT DISTINCT refns.nspname AS schema,refcls.relname AS name,pg_get_userbyid(refcls.relowner) AS owner,true AS required_for_restore,'shared-reference-table' AS kind
     FROM pg_constraint con JOIN pg_class child ON child.oid=con.conrelid JOIN pg_namespace childns ON childns.oid=child.relnamespace
     JOIN pg_class refcls ON refcls.oid=con.confrelid JOIN pg_namespace refns ON refns.oid=refcls.relnamespace
     WHERE con.contype='f' AND childns.nspname=$1 AND refns.nspname<>$1 ORDER BY 1,2`, [schemaName])).map(jsonObject);
  for (const object of sharedReferenceTables) object.definition = await referenceTableShellDDL(connection, String(object.schema ?? ""), String(object.name ?? ""), String(object.owner ?? ""));
  const tableRows = await connection.query<Record<string, unknown>>(
    `SELECT c.relname AS table_name,pg_get_userbyid(c.relowner) AS owner,
       (SELECT coalesce(jsonb_agg(jsonb_build_object('name',a.attname,'type',format_type(a.atttypid,a.atttypmod),'notNull',a.attnotnull,'default',pg_get_expr(ad.adbin,ad.adrelid)) ORDER BY a.attnum),'[]'::jsonb)
        FROM pg_attribute a LEFT JOIN pg_attrdef ad ON ad.adrelid=a.attrelid AND ad.adnum=a.attnum WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped) AS columns,
       (SELECT coalesce(jsonb_agg(jsonb_build_object('name',con.conname,'type',con.contype::text,'definition',pg_get_constraintdef(con.oid)) ORDER BY con.conname),'[]'::jsonb) FROM pg_constraint con WHERE con.conrelid=c.oid) AS constraints,
       (SELECT coalesce(jsonb_agg(jsonb_build_object('name',ic.relname,'definition',pg_get_indexdef(i.indexrelid)) ORDER BY ic.relname),'[]'::jsonb) FROM pg_index i JOIN pg_class ic ON ic.oid=i.indexrelid WHERE i.indrelid=c.oid) AS indexes
     FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relkind IN ('r','p') ORDER BY c.relname`, [schemaName]);
  const tables: Record<string, JsonValue>[] = [];
  for (const row of tableRows) {
    const table = String(row.table_name);
    const count = (await connection.query<{ n: bigint }>(`SELECT count(*)::bigint AS n FROM ${quotePostgresQualifiedName(schemaName, table)}`))[0]?.n ?? 0n;
    tables.push({ ...jsonObject(row), schema: schemaName, table, sourceRowCount: count.toString(), artifactRowCount: count.toString(), rowCount: count.toString() });
  }
  const grants = (await connection.query<Record<string, unknown>>(
    `SELECT * FROM (
      SELECT 'schema' AS object_kind,''::text AS object_schema,n.nspname AS object_name,grantee.rolname AS grantee,grantor.rolname AS grantor,acl.privilege_type,acl.is_grantable FROM pg_namespace n CROSS JOIN LATERAL aclexplode(n.nspacl) acl JOIN pg_roles grantee ON grantee.oid=acl.grantee JOIN pg_roles grantor ON grantor.oid=acl.grantor WHERE n.nspname=$1
      UNION ALL
      SELECT c.relkind::text,n.nspname,c.relname,grantee.rolname,grantor.rolname,acl.privilege_type,acl.is_grantable FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace CROSS JOIN LATERAL aclexplode(c.relacl) acl JOIN pg_roles grantee ON grantee.oid=acl.grantee JOIN pg_roles grantor ON grantor.oid=acl.grantor WHERE n.nspname=$1
      UNION ALL
      SELECT 'function',n.nspname,p.proname,grantee.rolname,grantor.rolname,acl.privilege_type,acl.is_grantable FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace CROSS JOIN LATERAL aclexplode(p.proacl) acl JOIN pg_roles grantee ON grantee.oid=acl.grantee JOIN pg_roles grantor ON grantor.oid=acl.grantor WHERE n.nspname=$1
      UNION ALL
      SELECT 'type',n.nspname,t.typname,grantee.rolname,grantor.rolname,acl.privilege_type,acl.is_grantable FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace CROSS JOIN LATERAL aclexplode(t.typacl) acl JOIN pg_roles grantee ON grantee.oid=acl.grantee JOIN pg_roles grantor ON grantor.oid=acl.grantor WHERE n.nspname=$1
    ) grants ORDER BY object_kind,object_schema,object_name,grantee,privilege_type`, [schemaName])).map(jsonObject);
  const ownership: Record<string, JsonValue>[] = [{ kind: "schema", schema: schemaName, name: schemaName, owner: String((await connection.query<{ owner: string }>(`SELECT pg_get_userbyid(nspowner) AS owner FROM pg_namespace WHERE nspname=$1`, [schemaName]))[0]?.owner ?? "") }];
  for (const table of tables) ownership.push({ kind: "table", schema: schemaName, name: table.table!, owner: table.owner! });
  for (const [objects, kind] of [[sequences, "sequence"], [functions, "function"], [types, "type"]] as const) {
    for (const object of objects) ownership.push({ kind, schema: object.schema!, name: object.name!, owner: object.owner! });
  }
  for (const extension of extensions) ownership.push({ kind: "extension", name: extension.name!, owner: extension.owner! });
  const portable = dependencies.map((entry) => jsonObject(entry as never));
  return {
    format: "postgres-shared-dependencies/v1",
    formatVersion: 1,
    schema: schemaName,
    schemaName,
    tenantKey,
    generatedAt: new Date().toISOString(),
    pgDumpVersion: versions.pgDumpVersion,
    pgRestoreVersion: versions.pgRestoreVersion,
    quiescence: { mode: "exclusive-lifecycle-lock", lock: "pg_advisory_xact_lock", lifecycleState: quiesced ? "archiving" : "unchanged" },
    dependencies: portable as never,
    extensions: extensions as never,
    types: types as never,
    functions: functions as never,
    sequences: sequences as never,
    sharedReferenceTables: sharedReferenceTables as never,
    tables: tables as never,
    ownership: ownership as never,
    grants: grants as never,
  };
}

export interface PostgresSchemaExportResult {
  readonly artifact: Uint8Array;
  readonly manifest: TenantArtifactManifestHeader;
  readonly pgDumpVersion: string;
}

export async function exportPostgresSchemaDump(
  connection: PostgresLowLevelConnection,
  config: PostgresConnectionConfig,
  input: {
    readonly tenantKey: TenantKey;
    readonly schemaName: string;
    readonly artifactId?: string;
    readonly purpose?: TenantArtifactManifestHeader["purpose"];
    readonly pgDumpPath?: string;
    readonly quiesce?: boolean;
    readonly encryptionMaterial?: Tdba1EncryptionMaterial;
    readonly encryption?: TenantArtifactManifestHeader["encryption"];
    readonly retentionClass?: string;
    readonly retainUntil?: Date;
  },
): Promise<PostgresSchemaExportResult> {
  const tenantKey = parseTenantKey(input.tenantKey);
  if (input.schemaName !== postgresSchemaNameForTenantKey(tenantKey)) {
    throw postgresError("TENANT_STATE_CONFLICT", "postgres.schema-export.scope", "schema export schema is not bound to the authenticated tenant key");
  }
  const tools = await assertPostgresDumpTooling(config, input.pgDumpPath ?? "pg_dump");
  let priorLifecycleState: "active" | "suspended" | undefined;
  let quiesced = false;
  if (input.quiesce === true) {
    const state = (await connection.query<{ state: string }>(`SELECT state FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid`, [tenantKey]))[0]?.state;
    if (state !== "active" && state !== "suspended") throw postgresError(state === undefined ? "TENANT_NOT_FOUND" : "TENANT_STATE_CONFLICT", "postgres.schema-export.quiesce", state === undefined ? "schema export tenant lifecycle row is absent" : `tenant lifecycle state ${state} does not admit exclusive schema export`);
    await quiescePostgresTenant(connection, { tenantKey, currentState: state, targetState: "archiving", op: "postgres.schema-export.quiesce" });
    priorLifecycleState = state;
    quiesced = true;
  }
  const dir = await mkdtemp(path.join(tmpdir(), "tenantdb-pgdump-"));
  let result: PostgresSchemaExportResult | undefined;
  let failure: unknown;
  try {
    const file = path.join(dir, "schema.dump");
    const pgDump = await resolvePostgresClientTool("pg_dump", input.pgDumpPath);
    const snapshotConfig: PostgresConnectionConfig = { ...config, applicationName: "tenantdb-schema-export-snapshot", maxConnections: 1, purpose: "operator" };
    const snapshotExport = await withPooledConnection(snapshotConfig, async (snapshotConnection) => {
      await snapshotConnection.execute("BEGIN ISOLATION LEVEL REPEATABLE READ");
      try {
        await snapshotConnection.query(`SELECT pg_advisory_xact_lock($1::bigint)`, [tenantLifecycleAdvisoryLockKey(tenantKey).toString()]);
        const lifecycleRows = await snapshotConnection.query<{ state: string; schema_name: string | null }>(`SELECT state,schema_name FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid FOR SHARE`, [tenantKey]);
        const lifecycle = lifecycleRows[0];
        if (lifecycle === undefined) throw postgresError("TENANT_NOT_FOUND", "postgres.schema-export.lifecycle", "tenant lifecycle row does not exist");
        if (lifecycle.schema_name !== input.schemaName) throw postgresError("TENANT_STATE_CONFLICT", "postgres.schema-export.lifecycle", "tenant lifecycle schema does not match the authenticated schema");
        if (["erasing", "erased", "deleting", "deleted", "purging", "purged"].includes(lifecycle.state)) throw postgresError("TENANT_STATE_CONFLICT", "postgres.schema-export.lifecycle", `tenant lifecycle state ${lifecycle.state} does not admit schema export`);
        const evidence = await captureSchemaDependencyEvidence(snapshotConnection, input.schemaName, tenantKey, tools, quiesced);
        const dependencies = await dependencyManifest(snapshotConnection, input.schemaName);
        const exportSnapshot = (await snapshotConnection.query<{ snapshot: string }>(`SELECT pg_export_snapshot() AS snapshot`))[0]?.snapshot;
        if (exportSnapshot === undefined || exportSnapshot.length === 0) throw postgresError("BACKUP_FAILED", "postgres.schema-export.snapshot", "PostgreSQL did not export a repeatable-read snapshot");
        await execFileAsync(pgDump.path, [...pgArgs(config), "--format=custom", "--no-password", "--schema", input.schemaName, `--snapshot=${exportSnapshot}`, "--file", file], { env: pgEnv(config), maxBuffer: 16 * 1024 * 1024 });
        const dumpPayload = new Uint8Array(await readFile(file));
        await snapshotConnection.execute("COMMIT");
        return { evidence, dependencies, dumpPayload };
      } catch (error) {
        await snapshotConnection.execute("ROLLBACK").catch(() => 0n);
        throw error;
      }
    });
    const { evidence, dependencies, dumpPayload } = snapshotExport;
    if (new TextDecoder("latin1").decode(dumpPayload.slice(0, 5)) !== "PGDMP") throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-export.dump", "pg_dump did not produce a PostgreSQL custom-format archive");
    const payload = buildTdbtar1Archive([
      { name: "schema.dump", data: dumpPayload },
      { name: "shared-dependencies.json", data: canonicalJsonBytes(evidence as never) },
    ]);
    const artifactId = input.artifactId ?? createUuidV7();
    const encrypted = input.encryption !== undefined;
    const manifest: TenantArtifactManifestHeader = {
      formatVersion: 1,
      envelope: "tdba1",
      artifactId,
      purpose: input.purpose ?? "archive",
      artifactKind: "postgres-schema-dump",
      engine: "postgres",
      isolation: "postgres-schema",
      tenantKey,
      schemaName: input.schemaName,
      coverage: "archive-point",
      sharedDependencyManifest: dependencies,
      payloadMediaType: "application/vnd.tenantdb.tdbtar1",
      compression: "none",
      ...(input.encryption === undefined ? {} : { encryption: input.encryption }),
      payloadByteLength: BigInt(payload.length),
      ...(encrypted ? {} : { payloadSha256: sha256(payload) }),
      createdAt: new Date().toISOString() as never,
    };
    const encoded = encodeTdba1Envelope(manifest, payload, { ...(input.encryptionMaterial === undefined ? {} : { encryptionMaterial: input.encryptionMaterial }) });
    const retentionClass = input.retentionClass ?? "tenant-data";
    if (retentionClass.length === 0 || retentionClass.length > 128 || /[\u0000-\u001f\u007f]/.test(retentionClass)) throw postgresError("TENANT_UNAUTHORIZED", "postgres.schema-export.retention", "artifact retention class is malformed");
    if (input.retainUntil !== undefined && Number.isNaN(input.retainUntil.getTime())) throw postgresError("TENANT_UNAUTHORIZED", "postgres.schema-export.retention", "artifact retainUntil must be a finite timestamp");
    await connection.execute(
      `INSERT INTO tenantdb_control.artifact_catalog(artifact_id,tenant_key,purpose,state,locator_uri,manifest_sha256,retention_class,retain_until,validated_at)
       VALUES($1,$2::uuid,$3,'available',$4,$5,$6,$7,now()) ON CONFLICT(artifact_id) DO NOTHING`,
      [manifest.artifactId, tenantKey, manifest.purpose ?? "archive", `tenantdb-artifact://${manifest.artifactId}`, sha256(new TextEncoder().encode(canonicalTdba1HeaderJson(manifest))), retentionClass, input.retainUntil ?? null],
    );
    await emitPostgresControlAuditEvent(connection, { eventType: "postgres.export.schema-dump", actorRef: "postgres-control-plane", outcome: "success", tenantKey, artifactId });
    result = { artifact: encoded.bytes, manifest, pgDumpVersion: tools.pgDumpVersion };
  } catch (error) {
    failure = error;
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
  let compensationFailure: unknown;
  if (priorLifecycleState !== undefined) {
    try {
      await transitionPostgresTenantLifecycle(connection, { tenantKey, targetState: priorLifecycleState, op: "postgres.schema-export.restore-state" });
    } catch (error) {
      compensationFailure = error;
    }
  }
  if (failure !== undefined) throw failure;
  if (compensationFailure !== undefined) throw compensationFailure;
  return result!;
}

function sliceMember(payload: Uint8Array, name: string): Uint8Array {
  const entry = validateTdbtar1Archive(payload).entries.find((candidate) => candidate.name === name);
  if (entry === undefined) throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.tar", `schema artifact lacks ${name}`);
  return payload.slice(entry.dataOffset, entry.dataOffset + entry.byteLength);
}

async function runPgRestore(config: PostgresConnectionConfig, archivePath: string, extraArgs: readonly string[] = []): Promise<void> {
  const restore = await resolvePostgresClientTool("pg_restore");
  try {
    await execFileAsync(restore.path, [...pgArgs(config), "--no-password", "--single-transaction", "--exit-on-error", ...extraArgs, archivePath], { env: pgEnv(config), maxBuffer: 16 * 1024 * 1024 });
  } catch (error) {
    throw postgresError("RESTORE_FAILED", "postgres.schema-restore.pg_restore", `pg_restore staging restore failed: ${error instanceof Error ? error.message.slice(0, 512) : String(error)}`);
  }
}

async function runPgDump(config: PostgresConnectionConfig, schemaName: string, archivePath: string): Promise<void> {
  const dump = await resolvePostgresClientTool("pg_dump");
  try {
    await execFileAsync(dump.path, [...pgArgs(config), "--format=custom", "--no-password", "--schema", schemaName, "--file", archivePath], { env: pgEnv(config), maxBuffer: 16 * 1024 * 1024 });
  } catch (error) {
    throw postgresError("RESTORE_FAILED", "postgres.schema-restore.pg_dump", `schema-native staging dump failed: ${error instanceof Error ? error.message.slice(0, 512) : String(error)}`);
  }
}

async function pgRestoreList(archivePath: string): Promise<string> {
  const restore = await resolvePostgresClientTool("pg_restore");
  return (await execFileAsync(restore.path, ["--list", archivePath], { maxBuffer: 16 * 1024 * 1024 })).stdout;
}

function assertArchiveTocMatchesSchema(listing: string, sourceSchema: string): void {
  const entries = listing.split(/\r?\n/).filter((line) => /^\d+;/.test(line));
  if (!entries.some((line) => line.includes(` SCHEMA - ${sourceSchema} `))) {
    throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.toc", "pg_restore structured TOC does not contain the authenticated source schema entry");
  }
  if (!entries.some((line) => line.includes(` TABLE ${sourceSchema} `) || line.includes(` TYPE ${sourceSchema} `) || line.includes(` FUNCTION ${sourceSchema} `) || line.includes(` SEQUENCE ${sourceSchema} `))) {
    throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.toc", "pg_restore structured TOC contains no schema-local objects");
  }
}

function plaintextTdba1Header(artifact: Uint8Array): TenantArtifactManifestHeader {
  if (artifact.length < TDBA1_PREFIX_LENGTH || !TDBA1_MAGIC_BYTES.every((byte, index) => artifact[index] === byte)) throw postgresError("ARTIFACT_FORMAT_UNSUPPORTED", "postgres.schema-restore.envelope", "artifact magic is not TDBA1");
  const length = new DataView(artifact.buffer, artifact.byteOffset, artifact.byteLength).getUint32(6, false);
  if (length === 0 || length > TDBA1_MAX_HEADER_BYTES || artifact.length < TDBA1_PREFIX_LENGTH + length) throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.envelope", "artifact canonical header is truncated or oversized");
  return deserializeTdba1Header(parseCanonicalJsonBytes(artifact.slice(TDBA1_PREFIX_LENGTH, TDBA1_PREFIX_LENGTH + length)) as never);
}

async function schemaDecodeMaterial(header: TenantArtifactManifestHeader, input: { encryptionMaterial?: Tdba1EncryptionMaterial; keyProvider?: KeyProvider }): Promise<Tdba1EncryptionMaterial | undefined> {
  if (header.encryption === undefined) return undefined;
  if (input.encryptionMaterial !== undefined) return input.encryptionMaterial;
  if (input.keyProvider === undefined) return undefined;
  const dataKey = await input.keyProvider.unwrapDataKey(header.encryption.keyId, base64UrlToBytes(header.encryption.wrappedDataKey));
  return { dataKey, nonce: base64UrlToBytes(header.encryption.nonce) };
}

function quoteSqlLiteral(value: string): string {
  if (!/^[A-Za-z0-9._+-]+$/.test(value)) throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.dependencies", "extension version contains unsafe characters");
  return `'${value.replaceAll("'", "''")}'`;
}

function asArray(evidence: Record<string, unknown>, key: string): readonly Record<string, unknown>[] {
  const value = evidence[key];
  return Array.isArray(value) ? value.filter((entry): entry is Record<string, unknown> => typeof entry === "object" && entry !== null && !Array.isArray(entry)) : [];
}

type DefinitionObjectKind = "type" | "sequence" | "function" | "shared-reference-table";
type DefinitionAstNode = Record<string, unknown>;

function isDefinitionAstNode(value: unknown): value is DefinitionAstNode {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function invalidDependencyDefinition(detail: string): never {
  throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.dependencies", `shared dependency definition SQL fails the strict DDL allowlist: ${detail}`);
}

function astSingleEntry(statement: DefinitionAstNode): readonly [string, DefinitionAstNode] | undefined {
  const entries = Object.entries(statement).filter(([, value]) => isDefinitionAstNode(value));
  const first = entries[0];
  return entries.length === 1 && first !== undefined && isDefinitionAstNode(first[1]) ? [first[0], first[1]] : undefined;
}

function astStringValue(value: unknown): string | undefined {
  if (!isDefinitionAstNode(value) || !isDefinitionAstNode(value.String)) return undefined;
  return typeof value.String.sval === "string" ? value.String.sval : undefined;
}

function astNameParts(value: unknown): readonly string[] {
  const items = Array.isArray(value) ? value : isDefinitionAstNode(value) && isDefinitionAstNode(value.List) && Array.isArray(value.List.items) ? value.List.items : [];
  const parts = items.map(astStringValue);
  return parts.every((part): part is string => part !== undefined) ? parts : [];
}

function astRangeVarMatches(value: unknown, schemaName: string, objectName: string): boolean {
  return isDefinitionAstNode(value) && value.schemaname === schemaName && value.relname === objectName && value.relpersistence === "p";
}

function astQualifiedNameMatches(value: unknown, schemaName: string, objectName: string): boolean {
  const parts = astNameParts(value);
  return parts.length === 2 && parts[0] === schemaName && parts[1] === objectName;
}

const SHELL_EXPRESSION_ALLOWED_FUNCTIONS = new Set([
  "abs","ceil","ceiling","coalesce","current_date","current_timestamp","current_setting","date_part","date_trunc","extract","floor","gen_random_uuid","greatest","least","length","lower","nextval","now","nullif","round","substring","trim","upper","uuid_extract_timestamp","uuid_extract_version",
]);
const SHELL_EXPRESSION_FORBIDDEN_FUNCTIONS = new Set([
  "set_config","pg_advisory_lock","pg_advisory_unlock","pg_cancel_backend","pg_terminate_backend","pg_reload_conf","pg_read_file","pg_read_binary_file","pg_stat_file","pg_ls_dir","lo_import","lo_export","pg_sleep","pg_notify","pg_backup_start","pg_backup_stop","setval",
]);
const SHELL_EXPRESSION_FORBIDDEN_NODES = new Set([
  "SelectStmt","InsertStmt","UpdateStmt","DeleteStmt","MergeStmt","SubLink","VariableSetStmt","TransactionStmt","CallStmt","DoStmt","CopyStmt",
]);

function validateShellExpressionAst(value: unknown): string | undefined {
  if (Array.isArray(value)) {
    for (const child of value) {
      const issue = validateShellExpressionAst(child);
      if (issue !== undefined) return issue;
    }
    return undefined;
  }
  if (!isDefinitionAstNode(value)) return undefined;
  for (const [kind, body] of Object.entries(value)) {
    if (SHELL_EXPRESSION_FORBIDDEN_NODES.has(kind)) return `${kind} is not valid in a dependency shell expression`;
    if (kind === "FuncCall" && isDefinitionAstNode(body)) {
      const parts = Array.isArray(body.funcname) ? body.funcname.map((part) => astStringValue(part)?.toLowerCase()).filter((part): part is string => part !== undefined) : [];
      const name = parts.at(-1) ?? "";
      const qualifiers = parts.slice(0, -1);
      if (name.length === 0 || qualifiers.some((part) => part !== "pg_catalog") || SHELL_EXPRESSION_FORBIDDEN_FUNCTIONS.has(name) || !SHELL_EXPRESSION_ALLOWED_FUNCTIONS.has(name)) {
        return `function ${qualifiers.join(".")}${qualifiers.length === 0 ? "" : "."}${name || "<malformed>"} is not in the dependency shell expression allowlist`;
      }
    }
    const issue = validateShellExpressionAst(body);
    if (issue !== undefined) return issue;
  }
  return undefined;
}

function validateShellConstraint(value: unknown, allowedTypes: ReadonlySet<string>): boolean {
  if (!isDefinitionAstNode(value)) return false;
  const constraint = isDefinitionAstNode(value.Constraint) ? value.Constraint : value;
  const contype = typeof constraint.contype === "string" ? constraint.contype : "";
  if (!allowedTypes.has(contype)) return false;
  if ((contype === "CONSTR_PRIMARY" || contype === "CONSTR_UNIQUE") && (!Array.isArray(constraint.keys) || constraint.keys.length === 0 || constraint.keys.some((key) => astStringValue(key) === undefined))) return false;
  if (constraint.raw_expr !== undefined) {
    const issue = validateShellExpressionAst(constraint.raw_expr);
    if (issue !== undefined) invalidDependencyDefinition(issue);
  }
  return true;
}

function validateShellColumnDef(value: unknown): boolean {
  if (!isDefinitionAstNode(value) || !isDefinitionAstNode(value.ColumnDef)) return false;
  const column = value.ColumnDef;
  if (typeof column.colname !== "string" || column.colname.length === 0 || !isDefinitionAstNode(column.typeName)) return false;
  if (column.constraints !== undefined) {
    if (!Array.isArray(column.constraints)) return false;
    for (const constraint of column.constraints) {
      if (!validateShellConstraint(constraint, new Set(["CONSTR_NOTNULL","CONSTR_NULL","CONSTR_DEFAULT","CONSTR_CHECK","CONSTR_IDENTITY","CONSTR_GENERATED"]))) return false;
    }
  }
  return true;
}

function validateShellCreateTable(node: DefinitionAstNode, schemaName: string, objectName: string): boolean {
  if (!astRangeVarMatches(node.relation, schemaName, objectName)) return false;
  if (node.inhRelations !== undefined || node.partspec !== undefined || node.ofTypename !== undefined || node.tablespacename !== undefined || node.selectStmt !== undefined) return false;
  if (node.oncommit !== undefined && node.oncommit !== "ONCOMMIT_NOOP") return false;
  if (!Array.isArray(node.tableElts) || node.tableElts.length === 0) return false;
  for (const element of node.tableElts) {
    if (!isDefinitionAstNode(element)) return false;
    if (isDefinitionAstNode(element.ColumnDef)) {
      if (!validateShellColumnDef(element)) return false;
    } else if (!validateShellConstraint(element, new Set(["CONSTR_PRIMARY","CONSTR_UNIQUE","CONSTR_CHECK"]))) {
      return false;
    }
  }
  return true;
}

function validateShellAlterTable(node: DefinitionAstNode, schemaName: string, objectName: string): boolean {
  if (node.objtype !== "OBJECT_TABLE" || !astRangeVarMatches(node.relation, schemaName, objectName) || !Array.isArray(node.cmds) || node.cmds.length === 0) return false;
  for (const commandEntry of node.cmds) {
    if (!isDefinitionAstNode(commandEntry) || !isDefinitionAstNode(commandEntry.AlterTableCmd)) return false;
    const command = commandEntry.AlterTableCmd;
    if (command.subtype === "AT_AddConstraint") {
      if (!validateShellConstraint(command.def, new Set(["CONSTR_PRIMARY","CONSTR_UNIQUE","CONSTR_CHECK"]))) return false;
    } else if (command.subtype === "AT_ChangeOwner") {
      if (!isDefinitionAstNode(command.newowner) || typeof command.newowner.rolename !== "string" || command.newowner.rolename.length === 0) return false;
    } else {
      return false;
    }
  }
  return true;
}

function validateShellAlterTypeOwner(node: DefinitionAstNode, schemaName: string, objectName: string): boolean {
  return node.objectType === "OBJECT_TYPE" && astQualifiedNameMatches(node.object, schemaName, objectName) && isDefinitionAstNode(node.newowner) && typeof node.newowner.rolename === "string" && node.newowner.rolename.length !== 0;
}

function validateShellSequence(node: DefinitionAstNode, schemaName: string, objectName: string): boolean {
  if (!astRangeVarMatches(node.sequence, schemaName, objectName)) return false;
  if (!Array.isArray(node.options)) return false;
  const allowed = new Set(["as","increment","minvalue","maxvalue","start","cache","cycle"]);
  const seen = new Set<string>();
  for (const optionEntry of node.options) {
    if (!isDefinitionAstNode(optionEntry) || !isDefinitionAstNode(optionEntry.DefElem)) return false;
    const option = optionEntry.DefElem;
    if (typeof option.defname !== "string" || !allowed.has(option.defname) || seen.has(option.defname) || option.arg === undefined) return false;
    seen.add(option.defname);
  }
  return true;
}

function validateShellFunction(node: DefinitionAstNode, schemaName: string, objectName: string): boolean {
  if (!astQualifiedNameMatches(node.funcname, schemaName, objectName) || !Array.isArray(node.options)) return false;
  let sawLanguage = false;
  let sawBody = false;
  for (const optionEntry of node.options) {
    if (!isDefinitionAstNode(optionEntry) || !isDefinitionAstNode(optionEntry.DefElem)) return false;
    const option = optionEntry.DefElem;
    const name = option.defname;
    if (name === "language") {
      const language = astStringValue(option.arg);
      if (language !== "sql" && language !== "plpgsql") return false;
      if (sawLanguage) return false;
      sawLanguage = true;
    } else if (name === "volatility") {
      const volatility = astStringValue(option.arg);
      if (volatility !== "immutable" && volatility !== "stable" && volatility !== "volatile") return false;
    } else if (name === "security" || name === "strict" || name === "leakproof") {
      if (!isDefinitionAstNode(option.arg) || typeof (option.arg.Boolean as DefinitionAstNode | undefined)?.boolval !== "boolean") return false;
    } else if (name === "parallel") {
      const parallel = astStringValue(option.arg);
      if (parallel !== "safe" && parallel !== "restricted" && parallel !== "unsafe") return false;
    } else if (name === "cost" || name === "rows") {
      if (!isDefinitionAstNode(option.arg) || option.arg.Integer === undefined) return false;
    } else if (name === "set") {
      if (!isDefinitionAstNode(option.arg) || !isDefinitionAstNode(option.arg.VariableSetStmt)) return false;
      const set = option.arg.VariableSetStmt;
      if (set.kind !== "VAR_SET_VALUE" || set.name !== "search_path" || !Array.isArray(set.args) || set.args.length === 0) return false;
      for (const argument of set.args) {
        if (!isDefinitionAstNode(argument) || !isDefinitionAstNode(argument.A_Const) || !isDefinitionAstNode(argument.A_Const.sval) || typeof argument.A_Const.sval.sval !== "string") return false;
      }
    } else if (name === "as") {
      if (!isDefinitionAstNode(option.arg) || !isDefinitionAstNode(option.arg.List) || !Array.isArray(option.arg.List.items) || option.arg.List.items.length === 0 || option.arg.List.items.some((item) => astStringValue(item) === undefined)) return false;
      if (sawBody) return false;
      sawBody = true;
    } else {
      return false;
    }
  }
  return sawLanguage && sawBody;
}

/** Validate artifact-carried shell DDL with PostgreSQL's own v18 grammar before it is
 * executed in the disposable scratch database. Every statement must be one of the
 * schema shell forms generated for the carrying object and must target that same
 * object; DML, DROP, permission mutation, transaction/control statements, arbitrary
 * ALTER forms, and unaudited expression functions never cross this boundary. */
function validateDependencyDefinitionSql(definition: string, object: Record<string, unknown>, objectKind: DefinitionObjectKind): void {
  if (definition.length === 0 || definition.length > 16 * 1024 * 1024) invalidDependencyDefinition("definition is empty or oversized");
  const schemaName = String(object.schema ?? "");
  const objectName = String(object.name ?? "");
  if (schemaName.length === 0 || objectName.length === 0) invalidDependencyDefinition("carrying object lacks schema or name");
  let statements: readonly DefinitionAstNode[];
  try {
    statements = statementNodes(parsePostgresAst(definition)) as readonly DefinitionAstNode[];
  } catch {
    invalidDependencyDefinition("PostgreSQL v18 parser rejected the definition");
  }
  if (statements.length === 0 || statements.length > 64) invalidDependencyDefinition("definition has an invalid statement count");
  if (objectKind === "function" && statements.length !== 1) invalidDependencyDefinition("function definition must be exactly one CREATE FUNCTION statement");
  let sawCreate = false;
  for (const statement of statements) {
    const entry = astSingleEntry(statement);
    if (entry === undefined) invalidDependencyDefinition("malformed top-level statement node");
    const [kind, node] = entry;
    let valid = false;
    if (objectKind === "type") {
      const typeKind = String(object.kind ?? "");
      if (kind === "CreateEnumStmt" && typeKind === "e") {
        valid = astQualifiedNameMatches(node.typeName, schemaName, objectName) && Array.isArray(node.vals) && node.vals.length !== 0 && node.vals.every((value) => astStringValue(value) !== undefined);
        sawCreate ||= valid;
      } else if (kind === "CompositeTypeStmt" && typeKind === "c") {
        valid = astRangeVarMatches(node.typevar, schemaName, objectName) && Array.isArray(node.coldeflist) && node.coldeflist.length !== 0 && node.coldeflist.every((column) => validateShellColumnDef(column));
        sawCreate ||= valid;
      } else if (kind === "CreateDomainStmt" && typeKind === "d") {
        valid = astQualifiedNameMatches(node.domainname, schemaName, objectName) && isDefinitionAstNode(node.typeName) && (node.constraints === undefined || Array.isArray(node.constraints)) && (node.constraints === undefined || node.constraints.every((constraint) => validateShellConstraint(constraint, new Set(["CONSTR_DEFAULT","CONSTR_NOTNULL","CONSTR_NULL","CONSTR_CHECK"]))));
        sawCreate ||= valid;
      } else if (kind === "AlterOwnerStmt") {
        valid = validateShellAlterTypeOwner(node, schemaName, objectName);
      }
    } else if (objectKind === "sequence") {
      valid = kind === "CreateSeqStmt" && validateShellSequence(node, schemaName, objectName);
      sawCreate ||= valid;
    } else if (objectKind === "function") {
      valid = kind === "CreateFunctionStmt" && validateShellFunction(node, schemaName, objectName);
      sawCreate ||= valid;
    } else if (kind === "CreateStmt") {
      valid = validateShellCreateTable(node, schemaName, objectName);
      sawCreate ||= valid;
    } else if (kind === "AlterTableStmt") {
      valid = validateShellAlterTable(node, schemaName, objectName);
    }
    if (!valid) invalidDependencyDefinition(`${kind} does not match the ${objectKind} shell contract for ${schemaName}.${objectName}`);
  }
  if (!sawCreate) invalidDependencyDefinition("definition lacks its primary CREATE statement");
}

function escapeRegExp(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function textReferencesSchema(text: string, schemaName: string): boolean {
  const escaped = escapeRegExp(schemaName);
  return new RegExp(`(?<![A-Za-z0-9_])${escaped}\\s*\\.|"${escaped}"\\s*\\.`).test(text);
}

function configurationReferencesSchema(configuration: unknown, schemaName: string): boolean {
  if (!Array.isArray(configuration)) return false;
  return configuration.some((entry) => typeof entry === "string" && entry.split(/[=,\s]+/).map((part) => part.replace(/^"|"$/g, "")).includes(schemaName));
}

function validateFunctionEvidence(evidence: Record<string, unknown>, sourceSchema: string): void {
  for (const functionObject of asArray(evidence, "functions")) {
    if (functionObject.contained_in_schema !== true && functionObject.schema !== sourceSchema) continue;
    const body = typeof functionObject.body === "string" ? functionObject.body : "";
    if (body.length === 0) throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.dependencies", "function dependency evidence lacks the complete function body");
    if (textReferencesSchema(body, sourceSchema) || configurationReferencesSchema(functionObject.config, sourceSchema)) {
      throw postgresError("ARTIFACT_FORMAT_UNSUPPORTED", "postgres.schema-restore.dependencies", `function ${String(functionObject.name ?? "<unnamed>")} references the source schema in its body or configuration and cannot be safely retargeted`);
    }
  }
}

function validateDependencyEvidence(evidence: Record<string, unknown>, sourceSchema: string): void {
  const requiredArrays = ["dependencies", "extensions", "types", "functions", "sequences", "sharedReferenceTables", "tables", "ownership", "grants"] as const;
  if (evidence.format !== "postgres-shared-dependencies/v1" || evidence.formatVersion !== 1 || evidence.schema !== sourceSchema || evidence.schemaName !== sourceSchema || requiredArrays.some((key) => !Array.isArray(evidence[key]))) {
    throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.tar", "shared dependency manifest does not match the authenticated schema dump or lacks required fidelity evidence");
  }
  if (toolMajor(String(evidence.pgDumpVersion ?? "")) !== 18 || toolMajor(String(evidence.pgRestoreVersion ?? "")) !== 18) {
    throw postgresError("ARTIFACT_FORMAT_UNSUPPORTED", "postgres.schema-restore.dependencies", "shared dependency manifest lacks pinned PostgreSQL 18 tool evidence");
  }
  for (const extension of asArray(evidence, "extensions")) {
    const name = String(extension.name ?? "");
    const schema = String(extension.schema ?? "");
    const version = String(extension.version ?? "");
    if (name.length === 0 || schema.length === 0 || version.length === 0 || !/^[A-Za-z0-9._+-]+$/.test(version)) {
      throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.dependencies", "extension dependency evidence lacks a complete schema, name, or version");
    }
    if (schema === sourceSchema) {
      throw postgresError("ARTIFACT_FORMAT_UNSUPPORTED", "postgres.schema-restore.dependencies", `extension ${name} is installed inside the tenant schema and cannot be staged as a shared dependency`);
    }
  }
  for (const object of asArray(evidence, "functions")) {
    if (!Array.isArray(object.config) || object.config.some((entry) => typeof entry !== "string")) {
      throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.dependencies", "function dependency evidence lacks complete configuration");
    }
  }
  // Schema-contained objects are recreated by pg_restore itself, so their shell
  // definitions are never replayed and need not be present (Go deletes them);
  // only external shared dependencies require a validated shell definition.
  for (const object of asArray(evidence, "types")) {
    if (typeof object.definition !== "string") {
      if (object.contained_in_schema === true || object.containedInSchema === true) continue;
      throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.dependencies", "type dependency evidence lacks its shell definition");
    }
    validateDependencyDefinitionSql(object.definition, object, "type");
  }
  for (const object of asArray(evidence, "sequences")) {
    if (typeof object.definition !== "string") {
      if (object.contained_in_schema === true || object.containedInSchema === true) continue;
      throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.dependencies", "sequence dependency evidence lacks its shell definition");
    }
    validateDependencyDefinitionSql(object.definition, object, "sequence");
  }
  for (const object of asArray(evidence, "functions")) {
    if (typeof object.definition !== "string") {
      if (object.contained_in_schema === true || object.containedInSchema === true) continue;
      throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.dependencies", "function dependency evidence lacks its definition");
    }
    validateDependencyDefinitionSql(object.definition, object, "function");
  }
  for (const object of asArray(evidence, "sharedReferenceTables")) {
    if (typeof object.definition !== "string") throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.dependencies", "shared reference table dependency evidence lacks its shell definition");
    validateDependencyDefinitionSql(object.definition, object, "shared-reference-table");
  }
  validateFunctionEvidence(evidence, sourceSchema);
}

function normalizeSchemaText(value: unknown, from: string, to: string): unknown {
  if (typeof value === "string") return value === from ? to : value.replaceAll(`${from}.`, `${to}.`).replaceAll(`"${from}".`, `"${to}".`);
  if (Array.isArray(value)) return value.map((entry) => normalizeSchemaText(entry, from, to));
  if (typeof value === "object" && value !== null) return Object.fromEntries(Object.entries(value as Record<string, unknown>).map(([key, entry]) => [key, normalizeSchemaText(entry, from, to)]));
  return value;
}

function evidenceDecimalString(value: unknown): unknown {
  const parsed = evidenceBigInt(value);
  return parsed === undefined ? value : parsed.toString();
}

function evidenceStringArray(value: unknown): readonly string[] {
  return Array.isArray(value) ? value.map((entry) => String(entry)) : [];
}

// Project dependency evidence into the semantic cross-language shape shared with
// the Go implementation. Incidental per-capture keys (oid, composite_attributes,
// required_for_restore, contained_in_schema, shell definitions for pg_restore-owned
// objects) are representation details, not fidelity semantics: both implementations
// delete shell definitions for schema-contained objects and carry function settings
// under the portable config key. Integer-like values are normalized to decimal strings because the
// canonical profile carries int64 as decimal strings in both languages.
function projectTypeEvidence(entry: Record<string, unknown>): Record<string, unknown> {
  const projected: Record<string, unknown> = { schema: entry.schema, name: entry.name, kind: entry.kind, owner: entry.owner };
  const labels = evidenceStringArray(entry.enumLabels);
  if (labels.length !== 0) projected.enumLabels = labels;
  return projected;
}

function projectSequenceEvidence(entry: Record<string, unknown>): Record<string, unknown> {
  return {
    schema: entry.schema, name: entry.name, owner: entry.owner, data_type: entry.data_type, cycle: entry.cycle === true,
    start_value: evidenceDecimalString(entry.start_value), min_value: evidenceDecimalString(entry.min_value), max_value: evidenceDecimalString(entry.max_value),
    increment: evidenceDecimalString(entry.increment), cache_size: evidenceDecimalString(entry.cache_size),
  };
}

function projectFunctionEvidence(entry: Record<string, unknown>): Record<string, unknown> {
  return {
    schema: entry.schema, name: entry.name, owner: entry.owner, language: entry.language,
    security_definer: entry.security_definer === true, volatility: entry.volatility, function_kind: entry.function_kind,
    identity_arguments: entry.identity_arguments, body: entry.body, definition: entry.definition,
    config: evidenceStringArray(entry.config),
  };
}

function comparableEvidence(evidence: Record<string, unknown>, schemaName: string): Record<string, unknown> {
  const contained = (key: string) => asArray(evidence, key).filter((entry) => entry.contained_in_schema === true || entry.containedInSchema === true);
  const tables = asArray(evidence, "tables").map((entry) => ({ schema: entry.schema, table: entry.table, owner: entry.owner, rowCount: evidenceDecimalString(entry.rowCount ?? entry.artifactRowCount ?? "0") }));
  return {
    schemaName,
    tables,
    functions: contained("functions").map(projectFunctionEvidence),
    sequences: contained("sequences").map(projectSequenceEvidence),
    types: contained("types").map(projectTypeEvidence),
    ownership: asArray(evidence, "ownership"),
    grants: asArray(evidence, "grants"),
  };
}

function canonicalComparable(value: unknown): string {
  return canonicalJson(jsonValue(value) as never);
}

function evidenceBigInt(value: unknown): bigint | undefined {
  if (typeof value === "bigint") return value;
  if (typeof value === "number" && Number.isSafeInteger(value)) return BigInt(value);
  if (typeof value === "string" && /^-?\d+$/.test(value)) return BigInt(value);
  return undefined;
}

async function validateStagedSchemaFidelity(connection: PostgresLowLevelConnection, evidence: Record<string, unknown>, stagingSchema: string, sourceSchema: string): Promise<void> {
  const rich = Array.isArray(evidence.tables) && Array.isArray(evidence.grants);
  const stagedEvidence = await captureSchemaDependencyEvidence(connection, stagingSchema, parseTenantKey(String(evidence.tenantKey ?? "00000000-0000-7000-8000-000000000000")), { pgDumpVersion: String(evidence.pgDumpVersion ?? ""), pgRestoreVersion: String(evidence.pgRestoreVersion ?? "") }, true);
  const stagedRows = await connection.query<{ table_name: string; owner: string }>(`SELECT c.relname AS table_name,pg_get_userbyid(c.relowner) AS owner FROM pg_class c JOIN pg_namespace ns ON ns.oid=c.relnamespace WHERE ns.nspname=$1 AND c.relkind IN ('r','p') ORDER BY c.relname`, [stagingSchema]);
  const expectedRows = new Map<string, bigint>();
  for (const table of asArray(evidence, "tables")) {
    const rowCount = evidenceBigInt(table.rowCount ?? table.artifactRowCount);
    if (typeof table.table === "string" && rowCount !== undefined) expectedRows.set(table.table, rowCount);
  }
  for (const row of stagedRows) {
    if (row.owner !== "tenantdb_owner") throw postgresError("RESTORE_FAILED", "postgres.schema-restore.validate", "staged schema contains objects not owned by tenantdb_owner");
    const count = (await connection.query<{ n: bigint }>(`SELECT count(*)::bigint AS n FROM ${quotePostgresQualifiedName(stagingSchema, row.table_name)}`))[0]?.n ?? 0n;
    const expected = expectedRows.get(row.table_name);
    if (expected === undefined || count !== expected) throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.validate", "staged table row count does not match export evidence");
    await connection.query(`SELECT 1 FROM ${quotePostgresQualifiedName(stagingSchema, row.table_name)} WHERE false`);
  }
  const stagedFunctions = await connection.query<{ name: string; body: string; config: readonly string[] | null }>(`SELECT p.proname AS name,p.prosrc AS body,p.proconfig AS config FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname=$1`, [stagingSchema]);
  for (const functionObject of stagedFunctions) {
    if (textReferencesSchema(functionObject.body, sourceSchema) || configurationReferencesSchema(functionObject.config ?? [], sourceSchema)) {
      throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.validate", `staged function ${functionObject.name} still references the source schema in its body or configuration and cannot be safely activated`);
    }
  }
  for (const extension of asArray(evidence, "extensions")) {
    const rows = await connection.query<{ present: boolean }>(`SELECT EXISTS(SELECT 1 FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace WHERE e.extname=$1 AND e.extversion=$2 AND n.nspname=$3) AS present`, [String(extension.name ?? ""), String(extension.version ?? ""), String(extension.schema ?? "")]);
    if (rows[0]?.present !== true) throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.dependencies", "required extension dependency is missing or has an incompatible version/schema");
  }
  for (const object of [...asArray(evidence, "types"), ...asArray(evidence, "sequences"), ...asArray(evidence, "sharedReferenceTables")]) {
    if (object.contained_in_schema === true || object.containedInSchema === true || object.schema === sourceSchema) continue;
    const rows = await connection.query<{ present: boolean }>(`SELECT EXISTS(SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relname=$2) AS present`, [String(object.schema ?? ""), String(object.name ?? "")]);
    if (rows[0]?.present !== true) throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.dependencies", "required shared type/sequence/reference dependency is missing");
  }
  if (!rich) return;
  const expected = normalizeSchemaText(comparableEvidence(evidence, sourceSchema), sourceSchema, stagingSchema);
  const actual = comparableEvidence(stagedEvidence as never, stagingSchema);
  const expectedCanonical = canonicalComparable(expected);
  const actualCanonical = canonicalComparable(actual);
  if (expectedCanonical !== actualCanonical) {
    let divergence = 0;
    while (divergence < Math.min(expectedCanonical.length, actualCanonical.length) && expectedCanonical[divergence] === actualCanonical[divergence]) divergence += 1;
    throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.validate", "staged schema dependency/ownership/grant/type/row-count evidence does not match the authenticated export manifest", false, {
      divergence,
      expected: expectedCanonical.slice(Math.max(0, divergence - 160), divergence + 320),
      actual: actualCanonical.slice(Math.max(0, divergence - 160), divergence + 320),
    });
  }
}

async function withPooledConnection<T>(config: PostgresConnectionConfig, callback: (connection: PostgresLowLevelConnection) => Promise<T>): Promise<T> {
  const pool = createPostgresJsPool(config, { purpose: "operator" });
  const connection = await pool.reserve();
  try { return await callback(connection); } finally {
    connection.release();
    await pool.end().catch(() => undefined);
  }
}

async function createScratchDatabase(config: PostgresConnectionConfig, database: string): Promise<void> {
  await withPooledConnection(configForDatabase(config, decodeURIComponent(new URL(config.url).pathname.slice(1)), "tenantdb-schema-stage-admin"), async (connection) => {
    await connection.execute(`CREATE DATABASE ${quotePostgresIdentifier(database)}`);
  });
}

async function dropScratchDatabase(config: PostgresConnectionConfig, database: string): Promise<void> {
  await withPooledConnection(configForDatabase(config, decodeURIComponent(new URL(config.url).pathname.slice(1)), "tenantdb-schema-stage-cleanup"), async (connection) => {
    await connection.execute(`DROP DATABASE IF EXISTS ${quotePostgresIdentifier(database)} WITH (FORCE)`);
  }).catch(() => undefined);
}

async function installSharedDependencyShells(connection: PostgresLowLevelConnection, evidence: Record<string, unknown>): Promise<void> {
  for (const extension of asArray(evidence, "extensions")) {
    const name = String(extension.name ?? "");
    const schema = String(extension.schema ?? "");
    const version = String(extension.version ?? "");
    await connection.execute(`CREATE SCHEMA IF NOT EXISTS ${quotePostgresIdentifier(schema)}`);
    await connection.execute(`CREATE EXTENSION IF NOT EXISTS ${quotePostgresIdentifier(name)} WITH SCHEMA ${quotePostgresIdentifier(schema)}${version.length === 0 ? "" : ` VERSION ${quoteSqlLiteral(version)}`}`);
  }
  const collections = [
    { key: "types", kind: "type" },
    { key: "sequences", kind: "sequence" },
    { key: "functions", kind: "function" },
    { key: "sharedReferenceTables", kind: "shared-reference-table" },
  ] as const;
  for (const collection of collections) {
    for (const object of asArray(evidence, collection.key)) {
      if (object.contained_in_schema === true || object.containedInSchema === true) continue;
      const schema = String(object.schema ?? "");
      const definition = typeof object.definition === "string" ? object.definition : "";
      if (schema.length === 0 || definition.length === 0) throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.dependencies", "external shared dependency lacks schema or shell definition");
      validateDependencyDefinitionSql(definition, object, collection.kind);
      if (schema !== "public") await connection.execute(`CREATE SCHEMA IF NOT EXISTS ${quotePostgresIdentifier(schema)}`);
      await connection.execute(definition);
    }
  }
}

export async function restorePostgresSchemaDump(
  connection: PostgresLowLevelConnection,
  input: {
    readonly artifact: Uint8Array;
    readonly config: PostgresConnectionConfig;
    readonly targetTenantKey: TenantKey;
    readonly targetSchemaName?: string;
    readonly encryptionMaterial?: Tdba1EncryptionMaterial;
    readonly keyProvider?: KeyProvider;
    readonly publicationState?: RestorePublicationState;
  },
): Promise<{ readonly schemaName: string; readonly stagingSchemaName: string; readonly tablesRestored: number; readonly publicationState: RestorePublicationState; readonly validationEvidenceHash: string; readonly rollbackEvidence: string }> {
  const op = "postgres.schema-restore";
  const plainHeader = plaintextTdba1Header(input.artifact);
  const material = await schemaDecodeMaterial(plainHeader, input);
  const decoded = decodeTdba1Envelope(input.artifact, material === undefined ? {} : { encryptionMaterial: material });
  if (decoded.header.artifactKind !== "postgres-schema-dump" || decoded.header.engine !== "postgres" || decoded.header.isolation !== "postgres-schema") throw postgresError("ARTIFACT_FORMAT_UNSUPPORTED", "postgres.schema-restore.envelope", "artifact kind is not an authenticated postgres-schema-dump");
  const sourceSchema = decoded.header.schemaName;
  if (sourceSchema === undefined) throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.envelope", "schema dump header lacks schemaName");
  const targetSchema = input.targetSchemaName ?? sourceSchema;
  const publicationState = input.publicationState ?? "active";
  if (!RESTORE_PUBLICATION_STATES.includes(publicationState)) throw postgresError("TENANT_STATE_CONFLICT", op, "schema restore publication state must be active, suspended, or archived");
  const targetTenantKey = parseTenantKey(input.targetTenantKey);
  await assertPostgresRestoreNotSuppressed(connection, parseTenantKey(decoded.header.tenantKey ?? targetTenantKey));
  if (targetTenantKey !== parseTenantKey(decoded.header.tenantKey ?? targetTenantKey)) await assertPostgresRestoreNotSuppressed(connection, targetTenantKey);
  const validation = validateTdbtar1Archive(decoded.payload);
  if (validation.entries.length !== 2) throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.tar", "schema artifact must contain exactly schema.dump and shared-dependencies.json");
  const dump = sliceMember(decoded.payload, "schema.dump");
  const dependencies = sliceMember(decoded.payload, "shared-dependencies.json");
  if (new TextDecoder("latin1").decode(dump.slice(0, 5)) !== "PGDMP") throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.tar", "schema.dump is not a PostgreSQL custom-format archive");
  let evidence: Record<string, unknown>;
  try { evidence = JSON.parse(new TextDecoder().decode(dependencies)) as Record<string, unknown>; } catch { throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.tar", "shared dependency manifest is malformed JSON"); }
  validateDependencyEvidence(evidence, sourceSchema);
  const operationHex = randomBytes(16).toString("hex");
  const stagingSchema = `tdb_stage_${operationHex}`;
  const scratchDatabase = `tdb_stage_db_${operationHex}`;
  const operationId = createUuidV7();
  const lifecycleBefore = (await connection.query<{ state: string }>(`SELECT state FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid`, [targetTenantKey]))[0]?.state;
  if (lifecycleBefore === undefined) throw postgresError("TENANT_NOT_FOUND", "postgres.schema-restore.lifecycle", "schema restore target lifecycle row is absent");
  if (!["active", "suspended", "archived", "provisioning", "restoring"].includes(lifecycleBefore)) throw postgresError("TENANT_STATE_CONFLICT", "postgres.schema-restore.lifecycle", `tenant lifecycle state ${lifecycleBefore} does not admit schema restore`);
  if (lifecycleBefore !== "restoring") await transitionPostgresTenantLifecycle(connection, { tenantKey: targetTenantKey, targetState: "restoring", op: "postgres.schema-restore.quiesce" });
  await recordPostgresLifecycleOperation(connection, { operationId, idempotencyKey: `schema-restore:${decoded.header.artifactId}`, tenantKey: targetTenantKey, kind: "restore", state: "running", actorRef: "postgres-control-plane", reason: "schema archive restore", targetTenantState: publicationState, checkpointJson: canonicalJson({ stagingSchema, scratchDatabase, phase: "starting" } as never) });
  const dir = await mkdtemp(path.join(tmpdir(), "tenantdb-pgrestore-"));
  let tablesRestored = 0;
  let validationEvidenceHash = "";
  let failure: unknown;
  try {
    const originalPath = path.join(dir, "schema.dump");
    const stagedPath = path.join(dir, "schema-staged.dump");
    await writeFile(originalPath, dump, { mode: 0o600 });
    assertArchiveTocMatchesSchema(await pgRestoreList(originalPath), sourceSchema);
    const existing = await connection.query<{ present: boolean }>(`SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname=$1) AS present`, [stagingSchema]);
    if (existing[0]?.present === true) throw postgresError("TENANT_STATE_CONFLICT", "postgres.schema-restore.staging", "unique staging schema already exists");
    await createScratchDatabase(input.config, scratchDatabase);
    try {
      const scratchConfig = configForDatabase(input.config, scratchDatabase, "tenantdb-schema-stage");
      await withPooledConnection(scratchConfig, async (scratch) => {
        await installSharedDependencyShells(scratch, evidence);
      });
      await runPgRestore(scratchConfig, originalPath);
      await withPooledConnection(scratchConfig, async (scratch) => {
        const rows = await scratch.query<{ present: boolean }>(`SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname=$1) AS present`, [sourceSchema]);
        if (rows[0]?.present !== true) throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.scratch", "pg_restore did not create the authenticated source schema in the scratch database");
        await scratch.execute(`ALTER SCHEMA ${quotePostgresIdentifier(sourceSchema)} RENAME TO ${quotePostgresIdentifier(stagingSchema)}`);
      });
      await runPgDump(scratchConfig, stagingSchema, stagedPath);
    } finally {
      await dropScratchDatabase(input.config, scratchDatabase);
    }
    await runPgRestore(input.config, stagedPath);
    await validateStagedSchemaFidelity(connection, evidence, stagingSchema, sourceSchema);
    const tableRows = await connection.query<{ table_name: string }>(`SELECT c.relname AS table_name FROM pg_class c JOIN pg_namespace ns ON ns.oid=c.relnamespace WHERE ns.nspname=$1 AND c.relkind IN ('r','p') ORDER BY c.relname`, [stagingSchema]);
    tablesRestored = tableRows.length;
    validationEvidenceHash = createHash("sha256").update(canonicalComparable(normalizeSchemaText(comparableEvidence(evidence, sourceSchema), sourceSchema, stagingSchema))).digest("hex");
    await connection.execute("BEGIN");
    try {
      await connection.execute(`SELECT pg_advisory_xact_lock($1::bigint)`, [tenantLifecycleAdvisoryLockKey(targetTenantKey).toString()]);
      const lifecycleRows = await connection.query<{ state: string }>(`SELECT state FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid FOR UPDATE`, [targetTenantKey]);
      if (lifecycleRows[0]?.state !== "restoring") throw postgresError("TENANT_STATE_CONFLICT", "postgres.schema-restore.lifecycle", "tenant lifecycle changed out of restoring before publication");
      await connection.execute(`DROP SCHEMA IF EXISTS ${quotePostgresIdentifier(targetSchema)} CASCADE`);
      await connection.execute(`ALTER SCHEMA ${quotePostgresIdentifier(stagingSchema)} RENAME TO ${quotePostgresIdentifier(targetSchema)}`);
      await connection.execute(`UPDATE tenantdb_control.tenant_lifecycle SET state=$2,lifecycle_generation=CASE WHEN state='provisioning' THEN lifecycle_generation+1 ELSE lifecycle_generation END,record_version=record_version+1,updated_at=now() WHERE tenant_key=$1::uuid AND state='restoring'`, [targetTenantKey, publicationState]);
      await connection.execute(`UPDATE tenantdb_control.lifecycle_operations SET state='completed',checkpoint_json=$2,completed_at=now(),record_version=record_version+1,updated_at=now() WHERE operation_id=$1::uuid`, [operationId, canonicalJson({ stagingSchema, scratchDatabase, phase: "published", validationEvidenceHash, rollbackEvidence: "target schema untouched until single publication transaction" } as never)]);
      await emitPostgresControlAuditEvent(connection, { eventType: "postgres.restore.schema-dump", actorRef: "postgres-control-plane", outcome: "success", tenantKey: targetTenantKey, operationId, artifactId: decoded.header.artifactId, evidenceHash: validationEvidenceHash });
      await connection.execute("COMMIT");
    } catch (error) {
      await connection.execute("ROLLBACK").catch(() => 0n);
      throw error;
    }
  } catch (error) {
    failure = error;
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
  if (failure !== undefined) {
    await connection.execute(`DROP SCHEMA IF EXISTS ${quotePostgresIdentifier(stagingSchema)} CASCADE`).catch(() => 0n);
    await recordPostgresLifecycleOperation(connection, { idempotencyKey: `schema-restore-failed:${decoded.header.artifactId}:${operationId}`, tenantKey: targetTenantKey, kind: "restore", state: "failed", actorRef: "postgres-control-plane", reason: "schema archive restore failed before publication", targetTenantState: publicationState, checkpointJson: canonicalJson({ stagingSchema, scratchDatabase, phase: "rolled-back", rollbackEvidence: "target schema was not mutated before the publication transaction" } as never) }).catch(() => undefined);
    if (["active", "suspended", "archived"].includes(lifecycleBefore)) await transitionPostgresTenantLifecycle(connection, { tenantKey: targetTenantKey, targetState: lifecycleBefore as never, op: "postgres.schema-restore.restore-prior-state" }).catch(() => undefined);
    throw failure;
  }
  return { schemaName: targetSchema, stagingSchemaName: stagingSchema, tablesRestored, publicationState, validationEvidenceHash, rollbackEvidence: "target schema untouched until the single locked publication transaction; staging schema and scratch database are dropped on failure" };
}
