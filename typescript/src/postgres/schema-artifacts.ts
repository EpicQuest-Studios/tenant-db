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
    `SELECT n.nspname AS schema,t.typname AS name,t.typtype AS kind,pg_get_userbyid(t.typowner) AS owner,(n.nspname=$1) AS contained_in_schema,true AS required_for_restore,
       (SELECT coalesce(jsonb_agg(e.enumlabel ORDER BY e.enumsortorder),'[]'::jsonb) FROM pg_enum e WHERE e.enumtypid=t.oid) AS enum_labels,
       (SELECT coalesce(jsonb_agg(jsonb_build_object('name',a.attname,'type',format_type(a.atttypid,a.atttypmod)) ORDER BY a.attnum),'[]'::jsonb) FROM pg_attribute a WHERE a.attrelid=t.typrelid AND a.attnum>0 AND NOT a.attisdropped) AS composite_attributes
     FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace
     WHERE n.nspname IN ($1,'public') AND t.typtype IN ('e','c','d') AND NOT EXISTS(SELECT 1 FROM pg_class c WHERE c.reltype=t.oid)
     ORDER BY n.nspname,t.typname`, [schemaName])).map((row) => {
    const object = jsonObject(row);
    if (object.enum_labels !== undefined) {
      object.enumLabels = object.enum_labels;
      delete object.enum_labels;
    }
    // Empty composite attribute evidence is semantically identical to its
    // absence for enums/domains and is omitted by the Go producer. Keep the
    // cross-language portable shape canonical rather than database-noise-shaped.
    if (Array.isArray(object.composite_attributes) && object.composite_attributes.length === 0) delete object.composite_attributes;
    return object;
  });
  const functions = (await connection.query<Record<string, unknown>>(
    `SELECT n.nspname AS schema,p.proname AS name,pg_get_function_identity_arguments(p.oid) AS identity_arguments,pg_get_userbyid(p.proowner) AS owner,l.lanname AS language,p.prosecdef AS security_definer,p.provolatile::text AS volatility,p.prokind::text AS function_kind,(n.nspname=$1) AS contained_in_schema,true AS required_for_restore,p.prosrc AS body,coalesce(p.proconfig,'{}'::text[]) AS config,pg_get_functiondef(p.oid) AS definition
     FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace JOIN pg_language l ON l.oid=p.prolang
     WHERE n.nspname IN ($1,'public') AND p.prokind IN ('f','p') ORDER BY n.nspname,p.proname,identity_arguments`, [schemaName])).map(jsonObject);
  const sequences = (await connection.query<Record<string, unknown>>(
    `SELECT s.schemaname AS schema,s.sequencename AS name,s.data_type::text,s.start_value,s.min_value,s.max_value,s.increment_by,s.cache_size,s.cycle,pg_get_userbyid(c.relowner) AS owner,(s.schemaname=$1) AS contained_in_schema,true AS required_for_restore
     FROM pg_sequences s JOIN pg_namespace n ON n.nspname=s.schemaname JOIN pg_class c ON c.relnamespace=n.oid AND c.relname=s.sequencename AND c.relkind='S'
     WHERE s.schemaname IN ($1,'public') ORDER BY s.schemaname,s.sequencename`, [schemaName])).map(jsonObject);
  const sharedReferenceTables = (await connection.query<Record<string, unknown>>(
    `SELECT DISTINCT refns.nspname AS schema,refcls.relname AS name,pg_get_userbyid(refcls.relowner) AS owner,true AS required_for_restore
     FROM pg_constraint con JOIN pg_class child ON child.oid=con.conrelid JOIN pg_namespace childns ON childns.oid=child.relnamespace
     JOIN pg_class refcls ON refcls.oid=con.confrelid JOIN pg_namespace refns ON refns.oid=refcls.relnamespace
     WHERE con.contype='f' AND childns.nspname=$1 AND refns.nspname<>$1 ORDER BY 1,2`, [schemaName])).map(jsonObject);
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
  for (const object of [...sequences, ...functions, ...types]) if (object.contained_in_schema === true) ownership.push({ kind: "object", schema: object.schema!, name: object.name!, owner: object.owner! });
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
    quiescence: { mode: quiesced ? "archiving-exclusive-lifecycle-lock" : "declared-consistent-dump" },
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
    await execFileAsync(pgDump.path, [...pgArgs(config), "--format=custom", "--no-password", "--schema", input.schemaName, "--file", file], { env: pgEnv(config), maxBuffer: 16 * 1024 * 1024 });
    const dumpPayload = new Uint8Array(await readFile(file));
    if (new TextDecoder("latin1").decode(dumpPayload.slice(0, 5)) !== "PGDMP") throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-export.dump", "pg_dump did not produce a PostgreSQL custom-format archive");
    const evidence = await captureSchemaDependencyEvidence(connection, input.schemaName, tenantKey, tools, quiesced);
    const dependencies = await dependencyManifest(connection, input.schemaName);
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
    await connection.execute(
      `INSERT INTO tenantdb_control.artifact_catalog(artifact_id,tenant_key,purpose,state,locator_uri,manifest_sha256,retention_class,validated_at)
       VALUES($1,$2::uuid,$3,'available',$4,$5,'tenant-data',now()) ON CONFLICT(artifact_id) DO NOTHING`,
      [manifest.artifactId, tenantKey, manifest.purpose ?? "archive", `tenantdb-artifact://${manifest.artifactId}`, sha256(new TextEncoder().encode(canonicalTdba1HeaderJson(manifest)))],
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

function validateDependencyEvidence(evidence: Record<string, unknown>, sourceSchema: string): void {
  if (evidence.format !== "postgres-shared-dependencies/v1" || evidence.schemaName !== sourceSchema || !Array.isArray(evidence.dependencies)) {
    throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.tar", "shared dependency manifest does not match the authenticated schema dump");
  }
  for (const extension of asArray(evidence, "extensions")) {
    if (extension.schema === sourceSchema) {
      throw postgresError("ARTIFACT_FORMAT_UNSUPPORTED", "postgres.schema-restore.dependencies", `extension ${String(extension.name)} is installed inside the tenant schema and cannot be staged as a shared dependency`);
    }
  }
}

function normalizeSchemaText(value: unknown, from: string, to: string): unknown {
  if (typeof value === "string") return value === from ? to : value.replaceAll(`${from}.`, `${to}.`).replaceAll(`"${from}".`, `"${to}".`);
  if (Array.isArray(value)) return value.map((entry) => normalizeSchemaText(entry, from, to));
  if (typeof value === "object" && value !== null) return Object.fromEntries(Object.entries(value as Record<string, unknown>).map(([key, entry]) => [key, normalizeSchemaText(entry, from, to)]));
  return value;
}

function comparableEvidence(evidence: Record<string, unknown>, schemaName: string): Record<string, unknown> {
  const contained = (key: string) => asArray(evidence, key).filter((entry) => entry.contained_in_schema === true || entry.containedInSchema === true);
  const tables = asArray(evidence, "tables").map((entry) => ({ schema: entry.schema, table: entry.table, owner: entry.owner, rowCount: String(entry.rowCount ?? entry.artifactRowCount ?? "0") }));
  return { schemaName, tables, functions: contained("functions"), sequences: contained("sequences"), types: contained("types"), grants: asArray(evidence, "grants") };
}

function canonicalComparable(value: unknown): string {
  return canonicalJson(jsonValue(value) as never);
}

async function validateStagedSchemaFidelity(connection: PostgresLowLevelConnection, evidence: Record<string, unknown>, stagingSchema: string, sourceSchema: string): Promise<void> {
  const rich = Array.isArray(evidence.tables) && Array.isArray(evidence.grants);
  const stagedEvidence = await captureSchemaDependencyEvidence(connection, stagingSchema, parseTenantKey(String(evidence.tenantKey ?? "00000000-0000-7000-8000-000000000000")), { pgDumpVersion: String(evidence.pgDumpVersion ?? ""), pgRestoreVersion: String(evidence.pgRestoreVersion ?? "") }, true);
  const stagedRows = await connection.query<{ table_name: string; owner: string }>(`SELECT c.relname AS table_name,pg_get_userbyid(c.relowner) AS owner FROM pg_class c JOIN pg_namespace ns ON ns.oid=c.relnamespace WHERE ns.nspname=$1 AND c.relkind IN ('r','p') ORDER BY c.relname`, [stagingSchema]);
  const expectedRowCount = new Map(asArray(evidence, "tables").map((table) => [String(table.table ?? ""), BigInt(String(table.rowCount ?? table.artifactRowCount ?? "0"))]));
  for (const row of stagedRows) {
    if (row.owner !== "tenantdb_owner") throw postgresError("RESTORE_FAILED", "postgres.schema-restore.validate", "staged schema contains objects not owned by tenantdb_owner");
    const count = (await connection.query<{ n: bigint }>(`SELECT count(*)::bigint AS n FROM ${quotePostgresQualifiedName(stagingSchema, row.table_name)}`))[0]?.n ?? 0n;
    const expected = expectedRowCount.get(row.table_name);
    if (expected === undefined || count !== expected) throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.validate", "schema artifact row-count fidelity does not match the authenticated export evidence");
    await connection.query(`SELECT 1 FROM ${quotePostgresQualifiedName(stagingSchema, row.table_name)} WHERE false`);
  }
  const unsafeFunctions = await connection.query<{ n: bigint }>(`SELECT count(*)::bigint AS n FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname=$1 AND strpos(p.prosrc,$2)>0`, [stagingSchema, sourceSchema]);
  if ((unsafeFunctions[0]?.n ?? 0n) !== 0n) throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.validate", "staged function bodies still reference the source schema and cannot be safely activated");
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

async function installSharedExtensions(connection: PostgresLowLevelConnection, evidence: Record<string, unknown>): Promise<void> {
  for (const extension of asArray(evidence, "extensions")) {
    const name = String(extension.name ?? "");
    const schema = String(extension.schema ?? "");
    const version = String(extension.version ?? "");
    if (name.length === 0 || schema.length === 0) throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.dependencies", "extension dependency lacks name or schema");
    await connection.execute(`CREATE SCHEMA IF NOT EXISTS ${quotePostgresIdentifier(schema)}`);
    await connection.execute(`CREATE EXTENSION IF NOT EXISTS ${quotePostgresIdentifier(name)} WITH SCHEMA ${quotePostgresIdentifier(schema)}${version.length === 0 ? "" : ` VERSION ${quoteSqlLiteral(version)}`}`);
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
        await installSharedExtensions(scratch, evidence);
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
