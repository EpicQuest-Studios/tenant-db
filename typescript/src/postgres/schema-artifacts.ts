import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { access, mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { createUuidV7, parseTenantKey, type TenantKey } from "../core/ids.js";
import type { SharedDependencyEntry, TenantArtifactManifestHeader } from "../core/records.js";
import { canonicalTdba1HeaderJson, decodeTdba1Envelope, encodeTdba1Envelope, type Tdba1EncryptionMaterial } from "../core/tdba1.js";
import { buildTdbtar1Archive, validateTdbtar1Archive } from "../core/tdbtar1.js";
import { randomBytes } from "node:crypto";
import type { PostgresLowLevelConnection } from "./driver.js";
import { assertPostgresRestoreNotSuppressed, quiescePostgresTenant } from "./control.js";
import { postgresError, quotePostgresIdentifier, tenantLifecycleAdvisoryLockKey } from "./keys.js";
import type { PostgresConnectionConfig } from "./types.js";

const execFileAsync = promisify(execFile);
const sha256 = (data: Uint8Array) => createHash("sha256").update(data).digest("hex");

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

/** Resolve a PostgreSQL 18-compatible client binary.  A bare PATH command is not
 * trusted on development hosts because libpq/homebrew often mixes psql/pg_restore
 * 17 with pg_dump 18; when that happens, prefer the sibling of the resolved
 * PostgreSQL 18 pg_dump installation and common versioned homebrew locations. */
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

async function dependencyManifest(connection: PostgresLowLevelConnection, schemaName: string): Promise<readonly SharedDependencyEntry[]> {
  const rows = await connection.query<Record<string, unknown>>(
    `SELECT 'sequence' AS kind, c.relname AS name, pg_get_userbyid(c.relowner) AS owner, NULL::text AS version, jsonb_build_object('owner',pg_get_userbyid(c.relowner),'grantees',coalesce((SELECT jsonb_agg(jsonb_build_object('grantee',pg_get_userbyid(a.grantee),'privileges',a.privilege_type)) FROM aclexplode(c.relacl) a),'[]'::jsonb)) AS metadata
     FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relkind='S'
     UNION ALL SELECT 'function', p.proname, pg_get_userbyid(p.proowner), NULL, jsonb_build_object('owner',pg_get_userbyid(p.proowner),'identityArguments',pg_get_function_identity_arguments(p.oid),'grantees',coalesce((SELECT jsonb_agg(jsonb_build_object('grantee',pg_get_userbyid(a.grantee),'privileges',a.privilege_type)) FROM aclexplode(p.proacl) a),'[]'::jsonb)) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname=$1
     UNION ALL SELECT 'type', t.typname, pg_get_userbyid(t.typowner), NULL, jsonb_build_object('owner',pg_get_userbyid(t.typowner)) FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace WHERE n.nspname=$1 AND t.typtype IN ('e','c')
     UNION ALL SELECT 'extension', e.extname, 'internal', e.extversion, jsonb_build_object('owner','internal','schema',(SELECT nspname FROM pg_namespace WHERE oid=e.extnamespace)) FROM pg_extension e WHERE e.extname <> 'plpgsql'
     ORDER BY 1,2`,
    [schemaName],
  );
  return rows.map((row) => ({ kind: row.kind as never, name: String(row.name), ownership: row.kind === "extension" ? "shared" : "tenant", ...(row.version === null || row.version === undefined ? {} : { version: String(row.version) }), requiredForRestore: true, metadata: row.metadata as never }));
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
  let priorLifecycleState: string | undefined;
  if (input.quiesce === true) {
    priorLifecycleState = (await connection.query<{state:string}>(`SELECT state FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid`, [tenantKey]))[0]?.state;
    if (priorLifecycleState === undefined) throw postgresError("TENANT_NOT_FOUND", "postgres.schema-export.quiesce", "schema export tenant lifecycle row is absent");
    if (!["active", "suspended"].includes(priorLifecycleState)) throw postgresError("TENANT_STATE_CONFLICT", "postgres.schema-export.quiesce", `tenant lifecycle state ${priorLifecycleState} does not admit exclusive schema export`);
    await quiescePostgresTenant(connection, { tenantKey, currentState: priorLifecycleState as never, targetState: "archiving", op: "postgres.schema-export.quiesce" });
  }
  const tools = await assertPostgresDumpTooling(config, input.pgDumpPath ?? "pg_dump");
  const dir = await mkdtemp(path.join(tmpdir(), "tenantdb-pgdump-"));
  try {
    const file = path.join(dir, "schema.dump");
    const pgDump = await resolvePostgresClientTool("pg_dump", input.pgDumpPath);
    const args = [...pgArgs(config), "--format=custom", "--schema-only", "--no-password", "--schema", input.schemaName, "--file", file];
    await execFileAsync(pgDump.path, args, { env: pgEnv(config), maxBuffer: 16 * 1024 * 1024 });
    const dumpPayload = new Uint8Array(await readFile(file));
    if (new TextDecoder("latin1").decode(dumpPayload.slice(0, 5)) !== "PGDMP") throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-export.dump", "pg_dump did not produce a PostgreSQL custom-format archive");
    const dependencies = await dependencyManifest(connection, input.schemaName);
    const sharedJson = new TextEncoder().encode(JSON.stringify({ format: "postgres-shared-dependencies/v1", schemaName: input.schemaName, dependencies }, null, 0));
    const payload = buildTdbtar1Archive([
      { name: "schema.dump", data: dumpPayload },
      { name: "shared-dependencies.json", data: sharedJson },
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
       VALUES($1,$2::uuid,$3,'available',$4,$5,'tenant-data',now())
       ON CONFLICT(artifact_id) DO NOTHING`,
      [manifest.artifactId, tenantKey, manifest.purpose ?? "archive", `tenantdb-artifact://${manifest.artifactId}`, sha256(new TextEncoder().encode(canonicalTdba1HeaderJson(manifest)))],
    );
    return { artifact: encoded.bytes, manifest, pgDumpVersion: tools.pgDumpVersion };
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

function sliceMember(payload: Uint8Array, name: string): Uint8Array {
  const entry = validateTdbtar1Archive(payload).entries.find((candidate) => candidate.name === name);
  if (entry === undefined) throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.tar", `schema artifact lacks ${name}`);
  return payload.slice(entry.dataOffset, entry.dataOffset + entry.byteLength);
}

function replaceFixedLengthSchemaToken(dump: Uint8Array, source: string, staging: string): Uint8Array {
  const sourceBytes = new TextEncoder().encode(source);
  const stagingBytes = new TextEncoder().encode(staging);
  if (sourceBytes.length !== stagingBytes.length) throw postgresError("ARTIFACT_FORMAT_UNSUPPORTED", "postgres.schema-restore.transform", "staging schema token length does not match source schema token length");
  const out = new Uint8Array(dump);
  let replacements = 0;
  outer: for (let index = 0; index + sourceBytes.length <= out.length; index += 1) {
    for (let offset = 0; offset < sourceBytes.length; offset += 1) if (out[index + offset] !== sourceBytes[offset]) continue outer;
    out.set(stagingBytes, index);
    replacements += 1;
    index += sourceBytes.length - 1;
  }
  if (replacements === 0) throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.transform", "custom archive does not contain the authenticated source schema token");
  return out;
}

async function runPgRestore(config: PostgresConnectionConfig, archivePath: string): Promise<void> {
  const restore = await resolvePostgresClientTool("pg_restore");
  const url = new URL(config.url);
  const args = ["--host", url.hostname, "--port", url.port || "5432", "--username", decodeURIComponent(url.username), "--dbname", decodeURIComponent(url.pathname.slice(1)), "--no-password", "--single-transaction", "--exit-on-error", archivePath];
  try {
    await execFileAsync(restore.path, args, { env: pgEnv(config), maxBuffer: 16 * 1024 * 1024 });
  } catch (error) {
    throw postgresError("RESTORE_FAILED", "postgres.schema-restore.pg_restore", `pg_restore staging restore failed: ${error instanceof Error ? error.message.slice(0, 512) : String(error)}`);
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
  },
): Promise<{ readonly schemaName: string; readonly stagingSchemaName: string; readonly tablesRestored: number }> {
  const decoded = decodeTdba1Envelope(input.artifact, input.encryptionMaterial === undefined ? {} : { encryptionMaterial: input.encryptionMaterial });
  if (decoded.header.artifactKind !== "postgres-schema-dump") throw postgresError("ARTIFACT_FORMAT_UNSUPPORTED", "postgres.schema-restore.envelope", "artifact kind is not postgres-schema-dump");
  const sourceSchema = decoded.header.schemaName;
  if (sourceSchema === undefined) throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.envelope", "schema dump header lacks schemaName");
  const targetSchema = input.targetSchemaName ?? sourceSchema;
  const tokenLength = new TextEncoder().encode(sourceSchema).length - "tdb_stage_".length;
  if (tokenLength < 16 || tokenLength > 32 || tokenLength % 2 !== 0) throw postgresError("ARTIFACT_FORMAT_UNSUPPORTED", "postgres.schema-restore.transform", "source schema name cannot be staged under a same-length tdb_stage_<opHex> token");
  const staging = `tdb_stage_${randomBytes(tokenLength / 2).toString("hex")}`;
  await assertPostgresRestoreNotSuppressed(connection, parseTenantKey(decoded.header.tenantKey ?? input.targetTenantKey));
  const validation = validateTdbtar1Archive(decoded.payload);
  if (validation.entries.length !== 2) throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.tar", "schema artifact must contain exactly schema.dump and shared-dependencies.json");
  const dump = sliceMember(decoded.payload, "schema.dump");
  const dependencies = sliceMember(decoded.payload, "shared-dependencies.json");
  if (new TextDecoder("latin1").decode(dump.slice(0, 5)) !== "PGDMP") throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.tar", "schema.dump is not a PostgreSQL custom-format archive");
  const deparsed = JSON.parse(new TextDecoder().decode(dependencies)) as { schemaName?: unknown; dependencies?: unknown };
  if (deparsed.schemaName !== sourceSchema || !Array.isArray(deparsed.dependencies)) throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.tar", "shared dependency manifest does not match the authenticated schema dump");
  // pg_restore intentionally has no schema-remap flag.  We therefore perform a
  // structured artifact transformation before restore: choose a same-length
  // tdb_stage_<opHex> token and rewrite exact schema-token bytes in the custom
  // archive, never applying SQL regular expressions or piping generated SQL through
  // psql.  Schema-only custom archives carry object definitions in the archive TOC;
  // equal-length replacement preserves every internal offset exactly.
  const transformed = replaceFixedLengthSchemaToken(dump, sourceSchema, staging);
  await connection.execute(`DROP SCHEMA IF EXISTS ${quotePostgresIdentifier(staging)} CASCADE`).catch(() => 0n);
  const restoreDir = await mkdtemp(path.join(tmpdir(), "tenantdb-pgrestore-"));
  try {
    const transformedPath = path.join(restoreDir, "schema.dump");
    await writeFile(transformedPath, transformed, { mode: 0o600 });
    await runPgRestore(input.config, transformedPath);
  } finally { await rm(restoreDir, { recursive: true, force: true }); }
  try {
    const tables = await connection.query<{ n: bigint }>(`SELECT count(*)::bigint AS n FROM pg_class c JOIN pg_namespace ns ON ns.oid=c.relnamespace WHERE ns.nspname=$1 AND c.relkind IN ('r','p')`, [staging]);
    const tableRows = await connection.query<{ table_name: string }>(`SELECT c.relname AS table_name FROM pg_class c JOIN pg_namespace ns ON ns.oid=c.relnamespace WHERE ns.nspname=$1 AND c.relkind IN ('r','p')`, [staging]);
    const badOwners = await connection.query<{n:bigint}>(`SELECT count(*)::bigint AS n FROM pg_class c JOIN pg_namespace ns ON ns.oid=c.relnamespace WHERE ns.nspname=$1 AND c.relkind IN ('r','p') AND pg_get_userbyid(c.relowner)<>'tenantdb_owner'`,[staging]);
    if ((badOwners[0]?.n ?? 0n) !== 0n) throw postgresError("RESTORE_FAILED", "postgres.schema-restore.validate", "staged schema contains objects not owned by tenantdb_owner");
    // Validate every staged table is readable before activation; activation itself is a
    // single transactional DDL boundary below, so a failure cannot half-overwrite target.
    for (const row of tableRows) await connection.query(`SELECT 1 FROM ${quotePostgresIdentifier(staging)}.${quotePostgresIdentifier(row.table_name)} WHERE false`);
    await connection.execute("BEGIN");
    try {
      await connection.execute(`SELECT pg_advisory_xact_lock($1::bigint)`, [tenantLifecycleAdvisoryLockKey(parseTenantKey(input.targetTenantKey))]);
      const lifecycleRows = await connection.query<{ state: string }>(`SELECT state FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid FOR UPDATE`, [input.targetTenantKey]);
      const lifecycleState = lifecycleRows[0]?.state;
      if (lifecycleState === undefined) throw postgresError("TENANT_NOT_FOUND", "postgres.schema-restore.lifecycle", "schema restore target lifecycle row is absent");
      if (!["active", "provisioning", "restoring"].includes(lifecycleState)) throw postgresError("TENANT_STATE_CONFLICT", "postgres.schema-restore.lifecycle", `tenant lifecycle state ${lifecycleState} does not admit schema restore`);
      await connection.execute(`DROP SCHEMA IF EXISTS ${quotePostgresIdentifier(targetSchema)} CASCADE`);
      await connection.execute(`ALTER SCHEMA ${quotePostgresIdentifier(staging)} RENAME TO ${quotePostgresIdentifier(targetSchema)}`);
      await connection.execute("COMMIT");
    } catch (error) {
      await connection.execute("ROLLBACK").catch(() => 0n);
      throw error;
    }
    return { schemaName: targetSchema, stagingSchemaName: staging, tablesRestored: Number(tables[0]?.n ?? 0n) };
  } catch (error) {
    await connection.execute(`DROP SCHEMA IF EXISTS ${quotePostgresIdentifier(staging)} CASCADE`).catch(() => 0n);
    throw error;
  }
}
