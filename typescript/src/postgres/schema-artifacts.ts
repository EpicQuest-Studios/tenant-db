import { execFile, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { access, mkdtemp, readFile, realpath, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { createUuidV7, parseTenantKey, type TenantKey } from "../core/ids.js";
import type { SharedDependencyEntry, TenantArtifactManifestHeader } from "../core/records.js";
import { decodeTdba1Envelope, encodeTdba1Envelope, type Tdba1EncryptionMaterial } from "../core/tdba1.js";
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
  try {
    const [dump, restore] = await Promise.all([
      execFileAsync(pgDumpPath, ["--version"], { env: { ...process.env } }),
      execFileAsync(pgRestorePath, ["--version"], { env: { ...process.env } }),
    ]);
    const pgDumpVersion = dump.stdout.trim();
    const pgRestoreVersion = restore.stdout.trim();
    const major = (value: string) => Number(/(\d+)/.exec(value)?.[1] ?? 0);
    if (major(pgDumpVersion) < 18) throw postgresError("ARTIFACT_FORMAT_UNSUPPORTED", "postgres.schema-export.tools", "pg_dump major version must be PostgreSQL 18-compatible");
    void config;
    return { pgDumpVersion, pgRestoreVersion };
  } catch (error) {
    if (error instanceof Error && "code" in error) throw postgresError("BACKUP_FAILED", "postgres.schema-export.tools", "pg_dump/pg_restore tooling is not executable");
    throw error;
  }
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
    `SELECT 'sequence' AS kind, c.relname AS name FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relkind='S'
     UNION ALL SELECT 'function', p.proname FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname=$1
     UNION ALL SELECT 'type', t.typname FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace WHERE n.nspname=$1 AND t.typtype IN ('e','c')
     UNION ALL SELECT 'extension', e.extname FROM pg_extension e WHERE e.extname <> 'plpgsql'`,
    [schemaName],
  );
  return rows.map((row) => ({ kind: row.kind as never, name: String(row.name), ownership: "tenant", requiredForRestore: true }));
}


async function runPsql(config: PostgresConnectionConfig, sql: string, explicitPsqlPath?: string): Promise<void> {
  const psql = await resolvePostgresClientTool("psql", explicitPsqlPath);
  const url = new URL(config.url);
  const args = ["--host", url.hostname, "--port", url.port || "5432", "--username", decodeURIComponent(url.username), "--dbname", decodeURIComponent(url.pathname.slice(1)), "--no-password", "--single-transaction", "--set", "ON_ERROR_STOP=1"];
  await new Promise<void>((resolve, reject) => {
    const child = spawn(psql.path, args, { env: pgEnv(config), stdio: ["pipe", "pipe", "pipe"] });
    let stderr = "";
    child.stderr.on("data", (chunk) => { stderr += String(chunk); });
    child.on("error", () => reject(postgresError("RESTORE_FAILED", "postgres.schema-restore.psql", "psql tooling is not executable")));
    child.on("close", (code) => code === 0 ? resolve() : reject(postgresError("RESTORE_FAILED", "postgres.schema-restore.psql", `psql staging restore failed: ${stderr.slice(0, 512)}`)));
    child.stdin.end(Buffer.from(sql));
  });
}

function rewriteDumpSchema(sql: string, source: string, staging: string): string {
  // Rewrite only SQL command regions. COPY data lines are client-data payloads, not SQL,
  // and may legitimately contain bytes equal to the tenant schema token; they must never
  // be mutated by staging rewrite.
  const rewriteSqlRegion = (region: string) => region
    .replaceAll(`"${source}".`, `"${staging}".`)
    .replaceAll(`"${source}"`, `"${staging}"`)
    .replaceAll(`${source}.`, `${staging}.`)
    .replaceAll(`SCHEMA IF NOT EXISTS ${source}`, `SCHEMA IF NOT EXISTS ${staging}`)
    .replaceAll(`SCHEMA ${source}`, `SCHEMA ${staging}`);
  const lines = sql.split(/(?<=\n)/);
  let inCopyData = false;
  return lines.map((line) => {
    if (inCopyData) {
      if (line.trimEnd() === "\\.") inCopyData = false;
      return line;
    }
    const rewritten = rewriteSqlRegion(line);
    if (/^COPY\s+/i.test(line) && /\bFROM\s+stdin\s*;?\s*$/i.test(line.trimEnd())) inCopyData = true;
    return rewritten;
  }).join("");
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
  if (input.quiesce === true) await quiescePostgresTenant(connection, { tenantKey, targetState: "archiving", op: "postgres.schema-export.quiesce" });
  const tools = await assertPostgresDumpTooling(config, input.pgDumpPath ?? "pg_dump");
  const dir = await mkdtemp(path.join(tmpdir(), "tenantdb-pgdump-"));
  try {
    const file = path.join(dir, "schema.sql");
    const pgDump = await resolvePostgresClientTool("pg_dump", input.pgDumpPath);
    const args = [...pgArgs(config), "--format=p", "--no-owner", "--no-privileges", "--no-password", "--schema", input.schemaName, "--file", file];
    await execFileAsync(pgDump.path, args, { env: pgEnv(config), maxBuffer: 16 * 1024 * 1024 });
    const payload = new Uint8Array(await readFile(file));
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
      sharedDependencyManifest: await dependencyManifest(connection, input.schemaName),
      payloadMediaType: "application/sql; variant=postgresql-pg_dump",
      compression: "none",
      ...(input.encryption === undefined ? {} : { encryption: input.encryption }),
      payloadByteLength: BigInt(payload.length),
      ...(encrypted ? {} : { payloadSha256: sha256(payload) }),
      createdAt: new Date().toISOString() as never,
    };
    const encoded = encodeTdba1Envelope(manifest, payload, { ...(input.encryptionMaterial === undefined ? {} : { encryptionMaterial: input.encryptionMaterial }) });
    return { artifact: encoded.bytes, manifest, pgDumpVersion: tools.pgDumpVersion };
  } finally {
    await rm(dir, { recursive: true, force: true });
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
    readonly psqlPath?: string;
  },
): Promise<{ readonly schemaName: string; readonly stagingSchemaName: string; readonly tablesRestored: number }> {
  const decoded = decodeTdba1Envelope(input.artifact, input.encryptionMaterial === undefined ? {} : { encryptionMaterial: input.encryptionMaterial });
  if (decoded.header.artifactKind !== "postgres-schema-dump") throw postgresError("ARTIFACT_FORMAT_UNSUPPORTED", "postgres.schema-restore.envelope", "artifact kind is not postgres-schema-dump");
  const sourceSchema = decoded.header.schemaName;
  if (sourceSchema === undefined) throw postgresError("ARTIFACT_CORRUPT", "postgres.schema-restore.envelope", "schema dump header lacks schemaName");
  const targetSchema = input.targetSchemaName ?? sourceSchema;
  const staging = `tdb_stage_${createUuidV7().replaceAll("-", "").slice(0, 16)}`;
  await assertPostgresRestoreNotSuppressed(connection, parseTenantKey(decoded.header.tenantKey ?? input.targetTenantKey));
  const sql = `SET ROLE tenantdb_owner;\n${rewriteDumpSchema(new TextDecoder().decode(decoded.payload), sourceSchema, staging)}`;
  await connection.execute(`DROP SCHEMA IF EXISTS ${quotePostgresIdentifier(staging)} CASCADE`).catch(() => 0n);
  await runPsql(input.config, sql, input.psqlPath);
  try {
    const tables = await connection.query<{ n: bigint }>(`SELECT count(*)::bigint AS n FROM pg_class c JOIN pg_namespace ns ON ns.oid=c.relnamespace WHERE ns.nspname=$1 AND c.relkind IN ('r','p')`, [staging]);
    const tableRows = await connection.query<{ table_name: string }>(`SELECT c.relname AS table_name FROM pg_class c JOIN pg_namespace ns ON ns.oid=c.relnamespace WHERE ns.nspname=$1 AND c.relkind IN ('r','p')`, [staging]);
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
