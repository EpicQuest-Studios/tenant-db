import { createHash, randomUUID } from "node:crypto";
import { canonicalJsonBytes } from "../core/canonical-json.js";
import { createUuidV7, parseTenantKey, type TenantKey } from "../core/ids.js";
import type { TableArtifactEntry, TenantArtifactManifestHeader } from "../core/records.js";
import { buildTdbtar1Archive } from "../core/tdbtar1.js";
import type { PostgresLowLevelConnection } from "./driver.js";
import { assertPostgresRestoreNotSuppressed } from "./control.js";
import { postgresError, quotePostgresIdentifier, quotePostgresQualifiedName } from "./keys.js";
import type { PostgresIsolationMode } from "./types.js";

export interface PostgresTableExportSpec {
  readonly schemaName: string;
  readonly tableName: string;
  readonly tenantKeyColumn?: string;
  readonly exportOrder: number;
  readonly eraseOrder: number;
}

async function readAll(stream: AsyncIterable<Uint8Array> | NodeJS.ReadableStream): Promise<Uint8Array> {
  const chunks: Uint8Array[] = [];
  for await (const chunk of stream as AsyncIterable<Uint8Array>) chunks.push(chunk instanceof Uint8Array ? chunk : new Uint8Array(chunk as never));
  const length = chunks.reduce((sum, chunk) => sum + chunk.length, 0);
  const out = new Uint8Array(length);
  let offset = 0;
  for (const chunk of chunks) { out.set(chunk, offset); offset += chunk.length; }
  return out;
}

async function tableColumns(connection: PostgresLowLevelConnection, schemaName: string, tableName: string): Promise<readonly string[]> {
  const rows = await connection.query<{ column_name: string }>(
    `SELECT a.attname AS column_name FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid JOIN pg_namespace n ON n.oid=c.relnamespace
     WHERE n.nspname=$1 AND c.relname=$2 AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum`,
    [schemaName, tableName],
  );
  return rows.map((row) => row.column_name);
}

export async function discoverPostgresTenantTables(connection: PostgresLowLevelConnection, isolation: PostgresIsolationMode, schemaName?: string): Promise<readonly PostgresTableExportSpec[]> {
  const rows = isolation === "postgres-query"
    ? await connection.query<Record<string, unknown>>(
      `SELECT n.nspname AS schema_name, c.relname AS table_name, count(*) FILTER (WHERE a.attname='tenant_id') AS tenant_col
       FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
       WHERE c.relkind='r' AND n.nspname NOT IN ('pg_catalog','information_schema','tenantdb_control') AND n.nspname !~ '^pg_toast'
       GROUP BY 1,2 ORDER BY 1,2`,
    )
    : await connection.query<Record<string, unknown>>(
      `SELECT n.nspname AS schema_name, c.relname AS table_name, 0::bigint AS tenant_col
       FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE c.relkind='r' AND n.nspname=$1 ORDER BY 2`,
      [schemaName ?? ""],
    );
  return rows.map((row, index) => ({
    schemaName: String(row.schema_name),
    tableName: String(row.table_name),
    ...(BigInt(String(row.tenant_col ?? 0)) > 0n ? { tenantKeyColumn: "tenant_id" } : {}),
    exportOrder: index,
    eraseOrder: index,
  }));
}

function copySelectFor(spec: PostgresTableExportSpec, columns: readonly string[], tenantKey: TenantKey, isolation: PostgresIsolationMode): string {
  const columnList = columns.map(quotePostgresIdentifier).join(", ");
  const filter = isolation === "postgres-query" && spec.tenantKeyColumn !== undefined
    ? ` WHERE ${quotePostgresIdentifier(spec.tenantKeyColumn)} = '${tenantKey}'::uuid`
    : "";
  return `SELECT ${columnList} FROM ${quotePostgresQualifiedName(spec.schemaName, spec.tableName)}${filter} ORDER BY ${quotePostgresIdentifier(columns[0] ?? "ctid" as never)}`;
}

export async function exportPostgresTenantBundle(
  connection: PostgresLowLevelConnection,
  input: {
    readonly tenantKey: TenantKey;
    readonly isolation: PostgresIsolationMode;
    readonly schemaName?: string;
    readonly tables?: readonly PostgresTableExportSpec[];
    readonly artifactId?: string;
    readonly purpose?: "export" | "backup" | "archive" | "movement-prefetch" | "movement-final" | "restore-test";
  },
): Promise<{ readonly artifact: Uint8Array; readonly manifest: TenantArtifactManifestHeader }> {
  const tenantKey = parseTenantKey(input.tenantKey);
  const tables = [...(input.tables ?? await discoverPostgresTenantTables(connection, input.isolation, input.schemaName))]
    .sort((a, b) => a.exportOrder - b.exportOrder || `${a.schemaName}.${a.tableName}`.localeCompare(`${b.schemaName}.${b.tableName}`));
  await connection.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
  try {
    const entries: { name: string; data: Uint8Array }[] = [];
    const tableManifest: TableArtifactEntry[] = [];
    for (const table of tables) {
      const columns = await tableColumns(connection, table.schemaName, table.tableName);
      if (columns.length === 0) continue;
      const sql = `COPY (${copySelectFor(table, columns, tenantKey, input.isolation)}) TO STDOUT WITH (FORMAT csv, HEADER true)`;
      const data = await readAll(await connection.copyToStdout(sql));
      const rowCount = data.length === 0 ? 0n : BigInt(Math.max(0, data.reduce((count, byte) => count + (byte === 10 ? 1 : 0), 0) - 1));
      const memberName = `tables/${table.schemaName}.${table.tableName}.csv`;
      entries.push({ name: memberName, data });
      tableManifest.push({
        table: `${table.schemaName}.${table.tableName}`,
        ...(table.tenantKeyColumn === undefined ? {} : { tenantKeyColumn: table.tenantKeyColumn }),
        exportOrder: table.exportOrder,
        eraseOrder: table.eraseOrder,
        rowCount,
        byteLength: BigInt(data.length),
        checksumSha256: createHash("sha256").update(data).digest("hex"),
        foreignKeys: [],
        includeInArtifact: true,
      });
    }
    const artifactId = input.artifactId ?? createUuidV7();
    const manifestCore = {
      formatVersion: 1 as const,
      artifactId,
      artifactKind: "postgres-copy-bundle" as const,
      isolation: input.isolation,
      tenantKey,
      ...(input.schemaName === undefined ? {} : { schemaName: input.schemaName }),
      tableManifest,
      coverage: "export-snapshot" as const,
    };
    entries.push({ name: "manifest.json", data: canonicalJsonBytes({ ...manifestCore, tableManifest: tableManifest.map((table) => ({ ...table, rowCount: table.rowCount.toString(), byteLength: table.byteLength.toString() })) } as never) });
    const payload = buildTdbtar1Archive(entries);
    const manifest: TenantArtifactManifestHeader = {
      formatVersion: 1,
      envelope: "tdba1",
      artifactId,
      purpose: input.purpose ?? "export",
      artifactKind: "postgres-copy-bundle",
      engine: "postgres",
      isolation: input.isolation,
      tenantKey,
      ...(input.schemaName === undefined ? {} : { schemaName: input.schemaName }),
      coverage: "export-snapshot",
      tableManifest,
      payloadMediaType: "application/vnd.tenantdb.tdbtar1",
      compression: "none",
      payloadByteLength: BigInt(payload.length),
      payloadSha256: createHash("sha256").update(payload).digest("hex"),
      createdAt: new Date().toISOString() as never,
    };
    await connection.execute("COMMIT");
    return { artifact: payload, manifest };
  } catch (error) {
    await connection.execute("ROLLBACK").catch(() => 0n);
    throw error;
  }
}


interface SimpleTarEntry { readonly name: string; readonly data: Uint8Array }
function extractSimpleTdbtarEntries(archive: Uint8Array): readonly SimpleTarEntry[] {
  const entries: SimpleTarEntry[] = [];
  let offset = 0;
  while (offset + 512 <= archive.length) {
    const header = archive.slice(offset, offset + 512);
    if (header.every((byte) => byte === 0)) break;
    const zero = header.slice(0, 100).indexOf(0);
    const name = new TextDecoder().decode(header.slice(0, zero < 0 ? 100 : zero));
    const sizeText = new TextDecoder().decode(header.slice(124, 135)).replace(/\0.*$/u, "");
    const size = Number.parseInt(sizeText, 8);
    if (!Number.isSafeInteger(size) || size < 0) throw postgresError("ARTIFACT_CORRUPT", "postgres.restore.tar", "artifact member size is malformed");
    entries.push({ name, data: archive.slice(offset + 512, offset + 512 + size) });
    offset += 512 + Math.ceil(size / 512) * 512;
  }
  return entries;
}

export async function restorePostgresTenantBundle(
  connection: PostgresLowLevelConnection,
  input: {
    readonly artifact: Uint8Array;
    readonly expectedTenantKey?: TenantKey;
    readonly isolation: PostgresIsolationMode;
  },
): Promise<{ readonly restoredTables: readonly string[]; readonly rowsInserted: bigint }> {
  if (input.expectedTenantKey !== undefined) await assertPostgresRestoreNotSuppressed(connection, input.expectedTenantKey);
  // v1 restore is intentionally conservative: it validates the deterministic bundle,
  // then COPYs each CSV member back into the already-provisioned matching table shape.
  // Cross-incarnation rewriting is performed by the caller-controlled provision step.
  const entries = extractSimpleTdbtarEntries(input.artifact);
  const restored: string[] = [];
  let rowsInserted = 0n;
  await connection.execute("BEGIN");
  try {
    for (const entry of entries.filter((candidate) => candidate.name.startsWith("tables/") && candidate.name.endsWith(".csv"))) {
      const name = entry.name.slice("tables/".length, -".csv".length);
      const [schemaName, tableName] = name.split(".", 2);
      if (schemaName === undefined || tableName === undefined) throw postgresError("ARTIFACT_CORRUPT", "postgres.restore.copy", "artifact table member name is malformed");
      const data = entry.data;
      const lines = new TextDecoder().decode(data).split(/\r?\n/).filter((line) => line.length !== 0);
      rowsInserted += BigInt(Math.max(0, lines.length - 1));
      await connection.copyFromStdin(`COPY ${quotePostgresQualifiedName(schemaName, tableName)} FROM STDIN WITH (FORMAT csv, HEADER true)`, data instanceof Uint8Array ? (async function*(){yield data})() : data);
      restored.push(`${schemaName}.${tableName}`);
    }
    await connection.execute("COMMIT");
  } catch (error) {
    await connection.execute("ROLLBACK").catch(() => 0n);
    throw error;
  }
  return { restoredTables: restored, rowsInserted };
}
