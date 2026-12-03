import { createHash, randomBytes } from "node:crypto";
import { bytesToBase64Url, concatBytes } from "../core/bytes.js";
import { canonicalJsonBytes, parseCanonicalJsonBytes } from "../core/canonical-json.js";
import { createUuidV7, parseTenantKey, type TenantKey } from "../core/ids.js";
import type { KeyProvider } from "../core/ports.js";
import type { TableArtifactEntry, TenantArtifactManifestHeader, TenantDataInventory } from "../core/records.js";
import { buildTdbtar1Archive, validateTdbtar1Archive } from "../core/tdbtar1.js";
import { createTdba1EncryptionMaterial, decodeTdba1Envelope, encodeTdba1Envelope, type Tdba1EncryptionMaterial } from "../core/tdba1.js";
import type { PostgresLowLevelConnection } from "./driver.js";
import { assertPostgresRestoreNotSuppressed, emitPostgresControlAuditEvent } from "./control.js";
import { postgresError, quotePostgresIdentifier, quotePostgresQualifiedName, tenantLifecycleAdvisoryLockKey } from "./keys.js";
import { POSTGRES_COPY_CSV_SETTINGS, type PostgresIsolationMode } from "./types.js";

export interface PostgresTableExportSpec {
  readonly schemaName: string;
  readonly tableName: string;
  readonly tenantKeyColumn?: string;
  readonly ownership?: string;
  readonly exportOrder: number;
  readonly eraseOrder: number;
  readonly exclusionReason?: string;
}

interface InventoryResolvedTable extends PostgresTableExportSpec {
  readonly logicalName: string;
}

function sha256(data: Uint8Array): string { return createHash("sha256").update(data).digest("hex"); }
async function readAll(stream: AsyncIterable<Uint8Array> | NodeJS.ReadableStream): Promise<Uint8Array> {
  const chunks: Uint8Array[] = [];
  for await (const chunk of stream as AsyncIterable<Uint8Array>) chunks.push(chunk instanceof Uint8Array ? chunk : new Uint8Array(chunk as never));
  return concatBytes(...chunks);
}

function splitInventoryTableName(name: string, defaultSchema: string): { schemaName: string; tableName: string } {
  const parts = name.split(".").filter((part) => part.length !== 0);
  if (parts.length === 1) return { schemaName: defaultSchema, tableName: parts[0]! };
  if (parts.length === 2) return { schemaName: parts[0]!, tableName: parts[1]! };
  throw postgresError("TENANT_UNAUTHORIZED", "postgres.inventory.validate", `inventory table name ${name} is not table or schema.table`);
}

/** Resolve the mandatory portable inventory into validated PostgreSQL table specs. */
export function resolvePostgresInventoryTables(inventory: TenantDataInventory | undefined, isolation: PostgresIsolationMode, schemaName?: string): readonly InventoryResolvedTable[] {
  if (inventory === undefined) throw postgresError("PRIVACY_INVENTORY_MISSING", "postgres.inventory.validate", "TenantDataInventory is mandatory for PostgreSQL export/erasure");
  const defaultSchema = isolation === "postgres-schema" ? schemaName ?? "public" : "public";
  return inventory.tables.map((table) => {
    const parsed = splitInventoryTableName(table.table, defaultSchema);
    if (isolation === "postgres-query" && table.includeInTenantExport && (table.tenantKeyColumn === undefined || table.tenantKeyColumn.length === 0)) {
      throw postgresError("TENANT_UNAUTHORIZED", "postgres.inventory.validate", `inventory table ${table.table} has no tenant-key filter; unfiltered shared-table export is forbidden`);
    }
    if (table.includeInTenantExport && table.tenantKeyColumn.length === 0 && (table.ownership === "shared-reference" || table.ownership === "internal")) {
      throw postgresError("TENANT_UNAUTHORIZED", "postgres.inventory.validate", `inventory table ${table.table} would export an unfiltered shared/internal table`);
    }
    return {
      logicalName: `${parsed.schemaName}.${parsed.tableName}`,
      schemaName: parsed.schemaName,
      tableName: parsed.tableName,
      tenantKeyColumn: table.tenantKeyColumn.length === 0 ? undefined : table.tenantKeyColumn,
      ownership: table.ownership,
      exportOrder: table.exportOrder,
      eraseOrder: table.eraseOrder,
      ...(table.exclusionReason === undefined ? {} : { exclusionReason: table.exclusionReason }),
      include: table.includeInTenantExport,
    } as InventoryResolvedTable & { include: boolean };
  }).sort((a, b) => a.exportOrder - b.exportOrder || a.logicalName.localeCompare(b.logicalName));
}

export async function discoverPostgresTenantTables(connection: PostgresLowLevelConnection, isolation: PostgresIsolationMode, schemaName?: string): Promise<readonly PostgresTableExportSpec[]> {
  const rows = await connection.query<Record<string, unknown>>(
    `SELECT n.nspname AS schema_name,c.relname AS table_name,bool_or(a.attname='tenant_id') AS has_tenant
     FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
     WHERE c.relkind='r' AND n.nspname NOT IN ('pg_catalog','information_schema','tenantdb_control') AND n.nspname !~ '^pg_toast'
       AND ($1='postgres-schema' AND n.nspname=$2 OR $1='postgres-query')
     GROUP BY 1,2 ORDER BY 1,2`, [isolation, schemaName ?? ""]);
  return rows.map((row, index) => ({ schemaName: String(row.schema_name), tableName: String(row.table_name), ...(row.has_tenant === true ? { tenantKeyColumn: "tenant_id" } : {}), exportOrder: index, eraseOrder: index }));
}

async function tableColumns(connection: PostgresLowLevelConnection, schemaName: string, tableName: string): Promise<readonly string[]> {
  const rows = await connection.query<{ column_name: string }>(
    `SELECT a.attname AS column_name FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid JOIN pg_namespace n ON n.oid=c.relnamespace
     WHERE n.nspname=$1 AND c.relname=$2 AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum`, [schemaName, tableName]);
  return rows.map((row) => row.column_name);
}

export async function preparePostgresTdba1Encryption(keyProvider: KeyProvider, keyId: string): Promise<{ encryption: NonNullable<TenantArtifactManifestHeader["encryption"]>; material: Tdba1EncryptionMaterial }> {
  const material = createTdba1EncryptionMaterial();
  const wrapped = await keyProvider.wrapDataKey(keyId, material.dataKey);
  return { material, encryption: { algorithm: "AES-256-GCM", keyId, wrappedDataKey: bytesToBase64Url(wrapped), nonce: bytesToBase64Url(material.nonce), aadProfile: "tdba1-v1" } };
}

async function materialForDecode(header: TenantArtifactManifestHeader, input: { encryptionMaterial?: Tdba1EncryptionMaterial; keyProvider?: KeyProvider }): Promise<Tdba1EncryptionMaterial | undefined> {
  if (header.encryption === undefined) return undefined;
  if (input.encryptionMaterial !== undefined) return input.encryptionMaterial;
  if (input.keyProvider === undefined) return undefined;
  const decode64 = (value: string) => new Uint8Array(Buffer.from(value.replaceAll("-", "+").replaceAll("_", "/"), "base64"));
  const dataKey = await input.keyProvider.unwrapDataKey(header.encryption.keyId, decode64(header.encryption.wrappedDataKey));
  return { dataKey, nonce: decode64(header.encryption.nonce) };
}

export async function exportPostgresTenantBundle(
  connection: PostgresLowLevelConnection,
  input: {
    readonly tenantKey: TenantKey;
    readonly isolation: PostgresIsolationMode;
    readonly schemaName?: string;
    readonly inventory: TenantDataInventory;
    readonly artifactId?: string;
    readonly purpose?: TenantArtifactManifestHeader["purpose"];
    readonly compression?: "none" | "zstd";
    readonly encryptionMaterial?: Tdba1EncryptionMaterial;
    readonly encryption?: TenantArtifactManifestHeader["encryption"];
  },
): Promise<{ readonly artifact: Uint8Array; readonly manifest: TenantArtifactManifestHeader }> {
  const tenantKey = parseTenantKey(input.tenantKey);
  const tables = resolvePostgresInventoryTables(input.inventory, input.isolation, input.schemaName) as readonly (InventoryResolvedTable & { include?: boolean })[];
  await connection.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
  try {
    const entries: { name: string; data: Uint8Array }[] = [];
    const tableManifest: TableArtifactEntry[] = [];
    const embeddedTables: Record<string, unknown>[] = [];
    const exclusions: Record<string, unknown>[] = [];
    const snapshotId = String((await connection.query<{ snapshot: string }>(`SELECT pg_current_snapshot()::text AS snapshot`))[0]?.snapshot ?? "");
    if (snapshotId.length === 0) throw postgresError("ARTIFACT_CORRUPT", "postgres.export.snapshot", "postgres copy snapshot identifier is absent");
    let ordinal = 0;
    for (const table of tables) {
      if (table.include === false) {
        tableManifest.push({ table: table.logicalName, ...(table.tenantKeyColumn === undefined ? {} : { tenantKeyColumn: table.tenantKeyColumn }), exportOrder: table.exportOrder, eraseOrder: table.eraseOrder, rowCount: 0n, byteLength: 0n, checksumSha256: "0".repeat(64), foreignKeys: [], includeInArtifact: false, ...(table.exclusionReason === undefined ? {} : { exclusionReason: table.exclusionReason }) });
        exclusions.push({ table: table.logicalName, reason: table.exclusionReason ?? "excluded by tenant data inventory" });
        continue;
      }
      ordinal += 1;
      const columns = await tableColumns(connection, table.schemaName, table.tableName);
      if (columns.length === 0) throw postgresError("ARTIFACT_CORRUPT", "postgres.export.copy", `inventory table ${table.logicalName} does not exist or has no columns`);
      const columnList = columns.map(quotePostgresIdentifier).join(", ");
      const order = columns.map((_, index) => `${index + 1}`).join(", ");
      const filter = input.isolation === "postgres-query" ? ` WHERE ${quotePostgresIdentifier(table.tenantKeyColumn ?? "")} = '${tenantKey}'::uuid` : "";
      const copySql = `COPY (SELECT ${columnList} FROM ${quotePostgresQualifiedName(table.schemaName, table.tableName)}${filter} ORDER BY ${order}) TO STDOUT WITH (${POSTGRES_COPY_CSV_SETTINGS})`;
      const data = await readAll(await connection.copyToStdout(copySql));
      const countSql = `SELECT count(*)::bigint AS n FROM ${quotePostgresQualifiedName(table.schemaName, table.tableName)}${filter}`;
      const rowCount = BigInt((await connection.query<{ n: bigint }>(countSql))[0]?.n ?? 0n);
      const memberName = `tables/${String(ordinal).padStart(6, "0")}.csv`;
      entries.push({ name: memberName, data });
      const digest = sha256(data);
      tableManifest.push({ table: table.logicalName, ...(table.tenantKeyColumn === undefined ? {} : { tenantKeyColumn: table.tenantKeyColumn }), exportOrder: table.exportOrder, eraseOrder: table.eraseOrder, rowCount, byteLength: BigInt(data.length), checksumSha256: digest, foreignKeys: [], includeInArtifact: true });
      embeddedTables.push({ schema: table.schemaName, table: table.tableName, member: memberName, columns: [...columns], ...(table.tenantKeyColumn === undefined ? {} : { tenantKeyColumn: table.tenantKeyColumn }), rowCount: Number(rowCount), byteLength: data.length, sha256: digest });
    }
    const artifactId = input.artifactId ?? createUuidV7();
    const createdAt = new Date().toISOString();
    entries.push({ name: "manifest.json", data: canonicalJsonBytes({
      format: "postgres-copy-bundle/v1",
      formatVersion: 1,
      artifactId,
      artifactKind: "postgres-copy-bundle",
      tenantKey,
      isolation: input.isolation,
      inventoryVersion: input.inventory.inventoryVersion,
      snapshotId,
      createdAt,
      csv: { format: "postgres-copy-csv", header: true, null: "\\N", quote: "all" },
      tables: embeddedTables,
      exclusions,
    } as never) });
    const payload = buildTdbtar1Archive(entries);
    validateTdbtar1Archive(payload);
    const encrypted = input.encryption !== undefined;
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
      compression: input.compression ?? "none",
      ...(input.encryption === undefined ? {} : { encryption: input.encryption }),
      payloadByteLength: BigInt(payload.length),
      ...(encrypted ? {} : { payloadSha256: sha256(payload) }),
      createdAt: createdAt as never,
    };
    const encoded = encodeTdba1Envelope(manifest, payload, { ...(input.encryptionMaterial === undefined ? {} : { encryptionMaterial: input.encryptionMaterial }) });
    await connection.execute("COMMIT");
    await emitPostgresControlAuditEvent(connection, { eventType: "postgres.export.copy-bundle", actorRef: "postgres-control-plane", outcome: "success", tenantKey, artifactId });
    return { artifact: encoded.bytes, manifest };
  } catch (error) {
    await connection.execute("ROLLBACK").catch(() => 0n);
    throw error;
  }
}

function entryData(payload: Uint8Array, name: string, offset: number, byteLength: number): Uint8Array {
  void name;
  return payload.slice(offset, offset + byteLength);
}

export async function restorePostgresTenantBundle(
  connection: PostgresLowLevelConnection,
  input: {
    readonly artifact: Uint8Array;
    readonly isolation: PostgresIsolationMode;
    readonly targetTenantKey: TenantKey;
    readonly targetSchemaName?: string;
    readonly expectedTenantKey?: TenantKey;
    readonly importAsNewTenant?: boolean;
    readonly encryptionMaterial?: Tdba1EncryptionMaterial;
    readonly keyProvider?: KeyProvider;
  },
): Promise<{ readonly restoredTables: readonly string[]; readonly rowsInserted: bigint; readonly artifactTenantKey: TenantKey }> {
  let first;
  try {
    first = decodeTdba1Envelope(input.artifact, input.encryptionMaterial === undefined ? {} : { encryptionMaterial: input.encryptionMaterial });
  } catch (error) {
    if (input.encryptionMaterial !== undefined || input.keyProvider === undefined) throw error;
    if (input.artifact.length < 10) throw error;
    const headerLength = new DataView(input.artifact.buffer, input.artifact.byteOffset, input.artifact.byteLength).getUint32(6, false);
    const header = parseCanonicalJsonBytes(input.artifact.slice(10, 10 + headerLength)) as unknown as TenantArtifactManifestHeader;
    const material = await materialForDecode(header, input);
    first = decodeTdba1Envelope(input.artifact, material === undefined ? {} : { encryptionMaterial: material });
  }
  if (first.header.artifactKind !== "postgres-copy-bundle") throw postgresError("ARTIFACT_FORMAT_UNSUPPORTED", "postgres.restore.envelope", "artifact kind is not postgres-copy-bundle");
  if (first.header.isolation !== input.isolation) throw postgresError("ARTIFACT_FORMAT_UNSUPPORTED", "postgres.restore.envelope", "artifact isolation does not match the restore target");
  if (first.header.tenantKey === undefined && input.expectedTenantKey === undefined) throw postgresError("ARTIFACT_CORRUPT", "postgres.restore.envelope", "artifact header lacks tenantKey");
  const artifactTenantKey = parseTenantKey(first.header.tenantKey ?? input.expectedTenantKey!);
  if (input.expectedTenantKey !== undefined && artifactTenantKey !== parseTenantKey(input.expectedTenantKey)) throw postgresError("ARTIFACT_CORRUPT", "postgres.restore.envelope", "artifact tenant key does not match expected tenant");
  await assertPostgresRestoreNotSuppressed(connection, artifactTenantKey);
  const targetTenantKey = parseTenantKey(input.targetTenantKey);
  if (targetTenantKey !== artifactTenantKey) await assertPostgresRestoreNotSuppressed(connection, targetTenantKey);
  const validation = validateTdbtar1Archive(first.payload);
  const members = new Map(validation.entries.map((entry) => [entry.name, entry]));
  const manifestEntry = members.get("manifest.json");
  if (manifestEntry === undefined) throw postgresError("ARTIFACT_CORRUPT", "postgres.restore.manifest", "postgres copy bundle lacks manifest.json");
  const embedded = parseCanonicalJsonBytes(entryData(first.payload, "manifest.json", manifestEntry.dataOffset, manifestEntry.byteLength)) as Record<string, unknown>;
  if (embedded.formatVersion !== 1 || embedded.artifactId !== first.header.artifactId || embedded.tenantKey !== artifactTenantKey || !Array.isArray(embedded.tables)) {
    throw postgresError("ARTIFACT_CORRUPT", "postgres.restore.manifest", "embedded copy-bundle manifest is inconsistent with the envelope");
  }
  const portable = embedded.format === "postgres-copy-bundle/v1";
  if (portable) {
    const csv = embedded.csv as Record<string, unknown> | undefined;
    if (embedded.artifactKind !== "postgres-copy-bundle" || embedded.isolation !== input.isolation || csv?.format !== "postgres-copy-csv" || csv.header !== true || csv.null !== "\\N" || csv.quote !== "all") {
      throw postgresError("ARTIFACT_FORMAT_UNSUPPORTED", "postgres.restore.manifest", "portable postgres copy-bundle manifest profile is unsupported");
    }
  }
  const tables = embedded.tables as readonly Record<string, unknown>[];
  const stage = `tdb_stage_${randomBytes(8).toString("hex")}`;
  const restored: string[] = [];
  let rowsInserted = 0n;
  await connection.execute("BEGIN");
  try {
    // Restore publication is a lifecycle-critical atomic boundary.  Take the same
    // exclusive transaction-scoped tenant lifecycle lock used by control-plane
    // quiescence before staging validation mutates any target table.  This drains
    // strict runtime transactions and blocks new admissions for the restore commit.
    await connection.execute(`SELECT pg_advisory_xact_lock($1::bigint)`, [tenantLifecycleAdvisoryLockKey(targetTenantKey)]);
    const lifecycleRows = await connection.query<{ state: string }>(`SELECT state FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid FOR UPDATE`, [targetTenantKey]);
    const lifecycleState = lifecycleRows[0]?.state;
    if (lifecycleState === undefined) throw postgresError("TENANT_NOT_FOUND", "postgres.restore.lifecycle", "restore target tenant lifecycle row is absent");
    if (!["active", "provisioning", "restoring"].includes(lifecycleState)) throw postgresError("TENANT_STATE_CONFLICT", "postgres.restore.lifecycle", `tenant lifecycle state ${lifecycleState} does not admit restore`);
    await connection.execute(`CREATE SCHEMA ${quotePostgresIdentifier(stage)}`);
    const stagedTables: {
      logical: string;
      source: { schemaName: string; tableName: string };
      targetSchema: string;
      tenantKeyColumn?: string;
      columns: readonly string[];
      stagedCount: bigint;
    }[] = [];
    // Stage and validate every table before mutating any target table.  This is
    // what allows the apply phase to delete in reverse dependency order and
    // insert in inventory/dependency order as one atomic publication.
    for (const [tableIndex, table] of tables.entries()) {
      const logical = typeof table.schema === "string" && table.schema.length !== 0 ? `${table.schema}.${String(table.table)}` : String(table.table);
      const member = String(table.member);
      const expectedMember = `tables/${String(tableIndex + 1).padStart(6, "0")}.csv`;
      if (!/^tables\/\d{6}\.csv$/.test(member) || member !== expectedMember) throw postgresError("ARTIFACT_CORRUPT", "postgres.restore.manifest", `artifact member ${member} is not the contiguous ordinal ${expectedMember}`);
      const headerEntry = first.header.tableManifest?.find((candidate) => candidate.table === logical && candidate.includeInArtifact);
      if (headerEntry !== undefined && (headerEntry.checksumSha256 !== table.sha256 || headerEntry.rowCount !== BigInt(String(table.rowCount)))) throw postgresError("ARTIFACT_CORRUPT", "postgres.restore.manifest", `envelope table manifest mismatch for ${logical}`);
      const info = members.get(member);
      if (info === undefined) throw postgresError("ARTIFACT_CORRUPT", "postgres.restore.manifest", `artifact member ${member} is absent`);
      const csv = entryData(first.payload, member, info.dataOffset, info.byteLength);
      if (sha256(csv) !== table.sha256) throw postgresError("ARTIFACT_CORRUPT", "postgres.restore.manifest", `artifact member ${member} checksum mismatch`);
      if (typeof table.byteLength === "number" && table.byteLength !== csv.length) throw postgresError("ARTIFACT_CORRUPT", "postgres.restore.manifest", `artifact member ${member} byte length mismatch`);
      const source = typeof table.schema === "string" && table.schema.length !== 0
        ? { schemaName: table.schema, tableName: String(table.table) }
        : splitInventoryTableName(logical, first.header.schemaName ?? "public");
      const targetSchema = input.isolation === "postgres-schema" ? input.targetSchemaName ?? first.header.schemaName : source.schemaName;
      if (targetSchema === undefined) throw postgresError("RESTORE_FAILED", "postgres.restore.staging", "postgres-schema restore requires a target schema");
      await connection.execute(`CREATE TABLE ${quotePostgresQualifiedName(stage, source.tableName)} (LIKE ${quotePostgresQualifiedName(targetSchema, source.tableName)} INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY)`);
      const artifactColumns = Array.isArray(table.columns) ? table.columns.map(String) : undefined;
      const copyColumns = artifactColumns === undefined ? "" : ` (${artifactColumns.map(quotePostgresIdentifier).join(", ")})`;
      await connection.copyFromStdin(`COPY ${quotePostgresQualifiedName(stage, source.tableName)}${copyColumns} FROM STDIN WITH (${POSTGRES_COPY_CSV_SETTINGS})`, (async function*(){ yield csv; })());
      const countRows = await connection.query<{ n: bigint }>(`SELECT count(*)::bigint AS n FROM ${quotePostgresQualifiedName(stage, source.tableName)}`);
      const stagedCount = countRows[0]?.n ?? 0n;
      if (stagedCount !== BigInt(String(table.rowCount))) throw postgresError("ARTIFACT_CORRUPT", "postgres.restore.validate", `restored row count mismatch for ${logical}`);
      rowsInserted += stagedCount;
      const tenantKeyColumn = typeof table.tenantKeyColumn === "string" && table.tenantKeyColumn.length !== 0 ? table.tenantKeyColumn : undefined;
      if (tenantKeyColumn !== undefined && targetTenantKey !== artifactTenantKey) {
        await connection.execute(`UPDATE ${quotePostgresQualifiedName(stage, source.tableName)} SET ${quotePostgresIdentifier(tenantKeyColumn)}=$1::uuid`, [targetTenantKey]);
      }
      const columns = await tableColumns(connection, targetSchema, source.tableName);
      if (artifactColumns !== undefined && artifactColumns.join("\u0000") !== columns.join("\u0000")) throw postgresError("ARTIFACT_FORMAT_UNSUPPORTED", "postgres.restore.manifest", `artifact column layout for ${logical} does not match the restore target`);
      stagedTables.push({ logical, source, targetSchema, ...(tenantKeyColumn === undefined ? {} : { tenantKeyColumn }), columns, stagedCount });
    }

    for (const stagedTable of [...stagedTables].reverse()) {
      if (input.isolation === "postgres-query") {
        if (stagedTable.tenantKeyColumn === undefined) throw postgresError("RESTORE_FAILED", "postgres.restore.apply", `cannot safely replace unfiltered rows in ${stagedTable.targetSchema}.${stagedTable.source.tableName}`);
        await connection.execute(`DELETE FROM ${quotePostgresQualifiedName(stagedTable.targetSchema, stagedTable.source.tableName)} WHERE ${quotePostgresIdentifier(stagedTable.tenantKeyColumn)}=$1::uuid`, [targetTenantKey]);
      } else {
        await connection.execute(`DELETE FROM ${quotePostgresQualifiedName(stagedTable.targetSchema, stagedTable.source.tableName)}`);
      }
    }

    for (const stagedTable of stagedTables) {
      const targetName = `${stagedTable.targetSchema}.${stagedTable.source.tableName}`;
      const cols = stagedTable.columns.map(quotePostgresIdentifier).join(", ");
      await connection.execute(`INSERT INTO ${quotePostgresQualifiedName(stagedTable.targetSchema, stagedTable.source.tableName)} (${cols}) SELECT ${cols} FROM ${quotePostgresQualifiedName(stage, stagedTable.source.tableName)}`);
      const targetCount = input.isolation === "postgres-query" && stagedTable.tenantKeyColumn !== undefined
        ? (await connection.query<{ n: bigint }>(`SELECT count(*)::bigint AS n FROM ${quotePostgresQualifiedName(stagedTable.targetSchema, stagedTable.source.tableName)} WHERE ${quotePostgresIdentifier(stagedTable.tenantKeyColumn)}=$1::uuid`, [targetTenantKey]))[0]?.n ?? 0n
        : (await connection.query<{ n: bigint }>(`SELECT count(*)::bigint AS n FROM ${quotePostgresQualifiedName(stagedTable.targetSchema, stagedTable.source.tableName)}`))[0]?.n ?? 0n;
      if (targetCount !== stagedTable.stagedCount) throw postgresError("RESTORE_FAILED", "postgres.restore.validate", `post-apply row count mismatch for ${stagedTable.logical}`);
      for (const column of stagedTable.columns) {
        const seq = await connection.query<{ seq: string | null }>(`SELECT pg_get_serial_sequence($1,$2) AS seq`, [`${stagedTable.targetSchema}.${stagedTable.source.tableName}`, column]);
        if (seq[0]?.seq) await connection.execute(`SELECT setval($1::regclass, coalesce((SELECT max(${quotePostgresIdentifier(column)}) FROM ${quotePostgresQualifiedName(stagedTable.targetSchema, stagedTable.source.tableName)}),0)+1, false)`, [seq[0].seq]);
      }
      restored.push(targetName);
    }
    if (input.importAsNewTenant === true) {
      const activated = await connection.query<{ tenant_key: string }>(
        `UPDATE tenantdb_control.tenant_lifecycle
         SET state='active', lifecycle_generation=lifecycle_generation+1, record_version=record_version+1, updated_at=now()
         WHERE tenant_key=$1::uuid AND state IN ('provisioning','restoring')
         RETURNING tenant_key::text`,
        [targetTenantKey],
      );
      if (activated[0] === undefined) throw postgresError("LIFECYCLE_OPERATION_CONFLICT", "postgres.restore.lifecycle", "import-as-new target was not in a restorable pre-active lifecycle state");
    }
    await connection.execute(`DROP SCHEMA ${quotePostgresIdentifier(stage)} CASCADE`);
    await connection.execute("COMMIT");
    await emitPostgresControlAuditEvent(connection, { eventType: "postgres.restore.copy-bundle", actorRef: "postgres-control-plane", outcome: "success", tenantKey: targetTenantKey, artifactId: first.header.artifactId });
  } catch (error) {
    await connection.execute("ROLLBACK").catch(() => 0n);
    throw error;
  }
  return { restoredTables: restored, rowsInserted, artifactTenantKey };
}
