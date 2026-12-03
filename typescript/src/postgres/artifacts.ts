import { createHash, randomBytes } from "node:crypto";
import { createReadStream, createWriteStream } from "node:fs";
import { mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { pipeline } from "node:stream/promises";
import { once } from "node:events";
import { Readable } from "node:stream";
import { bytesToBase64Url } from "../core/bytes.js";
import { canonicalJsonBytes, parseCanonicalJsonBytes } from "../core/canonical-json.js";
import { createUuidV7, parseTenantKey, type TenantKey } from "../core/ids.js";
import type { KeyProvider } from "../core/ports.js";
import type { JsonObject } from "../core/canonical-json.js";
import type { TableArtifactEntry, TenantArtifactManifestHeader, TenantDataInventory } from "../core/records.js";
import { buildTdbtar1Stream, validateTdbtar1Stream } from "../core/tdbtar1.js";
import { canonicalTdba1HeaderJson, createTdba1EncryptionMaterial, decodeTdba1EnvelopeStreamToStaging, encodeTdba1EnvelopeStream, type Tdba1EncryptionMaterial } from "../core/tdba1.js";
import type { PostgresLowLevelConnection } from "./driver.js";
import { assertPostgresRestoreNotSuppressed, emitPostgresControlAuditEvent } from "./control.js";
import { postgresError, quotePostgresIdentifier, quotePostgresQualifiedName, tenantLifecycleAdvisoryLockKey } from "./keys.js";
import { POSTGRES_COPY_CSV_EXPORT_SETTINGS, POSTGRES_COPY_CSV_SETTINGS, type PostgresIsolationMode } from "./types.js";

export interface PostgresTableExportSpec {
  readonly schemaName: string;
  readonly tableName: string;
  readonly tenantKeyColumn?: string;
  readonly ownership?: string;
  readonly exportOrder: number;
  readonly eraseOrder: number;
  readonly exclusionReason?: string;
  readonly foreignKeys?: readonly JsonObject[] | undefined;
}
interface InventoryResolvedTable extends PostgresTableExportSpec { readonly logicalName: string; readonly include: boolean }
type ArtifactInput = Uint8Array | AsyncIterable<Uint8Array>;
export type PostgresQueryRestoreConflictPolicy = "fail-on-existing" | "replace-tenant-after-quiescence" | "import-as-new-tenant";
export type PostgresRestoreKind = "same-owner-repair" | "restore-failover" | "archive-restore" | "export-import" | "restore-test";
export type PostgresRestorePublicationState = "active" | "suspended" | "archived";

const sha256Stream = async (file: string): Promise<{ bytes: number; hex: string }> => {
  const hash = createHash("sha256");
  const info = await stat(file);
  await pipeline(createReadStream(file), async function* (source) { for await (const chunk of source) hash.update(chunk as Uint8Array); yield* []; });
  return { bytes: info.size, hex: hash.digest("hex") };
};
const sha256 = (data: Uint8Array) => createHash("sha256").update(data).digest("hex");
const artifactStream = (artifact: ArtifactInput): AsyncIterable<Uint8Array> => artifact instanceof Uint8Array ? (async function*(){ yield artifact; })() : artifact;

function splitInventoryTableName(name: string, defaultSchema: string): { schemaName: string; tableName: string } {
  const parts = name.split(".").filter((part) => part.length !== 0);
  if (parts.length === 1) return { schemaName: defaultSchema, tableName: parts[0]! };
  if (parts.length === 2) return { schemaName: parts[0]!, tableName: parts[1]! };
  throw postgresError("TENANT_UNAUTHORIZED", "postgres.inventory.validate", `inventory table name ${name} is not table or schema.table`);
}

function normalizeInventoryLogicalName(name: string, defaultSchema: string): string {
  const parsed = splitInventoryTableName(name, defaultSchema);
  return `${parsed.schemaName}.${parsed.tableName}`;
}

function validateForeignKeyCompletion(tables: readonly InventoryResolvedTable[]): void {
  const byName = new Map(tables.map((table) => [table.logicalName, table]));
  for (const table of tables.filter((candidate) => candidate.include)) {
    for (const foreignKey of table.foreignKeys ?? []) {
      const referencedRaw = typeof foreignKey.table === "string" ? foreignKey.table : undefined;
      if (referencedRaw === undefined) throw postgresError("PRIVACY_INVENTORY_MISSING", "postgres.inventory.validate", `foreign-key metadata for ${table.logicalName} lacks a referenced table`);
      const referenced = normalizeInventoryLogicalName(referencedRaw, table.schemaName);
      const parent = byName.get(referenced);
      if (parent === undefined || !parent.include) throw postgresError("PRIVACY_INVENTORY_MISSING", "postgres.inventory.validate", `foreign-key completion violated: ${table.logicalName} references excluded or undeclared ${referenced}`);
      if (parent.exportOrder >= table.exportOrder && parent.logicalName !== table.logicalName) throw postgresError("PRIVACY_INVENTORY_MISSING", "postgres.inventory.validate", `foreign-key dependency order violated: ${table.logicalName} precedes ${referenced}`);
    }
  }
}

/** Resolve and enforce the mandatory portable inventory. Only inventory rows owned
 * by the tenant may be exported or destructively restored/erased. Shared/reference
 * and internal rows must be explicitly excluded; a tenant-looking key column never
 * makes them tenant-owned. */
export function resolvePostgresInventoryTables(inventory: TenantDataInventory | undefined, isolation: PostgresIsolationMode, schemaName?: string): readonly InventoryResolvedTable[] {
  if (inventory === undefined) throw postgresError("PRIVACY_INVENTORY_MISSING", "postgres.inventory.validate", "TenantDataInventory is mandatory for PostgreSQL export/erasure/restore");
  const defaultSchema = isolation === "postgres-schema" ? schemaName ?? "public" : "public";
  const seen = new Set<string>();
  return inventory.tables.map((table) => {
    const parsed = splitInventoryTableName(table.table, defaultSchema);
    if (["pg_catalog", "information_schema", "tenantdb_control"].includes(parsed.schemaName) || parsed.schemaName.startsWith("pg_toast")) {
      throw postgresError("TENANT_UNAUTHORIZED", "postgres.inventory.validate", `inventory table ${table.table} is outside the tenant data boundary`);
    }
    if (isolation === "postgres-schema" && schemaName !== undefined && parsed.schemaName !== schemaName) {
      throw postgresError("TENANT_UNAUTHORIZED", "postgres.inventory.validate", `inventory table ${table.table} is outside the tenant schema`);
    }
    if (table.includeInTenantExport && table.ownership !== "tenant") {
      throw postgresError("TENANT_UNAUTHORIZED", "postgres.inventory.validate", `inventory table ${table.table} is ${table.ownership}, not tenant-owned`);
    }
    if (isolation === "postgres-query" && table.includeInTenantExport && table.tenantKeyColumn.length === 0) {
      throw postgresError("TENANT_UNAUTHORIZED", "postgres.inventory.validate", `inventory table ${table.table} has no tenant-key filter; unfiltered shared-table export is forbidden`);
    }
    if (!table.includeInTenantExport && table.exclusionReason === undefined) {
      throw postgresError("PRIVACY_INVENTORY_MISSING", "postgres.inventory.validate", `inventory table ${table.table} is excluded without a documented reason`);
    }
    const logicalName = `${parsed.schemaName}.${parsed.tableName}`;
    if (seen.has(logicalName)) throw postgresError("TENANT_UNAUTHORIZED", "postgres.inventory.validate", `duplicate inventory table ${logicalName}`);
    seen.add(logicalName);
    return { logicalName, schemaName: parsed.schemaName, tableName: parsed.tableName, ...(table.tenantKeyColumn.length === 0 ? {} : { tenantKeyColumn: table.tenantKeyColumn }), ownership: table.ownership, exportOrder: table.exportOrder, eraseOrder: table.eraseOrder, foreignKeys: table.foreignKeys as readonly JsonObject[] | undefined, ...(table.exclusionReason === undefined ? {} : { exclusionReason: table.exclusionReason }), include: table.includeInTenantExport };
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

async function copyStreamToFile(source: NodeJS.ReadableStream, file: string): Promise<{ bytes: number; hex: string }> {
  const hash = createHash("sha256");
  let bytes = 0;
  await pipeline(source, async function* (stream) {
    for await (const chunk of stream) {
      const data = chunk instanceof Uint8Array ? chunk : new Uint8Array(chunk as never);
      bytes += data.length;
      if (BigInt(bytes) >= 8589934592n) throw postgresError("ARTIFACT_FORMAT_UNSUPPORTED", "postgres.export.copy", "single COPY member exceeds the tdbtar1 8 GiB bound");
      hash.update(data);
      yield data;
    }
  }, createWriteStream(file, { mode: 0o600 }));
  return { bytes, hex: hash.digest("hex") };
}

/** Export the tenant through COPY into bounded staging files, then stream tdbtar1
 * and tdba1 production. Member payloads are never concatenated in memory. The legacy
 * return API necessarily reads the completed authenticated artifact after staging;
 * callers needing strict end-to-end bounded output can use artifactOutPath. */
export async function exportPostgresTenantBundle(
  connection: PostgresLowLevelConnection,
  input: {
    readonly tenantKey: TenantKey; readonly isolation: PostgresIsolationMode; readonly schemaName?: string; readonly inventory: TenantDataInventory;
    readonly artifactId?: string; readonly purpose?: TenantArtifactManifestHeader["purpose"]; readonly compression?: "none" | "zstd";
    readonly encryptionMaterial?: Tdba1EncryptionMaterial; readonly encryption?: TenantArtifactManifestHeader["encryption"]; readonly artifactOutPath?: string; readonly tempDir?: string; readonly retentionClass?: string; readonly retainUntil?: Date;
  },
): Promise<{ readonly artifact: Uint8Array; readonly manifest: TenantArtifactManifestHeader }> {
  const tenantKey = parseTenantKey(input.tenantKey);
  const tables = resolvePostgresInventoryTables(input.inventory, input.isolation, input.schemaName);
  validateForeignKeyCompletion(tables);
  const dir = await mkdtemp(path.join(input.tempDir ?? tmpdir(), "tenantdb-pg-export-"));
  await connection.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
  try {
    await mkdir(path.join(dir, "tables"), { recursive: true, mode: 0o700 });
    const tableManifest: TableArtifactEntry[] = [];
    const embeddedTables: Record<string, unknown>[] = [];
    const exclusions: Record<string, unknown>[] = [];
    const snapshotId = String((await connection.query<{ snapshot: string }>(`SELECT pg_current_snapshot()::text AS snapshot`))[0]?.snapshot ?? "");
    if (snapshotId.length === 0) throw postgresError("ARTIFACT_CORRUPT", "postgres.export.snapshot", "postgres copy snapshot identifier is absent");
    let ordinal = 0;
    for (const table of tables) {
      if (!table.include) {
        tableManifest.push({ table: table.logicalName, ...(table.tenantKeyColumn === undefined ? {} : { tenantKeyColumn: table.tenantKeyColumn }), exportOrder: table.exportOrder, eraseOrder: table.eraseOrder, rowCount: 0n, byteLength: 0n, checksumSha256: "0".repeat(64), foreignKeys: table.foreignKeys ?? [], includeInArtifact: false, ...(table.exclusionReason === undefined ? {} : { exclusionReason: table.exclusionReason }) });
        exclusions.push({ table: table.logicalName, reason: table.exclusionReason ?? "excluded by tenant data inventory" });
        continue;
      }
      ordinal += 1;
      const columns = await tableColumns(connection, table.schemaName, table.tableName);
      if (columns.length === 0) throw postgresError("ARTIFACT_CORRUPT", "postgres.export.copy", `inventory table ${table.logicalName} does not exist or has no columns`);
      const columnList = columns.map(quotePostgresIdentifier).join(", ");
      const order = columns.map((_, index) => `${index + 1}`).join(", ");
      const filter = input.isolation === "postgres-query" ? ` WHERE ${quotePostgresIdentifier(table.tenantKeyColumn ?? "")} = '${tenantKey}'::uuid` : "";
      const copySql = `COPY (SELECT ${columnList} FROM ${quotePostgresQualifiedName(table.schemaName, table.tableName)}${filter} ORDER BY ${order}) TO STDOUT WITH (${POSTGRES_COPY_CSV_EXPORT_SETTINGS})`;
      const memberName = `tables/${String(ordinal).padStart(6, "0")}.csv`;
      const memberPath = path.join(dir, memberName);
      const copied = await copyStreamToFile(await connection.copyToStdout(copySql), memberPath);
      const countSql = `SELECT count(*)::bigint AS n FROM ${quotePostgresQualifiedName(table.schemaName, table.tableName)}${filter}`;
      const rowCount = BigInt((await connection.query<{ n: bigint }>(countSql))[0]?.n ?? 0n);
      tableManifest.push({ table: table.logicalName, ...(table.tenantKeyColumn === undefined ? {} : { tenantKeyColumn: table.tenantKeyColumn }), exportOrder: table.exportOrder, eraseOrder: table.eraseOrder, rowCount, byteLength: BigInt(copied.bytes), checksumSha256: copied.hex, foreignKeys: table.foreignKeys ?? [], includeInArtifact: true });
      embeddedTables.push({ schema: table.schemaName, table: table.tableName, member: memberName, columns: [...columns], ...(table.tenantKeyColumn === undefined ? {} : { tenantKeyColumn: table.tenantKeyColumn }), rowCount: Number(rowCount), byteLength: copied.bytes, sha256: copied.hex, foreignKeys: table.foreignKeys ?? [] });
    }
    const artifactId = input.artifactId ?? createUuidV7();
    const createdAt = new Date().toISOString();
    const manifestJson = canonicalJsonBytes({ format: "postgres-copy-bundle/v1", formatVersion: 1, artifactId, artifactKind: "postgres-copy-bundle", tenantKey, isolation: input.isolation, inventoryVersion: input.inventory.inventoryVersion, snapshotId, createdAt, csv: { format: "postgres-copy-csv", header: true, null: "\\N", quote: "all" }, tables: embeddedTables, exclusions } as never);
    await writeFile(path.join(dir, "manifest.json"), manifestJson, { mode: 0o600 });
    const entries = [
      { name: "manifest.json", byteLength: manifestJson.length, stream: (async function*(){ yield* createReadStream(path.join(dir, "manifest.json")); })() },
      ...embeddedTables.map((table) => ({ name: String(table.member), byteLength: Number(table.byteLength), stream: (async function*(){ yield* createReadStream(path.join(dir, String(table.member))); })() })),
    ];
    const tarPath = path.join(dir, "payload.tar");
    await pipeline(Readable.from(buildTdbtar1Stream(entries)), createWriteStream(tarPath, { mode: 0o600 }));
    const tarDigest = await sha256Stream(tarPath);
    const encrypted = input.encryption !== undefined;
    const manifest: TenantArtifactManifestHeader = {
      formatVersion: 1, envelope: "tdba1", artifactId, purpose: input.purpose ?? "export", artifactKind: "postgres-copy-bundle", engine: "postgres", isolation: input.isolation,
      tenantKey, ...(input.schemaName === undefined ? {} : { schemaName: input.schemaName }), coverage: "export-snapshot", tableManifest, payloadMediaType: "application/vnd.tenantdb.tdbtar1", compression: input.compression ?? "none",
      ...(input.encryption === undefined ? {} : { encryption: input.encryption }), payloadByteLength: BigInt(tarDigest.bytes), ...(encrypted ? {} : { payloadSha256: tarDigest.hex }), createdAt: createdAt as never,
    };
    const artifactPath = input.artifactOutPath ?? path.join(dir, "artifact.tdba1");
    await pipeline(Readable.from(encodeTdba1EnvelopeStream(manifest, createReadStream(tarPath), { ...(input.encryptionMaterial === undefined ? {} : { encryptionMaterial: input.encryptionMaterial }) })), createWriteStream(artifactPath, { mode: 0o600 }));
    await connection.execute("COMMIT");
    // Catalog the authenticated artifact immediately after the read-only snapshot
    // transaction commits. The catalog row is control-plane metadata, not snapshot
    // data; writing it inside BEGIN READ ONLY would correctly be rejected by PG.
    const retentionClass = input.retentionClass ?? "tenant-data";
    if (retentionClass.length === 0 || retentionClass.length > 128 || /[\u0000-\u001f\u007f]/.test(retentionClass)) throw postgresError("TENANT_UNAUTHORIZED", "postgres.export.retention", "artifact retention class is malformed");
    if (input.retainUntil !== undefined && Number.isNaN(input.retainUntil.getTime())) throw postgresError("TENANT_UNAUTHORIZED", "postgres.export.retention", "artifact retainUntil must be a finite timestamp");
    await connection.execute(
      `INSERT INTO tenantdb_control.artifact_catalog(artifact_id,tenant_key,purpose,state,locator_uri,manifest_sha256,retention_class,retain_until,validated_at)
       VALUES($1,$2::uuid,$3,'available',$4,$5,$6,$7,now())
       ON CONFLICT(artifact_id) DO NOTHING`,
      [artifactId, tenantKey, manifest.purpose ?? "export", input.artifactOutPath === undefined ? `tenantdb-artifact://${artifactId}` : `file://${input.artifactOutPath}`, sha256(new TextEncoder().encode(canonicalTdba1HeaderJson(manifest))), retentionClass, input.retainUntil ?? null],
    );
    await emitPostgresControlAuditEvent(connection, { eventType: "postgres.export.copy-bundle", actorRef: "postgres-control-plane", outcome: "success", tenantKey, artifactId });
    return { artifact: new Uint8Array(await readFile(artifactPath)), manifest };
  } catch (error) {
    await connection.execute("ROLLBACK").catch(() => 0n);
    throw error;
  } finally { await rm(dir, { recursive: true, force: true }); }
}

async function readTarMember(file: string, offset: number, length: number, maximum: number): Promise<Uint8Array> {
  if (length > maximum) throw postgresError("ARTIFACT_FORMAT_UNSUPPORTED", "postgres.restore.manifest", "artifact manifest member exceeds its bound");
  const chunks: Uint8Array[] = [];
  for await (const chunk of createReadStream(file, { start: offset, end: offset + length - 1 })) chunks.push(chunk as Uint8Array);
  return Buffer.concat(chunks.map((chunk) => Buffer.from(chunk)));
}
async function hashTarMember(file: string, offset: number, length: number): Promise<string> {
  const hash = createHash("sha256");
  for await (const chunk of createReadStream(file, { start: offset, end: offset + length - 1 })) hash.update(chunk as Uint8Array);
  return hash.digest("hex");
}

async function decodeMaterialAndArtifactStream(artifact: ArtifactInput, input: { encryptionMaterial?: Tdba1EncryptionMaterial; keyProvider?: KeyProvider }): Promise<{ stream: AsyncIterable<Uint8Array>; material?: Tdba1EncryptionMaterial }> {
  if (input.encryptionMaterial !== undefined || input.keyProvider === undefined) {
    return { stream: artifactStream(artifact), ...(input.encryptionMaterial === undefined ? {} : { material: input.encryptionMaterial }) };
  }
  const iterator = artifactStream(artifact)[Symbol.asyncIterator]();
  const chunks: Uint8Array[] = [];
  let length = 0;
  while (length < 10) {
    const next = await iterator.next();
    if (next.done === true) throw postgresError("ARTIFACT_CORRUPT", "tdba1.decodeStream", "artifact is truncated before the fixed envelope prefix");
    chunks.push(next.value); length += next.value.length;
  }
  let prefix = Buffer.concat(chunks.map((chunk) => Buffer.from(chunk)));
  const headerLength = prefix.readUInt32BE(6);
  if (headerLength > 16 * 1024 * 1024) throw postgresError("ARTIFACT_CORRUPT", "tdba1.decodeStream", "canonical artifact header length exceeds the 16 MiB tdba1 v1 limit");
  while (prefix.length < 10 + headerLength) {
    const next = await iterator.next();
    if (next.done === true) throw postgresError("ARTIFACT_CORRUPT", "tdba1.decodeStream", "artifact is truncated inside the canonical header");
    chunks.push(next.value); prefix = Buffer.concat(chunks.map((chunk) => Buffer.from(chunk)));
  }
  const header = parseCanonicalJsonBytes(new Uint8Array(prefix.subarray(10, 10 + headerLength))) as unknown as TenantArtifactManifestHeader;
  const material = await materialForDecode(header, input);
  const stream = (async function*(){
    yield new Uint8Array(prefix);
    for (;;) { const next = await iterator.next(); if (next.done === true) return; yield next.value; }
  })();
  return { stream, ...(material === undefined ? {} : { material }) };
}

function resolveConflictPolicy(input: { conflictPolicy?: PostgresQueryRestoreConflictPolicy; importAsNewTenant?: boolean }): PostgresQueryRestoreConflictPolicy {
  if (input.conflictPolicy !== undefined) return input.conflictPolicy;
  if (input.importAsNewTenant === true) return "import-as-new-tenant";
  throw postgresError("TENANT_UNAUTHORIZED", "postgres.restore.policy", "an explicit restore conflict policy is required");
}

function resolveRestorePublication(input: { conflictPolicy: PostgresQueryRestoreConflictPolicy; restoreKind?: PostgresRestoreKind; publicationState?: PostgresRestorePublicationState }): { kind: PostgresRestoreKind; state: PostgresRestorePublicationState } {
  const kind = input.restoreKind ?? (input.conflictPolicy === "import-as-new-tenant" ? "export-import" : "same-owner-repair");
  const requested = input.publicationState ?? (kind === "restore-test" ? "archived" : "active");
  const allowed: Readonly<Record<PostgresRestoreKind, readonly PostgresRestorePublicationState[]>> = {
    "same-owner-repair": ["active", "suspended"],
    "restore-failover": ["active", "suspended"],
    "archive-restore": ["active", "suspended", "archived"],
    "export-import": ["active", "suspended"],
    "restore-test": ["archived"],
  };
  if (!allowed[kind].includes(requested)) {
    throw postgresError("TENANT_STATE_CONFLICT", "postgres.restore.policy", `restore kind ${kind} cannot publish tenant state ${requested}`);
  }
  return { kind, state: requested };
}

export async function restorePostgresTenantBundle(
  connection: PostgresLowLevelConnection,
  input: {
    readonly artifact: ArtifactInput; readonly isolation: PostgresIsolationMode; readonly targetTenantKey: TenantKey; readonly targetSchemaName?: string; readonly expectedTenantKey?: TenantKey;
    readonly inventory?: TenantDataInventory; readonly conflictPolicy?: PostgresQueryRestoreConflictPolicy; readonly importAsNewTenant?: boolean; readonly restoreKind?: PostgresRestoreKind; readonly publicationState?: PostgresRestorePublicationState; readonly encryptionMaterial?: Tdba1EncryptionMaterial; readonly keyProvider?: KeyProvider; readonly tempDir?: string;
  },
): Promise<{ readonly restoredTables: readonly string[]; readonly rowsInserted: bigint; readonly artifactTenantKey: TenantKey; readonly policy: PostgresQueryRestoreConflictPolicy; readonly restoreKind: PostgresRestoreKind; readonly publicationState: PostgresRestorePublicationState }> {
  const op = "postgres.restore.copy-bundle";
  const policy = resolveConflictPolicy(input);
  const publication = resolveRestorePublication({ ...input, conflictPolicy: policy });
  if (input.inventory === undefined) throw postgresError("PRIVACY_INVENTORY_MISSING", op, "restore requires the mandatory tenant data inventory");
  const dir = await mkdtemp(path.join(input.tempDir ?? tmpdir(), "tenantdb-pg-restore-"));
  try {
    const tarPath = path.join(dir, "payload.tar");
    const out = createWriteStream(tarPath, { mode: 0o600 });
    const sink = {
      async write(chunk: Uint8Array) { if (!out.write(chunk)) await once(out, "drain"); },
      async commit() { out.end(); await once(out, "finish"); },
      async abort() { out.destroy(); },
    };
    const decodedInput = await decodeMaterialAndArtifactStream(input.artifact, input);
    const metadata = await decodeTdba1EnvelopeStreamToStaging(decodedInput.stream, sink, { ...(decodedInput.material === undefined ? {} : { encryptionMaterial: decodedInput.material }) });
    const first = { header: metadata.header };
    if (first.header.artifactKind !== "postgres-copy-bundle") throw postgresError("ARTIFACT_FORMAT_UNSUPPORTED", "postgres.restore.envelope", "artifact kind is not postgres-copy-bundle");
    if (first.header.isolation !== input.isolation) throw postgresError("ARTIFACT_FORMAT_UNSUPPORTED", "postgres.restore.envelope", "artifact isolation does not match the restore target");
    if (first.header.tenantKey === undefined && input.expectedTenantKey === undefined) throw postgresError("ARTIFACT_CORRUPT", "postgres.restore.envelope", "artifact header lacks tenantKey");
    const artifactTenantKey = parseTenantKey(first.header.tenantKey ?? input.expectedTenantKey!);
    if (input.expectedTenantKey !== undefined && artifactTenantKey !== parseTenantKey(input.expectedTenantKey)) throw postgresError("ARTIFACT_CORRUPT", "postgres.restore.envelope", "artifact tenant key does not match expected tenant");
    await assertPostgresRestoreNotSuppressed(connection, artifactTenantKey);
    const targetTenantKey = parseTenantKey(input.targetTenantKey);
    if (targetTenantKey !== artifactTenantKey) await assertPostgresRestoreNotSuppressed(connection, targetTenantKey);
    const validation = await validateTdbtar1Stream(createReadStream(tarPath));
    const members = new Map(validation.entries.map((entry) => [entry.name, entry]));
    const manifestEntry = members.get("manifest.json");
    if (manifestEntry === undefined) throw postgresError("ARTIFACT_CORRUPT", "postgres.restore.manifest", "postgres copy bundle lacks manifest.json");
    const embedded = parseCanonicalJsonBytes(await readTarMember(tarPath, manifestEntry.dataOffset, manifestEntry.byteLength, 1024 * 1024)) as Record<string, unknown>;
    if (embedded.formatVersion !== 1 || embedded.artifactId !== first.header.artifactId || embedded.tenantKey !== artifactTenantKey || !Array.isArray(embedded.tables) || embedded.inventoryVersion !== input.inventory.inventoryVersion) {
      throw postgresError("ARTIFACT_CORRUPT", "postgres.restore.manifest", "embedded copy-bundle manifest is inconsistent with the envelope or inventory");
    }
    const csv = embedded.csv as Record<string, unknown> | undefined;
    if (embedded.format !== "postgres-copy-bundle/v1" || embedded.artifactKind !== "postgres-copy-bundle" || embedded.isolation !== input.isolation || csv?.format !== "postgres-copy-csv" || csv.header !== true || csv.null !== "\\N" || csv.quote !== "all") {
      throw postgresError("ARTIFACT_FORMAT_UNSUPPORTED", "postgres.restore.manifest", "portable postgres copy-bundle manifest profile is unsupported");
    }
    const tables = embedded.tables as readonly JsonObject[];
    const inventoryTables = resolvePostgresInventoryTables(input.inventory, input.isolation, input.targetSchemaName ?? first.header.schemaName);
    validateForeignKeyCompletion(inventoryTables);
    const expectedIncluded = new Map(inventoryTables.filter((table) => table.include && table.ownership === "tenant").map((table) => [table.logicalName, table]));
    const artifactLogicals = new Set<string>();
    if (validation.entries.length !== tables.length + 1) throw postgresError("ARTIFACT_CORRUPT", "postgres.restore.manifest", "copy bundle contains unexpected archive members");
    for (const [tableIndex, table] of tables.entries()) {
      const logical = typeof table.schema === "string" && table.schema.length !== 0 ? `${table.schema}.${String(table.table)}` : String(table.table);
      artifactLogicals.add(logical);
      const inventoryTable = expectedIncluded.get(logical);
      if (inventoryTable === undefined) throw postgresError("ARTIFACT_CORRUPT", "postgres.restore.manifest", `artifact table ${logical} is absent from tenant-only inventory`);
      const member = String(table.member);
      const expectedMember = `tables/${String(tableIndex + 1).padStart(6, "0")}.csv`;
      if (!/^tables\/\d{6}\.csv$/.test(member) || member !== expectedMember) throw postgresError("ARTIFACT_CORRUPT", "postgres.restore.manifest", `artifact member ${member} is not the contiguous ordinal ${expectedMember}`);
      const info = members.get(member);
      if (info === undefined) throw postgresError("ARTIFACT_CORRUPT", "postgres.restore.manifest", `artifact member ${member} is absent`);
    }
    if (artifactLogicals.size !== expectedIncluded.size || ![...expectedIncluded.keys()].every((name) => artifactLogicals.has(name))) {
      throw postgresError("ARTIFACT_CORRUPT", "postgres.restore.manifest", "artifact table set is incomplete or does not match the tenant-only inventory");
    }

    const stage = `tdb_stage_${randomBytes(8).toString("hex")}`;
    const restored: string[] = [];
    let rowsInserted = 0n;
    await connection.execute("BEGIN");
    try {
      await connection.execute(`SELECT pg_advisory_xact_lock($1::bigint)`, [tenantLifecycleAdvisoryLockKey(targetTenantKey)]);
      const lifecycleRows = await connection.query<{ state: string }>(`SELECT state FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid FOR UPDATE`, [targetTenantKey]);
      const lifecycleState = lifecycleRows[0]?.state;
      if (lifecycleState === undefined) throw postgresError("TENANT_NOT_FOUND", "postgres.restore.lifecycle", "restore target tenant lifecycle row is absent");
      const admitted = policy === "import-as-new-tenant" ? ["provisioning", "restoring"] : ["active", "provisioning", "restoring"];
      if (!admitted.includes(lifecycleState)) throw postgresError("TENANT_STATE_CONFLICT", "postgres.restore.lifecycle", `tenant lifecycle state ${lifecycleState} does not admit restore policy ${policy}`);
      await connection.execute(`UPDATE tenantdb_control.tenant_lifecycle SET state='restoring',record_version=record_version+1,updated_at=now() WHERE tenant_key=$1::uuid`, [targetTenantKey]);
      await connection.execute(`CREATE SCHEMA ${quotePostgresIdentifier(stage)}`);
      const stagedTables: { logical: string; source: { schemaName: string; tableName: string }; targetSchema: string; tenantKeyColumn?: string; columns: readonly string[]; stagedCount: bigint }[] = [];
      for (const [tableIndex, table] of tables.entries()) {
        const logical = typeof table.schema === "string" && table.schema.length !== 0 ? `${table.schema}.${String(table.table)}` : String(table.table);
        const member = String(table.member);
        const info = members.get(member)!;
        const digest = await hashTarMember(tarPath, info.dataOffset, info.byteLength);
        if (digest !== table.sha256 || info.byteLength !== Number(table.byteLength)) throw postgresError("ARTIFACT_CORRUPT", "postgres.restore.manifest", `artifact member ${member} checksum or byte length mismatch`);
        const headerEntry = first.header.tableManifest?.find((candidate) => candidate.table === logical && candidate.includeInArtifact);
        if (headerEntry !== undefined && (headerEntry.checksumSha256 !== table.sha256 || headerEntry.rowCount !== BigInt(String(table.rowCount)))) throw postgresError("ARTIFACT_CORRUPT", "postgres.restore.manifest", `envelope table manifest mismatch for ${logical}`);
        const source = { schemaName: String(table.schema), tableName: String(table.table) };
        const targetSchema = input.isolation === "postgres-schema" ? input.targetSchemaName ?? first.header.schemaName : source.schemaName;
        if (targetSchema === undefined) throw postgresError("RESTORE_FAILED", "postgres.restore.staging", "postgres-schema restore requires a target schema");
        await connection.execute(`CREATE TABLE ${quotePostgresQualifiedName(stage, source.tableName)} (LIKE ${quotePostgresQualifiedName(targetSchema, source.tableName)} INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY)`);
        const artifactColumns = Array.isArray(table.columns) ? table.columns.map(String) : undefined;
        const copyColumns = artifactColumns === undefined ? "" : ` (${artifactColumns.map(quotePostgresIdentifier).join(", ")})`;
        await connection.copyFromStdin(`COPY ${quotePostgresQualifiedName(stage, source.tableName)}${copyColumns} FROM STDIN WITH (${POSTGRES_COPY_CSV_SETTINGS})`, createReadStream(tarPath, { start: info.dataOffset, end: info.dataOffset + info.byteLength - 1 }));
        const stagedCount = (await connection.query<{ n: bigint }>(`SELECT count(*)::bigint AS n FROM ${quotePostgresQualifiedName(stage, source.tableName)}`))[0]?.n ?? 0n;
        if (stagedCount !== BigInt(String(table.rowCount))) throw postgresError("ARTIFACT_CORRUPT", "postgres.restore.validate", `restored row count mismatch for ${logical}`);
        rowsInserted += stagedCount;
        const tenantKeyColumn = typeof table.tenantKeyColumn === "string" && table.tenantKeyColumn.length !== 0 ? table.tenantKeyColumn : undefined;
        if (tenantKeyColumn !== undefined && targetTenantKey !== artifactTenantKey) await connection.execute(`UPDATE ${quotePostgresQualifiedName(stage, source.tableName)} SET ${quotePostgresIdentifier(tenantKeyColumn)}=$1::uuid`, [targetTenantKey]);
        const columns = await tableColumns(connection, targetSchema, source.tableName);
        if (artifactColumns !== undefined && artifactColumns.join("\0") !== columns.join("\0")) throw postgresError("ARTIFACT_FORMAT_UNSUPPORTED", "postgres.restore.manifest", `artifact column layout for ${logical} does not match the restore target`);
        stagedTables.push({ logical, source, targetSchema, ...(tenantKeyColumn === undefined ? {} : { tenantKeyColumn }), columns, stagedCount });
      }
      let existingRows = 0n;
      for (const stagedTable of stagedTables) {
        if (input.isolation === "postgres-query" && stagedTable.tenantKeyColumn !== undefined) existingRows += (await connection.query<{ n: bigint }>(`SELECT count(*)::bigint AS n FROM ${quotePostgresQualifiedName(stagedTable.targetSchema, stagedTable.source.tableName)} WHERE ${quotePostgresIdentifier(stagedTable.tenantKeyColumn)}=$1::uuid`, [targetTenantKey]))[0]?.n ?? 0n;
        else if (input.isolation === "postgres-schema") existingRows += (await connection.query<{ n: bigint }>(`SELECT count(*)::bigint AS n FROM ${quotePostgresQualifiedName(stagedTable.targetSchema, stagedTable.source.tableName)}`))[0]?.n ?? 0n;
      }
      if (existingRows !== 0n && policy === "fail-on-existing") throw postgresError("TENANT_STATE_CONFLICT", "postgres.restore.apply", "tenant rows already exist and conflict policy is fail-on-existing");
      if (policy === "replace-tenant-after-quiescence") {
        for (const stagedTable of [...stagedTables].reverse()) {
          if (input.isolation === "postgres-query") {
            if (stagedTable.tenantKeyColumn === undefined) throw postgresError("RESTORE_FAILED", "postgres.restore.apply", `cannot safely replace unfiltered rows in ${stagedTable.targetSchema}.${stagedTable.source.tableName}`);
            await connection.execute(`DELETE FROM ${quotePostgresQualifiedName(stagedTable.targetSchema, stagedTable.source.tableName)} WHERE ${quotePostgresIdentifier(stagedTable.tenantKeyColumn)}=$1::uuid`, [targetTenantKey]);
          } else await connection.execute(`DELETE FROM ${quotePostgresQualifiedName(stagedTable.targetSchema, stagedTable.source.tableName)}`);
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
      await connection.execute(`UPDATE tenantdb_control.tenant_lifecycle SET state=$2,lifecycle_generation=CASE WHEN $3 THEN lifecycle_generation+1 ELSE lifecycle_generation END,record_version=record_version+1,updated_at=now() WHERE tenant_key=$1::uuid`, [targetTenantKey, publication.state, policy === "import-as-new-tenant"]);
      await connection.execute(`DROP SCHEMA ${quotePostgresIdentifier(stage)} CASCADE`);
      await connection.execute("COMMIT");
      await emitPostgresControlAuditEvent(connection, { eventType: "postgres.restore.copy-bundle", actorRef: "postgres-control-plane", outcome: "success", tenantKey: targetTenantKey, artifactId: first.header.artifactId });
    } catch (error) {
      await connection.execute("ROLLBACK").catch(() => 0n);
      throw error;
    }
    return { restoredTables: restored, rowsInserted, artifactTenantKey, policy, restoreKind: publication.kind, publicationState: publication.state };
  } finally { await rm(dir, { recursive: true, force: true }); }
}
