import { existsSync, statSync } from "node:fs";
import { TenantDbError } from "../core/errors.js";
import type { DatabaseId, TenantKey } from "../core/ids.js";
import { NodeSqliteAdapter } from "./adapter.js";
import { hashFile, removePublishableSidecars } from "./artifact-files.js";
import { SQLITE_DEFAULTS, type TenantDbSchemaStateRow } from "./types.js";

export type SqliteIntegrityLevel = "open" | "quick" | "full";

export interface SqliteImageIdentityExpectation {
  readonly tenantKey?: TenantKey;
  readonly databaseId: DatabaseId;
  readonly shardId: bigint | number;
  readonly isolation: "sqlite-query" | "sqlite-database";
  readonly lifecycleGeneration?: bigint;
  readonly physicalShardIndex?: bigint | number;
}

export interface SqliteImageValidationReport {
  readonly path: string;
  readonly byteLength: bigint;
  readonly sha256: string;
  readonly applicationId: number;
  readonly userVersion: number;
  readonly pageCount: bigint;
  readonly integrityLevel: SqliteIntegrityLevel;
  readonly quickCheckPassed?: boolean;
  readonly integrityCheckPassed?: boolean;
  readonly foreignKeyCheckPassed?: boolean;
  readonly schemaState?: TenantDbSchemaStateRow;
}

function corrupt(op: string, message: string): TenantDbError {
  return new TenantDbError("DATABASE_CORRUPT", { op, backend: "sqlite", retryable: false, message });
}

function bigintish(value: unknown): bigint {
  if (typeof value === "bigint") return value;
  if (typeof value === "number" && Number.isSafeInteger(value)) return BigInt(value);
  if (typeof value === "string" && /^(?:0|-?[1-9]\d*)$/.test(value)) return BigInt(value);
  return -1n;
}

function rows(db: { prepare(sql: string): { all(...params: never[]): unknown[] } }, sql: string): readonly Record<string, unknown>[] {
  return db.prepare(sql).all().map((row) => Object.fromEntries(Object.entries(row as Record<string, unknown>)));
}

export function validateSqliteImageFile(
  imagePath: string,
  options: {
    readonly expectedIdentity?: SqliteImageIdentityExpectation;
    readonly integrityLevel?: SqliteIntegrityLevel;
    readonly normalizeWal?: boolean;
    readonly checkpointForPublish?: boolean;
  } = {},
): SqliteImageValidationReport {
  const op = "sqlite.validateImage";
  if (!existsSync(imagePath) || !statSync(imagePath).isFile()) throw corrupt(op, "staged SQLite image is missing");
  const level = options.integrityLevel ?? "open";
  const adapter = new NodeSqliteAdapter();
  const db = adapter.open(imagePath);
  let schemaState: TenantDbSchemaStateRow | undefined;
  let quickCheckPassed: boolean | undefined;
  let integrityCheckPassed: boolean | undefined;
  let foreignKeyCheckPassed: boolean | undefined;
  try {
    if (options.normalizeWal === true) db.exec("PRAGMA journal_mode = WAL");
    db.exec("PRAGMA synchronous = FULL");
    db.exec("PRAGMA foreign_keys = ON");
    const applicationId = Number((db.prepare("PRAGMA application_id").get() as Record<string, unknown>).application_id);
    const userVersion = Number((db.prepare("PRAGMA user_version").get() as Record<string, unknown>).user_version);
    if (applicationId !== SQLITE_DEFAULTS.applicationId || userVersion !== SQLITE_DEFAULTS.metadataVersion) {
      throw corrupt(op, "SQLite image has a foreign application ID or unsupported tenant-db metadata version");
    }
    const identity = rows(db, "SELECT * FROM _tenant_db_identity WHERE singleton = 1")[0];
    if (identity === undefined) throw corrupt(op, "SQLite image is missing tenant-db identity metadata");
    if (options.expectedIdentity !== undefined) {
      const expected = options.expectedIdentity;
      const valid = String(identity.database_id) === expected.databaseId
        && bigintish(identity.shard_id) === BigInt(expected.shardId)
        && String(identity.isolation) === expected.isolation
        && (expected.tenantKey === undefined || identity.tenant_key === expected.tenantKey)
        && (expected.lifecycleGeneration === undefined || bigintish(identity.lifecycle_generation) === expected.lifecycleGeneration)
        && (expected.physicalShardIndex === undefined || bigintish(identity.physical_shard_index) === BigInt(expected.physicalShardIndex));
      if (!valid) throw corrupt(op, "SQLite image identity does not match expected tenant/placement metadata");
    }
    const schema = rows(db, "SELECT * FROM _tenant_db_schema_state WHERE singleton = 1")[0];
    if (schema !== undefined) {
      schemaState = {
        schemaUnitId: String(schema.schema_unit_id),
        targetSchemaVersion: bigintish(schema.target_schema_version),
        ...(schema.applied_schema_version == null ? {} : { appliedSchemaVersion: bigintish(schema.applied_schema_version) }),
        minimumToleratedSchemaVersion: bigintish(schema.minimum_tolerated_schema_version),
        ...(typeof schema.schema_fingerprint === "string" ? { schemaFingerprint: schema.schema_fingerprint } : {}),
        state: String(schema.state) as TenantDbSchemaStateRow["state"],
        updatedAtUnixMs: bigintish(schema.updated_at_unix_ms),
      };
    }
    if (level !== "open") {
      const quick = rows(db, "PRAGMA quick_check");
      quickCheckPassed = quick.length > 0 && quick.every((row) => Object.values(row)[0] === "ok");
      if (!quickCheckPassed) throw corrupt(op, "SQLite image quick_check failed");
    }
    if (level === "full") {
      const integrity = rows(db, "PRAGMA integrity_check");
      integrityCheckPassed = integrity.length > 0 && integrity.every((row) => Object.values(row)[0] === "ok");
      const foreign = rows(db, "PRAGMA foreign_key_check");
      foreignKeyCheckPassed = foreign.length === 0;
      if (!integrityCheckPassed || !foreignKeyCheckPassed) throw corrupt(op, "SQLite image full integrity or foreign-key validation failed");
    }
    const pageCount = bigintish((db.prepare("PRAGMA page_count").get() as Record<string, unknown>).page_count);
    if (options.checkpointForPublish === true) {
      const checkpoint = rows(db, "PRAGMA wal_checkpoint(TRUNCATE)")[0];
      if (bigintish(checkpoint?.busy ?? 0) !== 0n) throw new TenantDbError("DATABASE_BUSY", { op, backend: "sqlite", retryable: true, message: "staged SQLite image checkpoint could not truncate WAL" });
    }
    db.close();
    removePublishableSidecars(imagePath);
    const measured = statSync(imagePath);
    return {
      path: imagePath,
      byteLength: BigInt(measured.size),
      sha256: "",
      applicationId,
      userVersion,
      pageCount,
      integrityLevel: level,
      ...(quickCheckPassed === undefined ? {} : { quickCheckPassed }),
      ...(integrityCheckPassed === undefined ? {} : { integrityCheckPassed }),
      ...(foreignKeyCheckPassed === undefined ? {} : { foreignKeyCheckPassed }),
      ...(schemaState === undefined ? {} : { schemaState }),
    };
  } catch (error) {
    if (db.isOpen) {
      try { db.close(); } catch { }
    }
    throw error;
  }
}

export async function validateSqliteImageFileAndDigest(
  imagePath: string,
  options: Parameters<typeof validateSqliteImageFile>[1] = {},
): Promise<SqliteImageValidationReport> {
  const report = validateSqliteImageFile(imagePath, options);
  const measured = await hashFile(imagePath);
  return { ...report, byteLength: measured.byteLength, sha256: measured.sha256 };
}

export function rewriteSqliteImageIdentity(
  imagePath: string,
  identity: {
    readonly namespaceId: string;
    readonly tenantKey?: TenantKey;
    readonly databaseId: DatabaseId;
    readonly shardId: bigint | number;
    readonly lifecycleGeneration: bigint;
    readonly schemaUnitId: string;
    readonly physicalShardIndex?: bigint | number;
  },
): void {
  const adapter = new NodeSqliteAdapter();
  const db = adapter.open(imagePath);
  try {
    db.exec("PRAGMA journal_mode = WAL");
    db.prepare(`UPDATE _tenant_db_identity SET namespace_id=?, shard_id=?, database_id=?, tenant_key=?, isolation=?, physical_shard_index=?, lifecycle_generation=? WHERE singleton=1`)
      .run(...([
        identity.namespaceId,
        BigInt(identity.shardId),
        identity.databaseId,
        identity.tenantKey ?? null,
        identity.physicalShardIndex === undefined ? "sqlite-database" : "sqlite-query",
        identity.physicalShardIndex === undefined ? null : BigInt(identity.physicalShardIndex),
        identity.lifecycleGeneration,
      ] as never[]));
    db.prepare("UPDATE _tenant_db_schema_state SET schema_unit_id=?, updated_at_unix_ms=? WHERE singleton=1").run(...([identity.schemaUnitId, BigInt(Date.now())] as never[]));
    db.exec(`PRAGMA application_id = ${SQLITE_DEFAULTS.applicationId}; PRAGMA user_version = ${SQLITE_DEFAULTS.metadataVersion}; PRAGMA wal_checkpoint(TRUNCATE);`);
    db.close();
    removePublishableSidecars(imagePath);
  } catch (error) {
    if (db.isOpen) {
      try { db.close(); } catch { }
    }
    throw error;
  }
}
