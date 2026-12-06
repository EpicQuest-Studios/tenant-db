import { createHash } from "node:crypto";
import { TenantDbError, type ErrorCode } from "../core/errors.js";
import { createUuidV7, parseSchemaUnitId, parseTenantKey, parseUuidV7, type SchemaUnitId, type TenantKey } from "../core/ids.js";

export const POSTGRES_SCHEMA_NAME_PATTERN = /^t_[0-9a-f]{32}$/;
export const POSTGRES_QUERY_SCHEMA_UNIT_PREFIX = "postgres-query/";
export const POSTGRES_SCHEMA_SCHEMA_UNIT_PREFIX = "postgres-schema/";

export function postgresError(code: ErrorCode, op: string, message: string, retryable = false, details?: Readonly<Record<string, unknown>>): TenantDbError {
  return new TenantDbError(code, {
    op,
    backend: "postgres",
    retryable,
    message,
    ...(details === undefined ? {} : { details: details as never }),
  });
}

/** Derive the provisioned PostgreSQL SCHEMA-mode namespace from a canonical TenantKey. */
export function postgresSchemaNameForTenantKey(tenantKey: TenantKey): string {
  const canonical = parseTenantKey(tenantKey);
  return `t_${canonical.replaceAll("-", "")}`;
}

export function parsePostgresSchemaName(value: unknown, op = "postgres.schemaName.validate"): string {
  if (typeof value !== "string" || !POSTGRES_SCHEMA_NAME_PATTERN.test(value)) {
    throw postgresError("PROVISIONING_FAILED", op, "PostgreSQL schema name must match ^t_[0-9a-f]{32}$");
  }
  return value;
}

/** Quote one already-validated or centrally controlled SQL identifier part. */
export function quotePostgresIdentifier(identifier: string): string {
  if (identifier.length === 0 || identifier.includes("\0")) {
    throw postgresError("PROVISIONING_FAILED", "postgres.identifier.quote", "SQL identifier is empty or contains NUL");
  }
  return `"${identifier.replaceAll('"', '""')}"`;
}

export function quotePostgresQualifiedName(schemaName: string, objectName: string): string {
  return `${quotePostgresIdentifier(schemaName)}.${quotePostgresIdentifier(objectName)}`;
}

export function postgresQuerySchemaUnitId(clusterDatabaseRef: string): SchemaUnitId {
  if (clusterDatabaseRef.length === 0 || /[\p{White_Space}\p{Cc}\p{Cf}]/u.test(clusterDatabaseRef)) {
    throw postgresError("PROVISIONING_FAILED", "postgres.schemaUnit.query", "cluster database reference is empty or unsafe");
  }
  return parseSchemaUnitId(`${POSTGRES_QUERY_SCHEMA_UNIT_PREFIX}${clusterDatabaseRef}`);
}

export function postgresSchemaSchemaUnitId(schemaName: string): SchemaUnitId {
  return parseSchemaUnitId(`${POSTGRES_SCHEMA_SCHEMA_UNIT_PREFIX}${parsePostgresSchemaName(schemaName, "postgres.schemaUnit.schema")}`);
}

/**
 * SPEC.md §18.2.3 canonical lifecycle key: the signed 64-bit big-endian integer
 * formed by the first eight SHA-256 bytes of tenantdb:lifecycle:<tenantKey>.
 */
export function tenantLifecycleAdvisoryLockKey(tenantKey: TenantKey): bigint {
  const canonical = parseTenantKey(tenantKey);
  const digest = createHash("sha256").update(`tenantdb:lifecycle:${canonical}`, "utf8").digest();
  let unsigned = 0n;
  for (let index = 0; index < 8; index += 1) {
    unsigned = (unsigned << 8n) | BigInt(digest[index]!);
  }
  return BigInt.asIntN(64, unsigned);
}

/** Return the two signed 32-bit classid/objid halves visible in pg_locks for a bigint advisory key. */
export function advisoryLockKeyPgLocksParts(key: bigint): { readonly classid: number; readonly objid: number; readonly objsubid: 1 } {
  const unsigned = BigInt.asUintN(64, key);
  const high = Number((unsigned >> 32n) & 0xffffffffn);
  const low = Number(unsigned & 0xffffffffn);
  return {
    classid: high >= 0x80000000 ? high - 0x100000000 : high,
    objid: low >= 0x80000000 ? low - 0x100000000 : low,
    objsubid: 1,
  };
}

export function combinePgLocksAdvisoryKey(classid: unknown, objid: unknown): bigint {
  const high = BigInt.asUintN(32, BigInt(Number(classid)));
  const low = BigInt.asUintN(32, BigInt(Number(objid)));
  return BigInt.asIntN(64, (high << 32n) | low);
}

export function newTenantKey(): TenantKey {
  return parseTenantKey(createUuidV7());
}

export function parsePostgresUuidText(value: unknown, label: string): string {
  return parseUuidV7(value, label);
}
