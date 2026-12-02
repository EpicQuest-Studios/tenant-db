import { createHash } from "node:crypto";

export type TenantId = string & { readonly __tenantDbBrand: "TenantId" };
export type TenantKey = string & { readonly __tenantDbBrand: "TenantKey" };
export type DatabaseId = string & { readonly __tenantDbBrand: "DatabaseId" };
export type SchemaFingerprint = string & { readonly __tenantDbBrand: "SchemaFingerprint" };
export type SchemaUnitId = string & { readonly __tenantDbBrand: "SchemaUnitId" };
export type VirtualShardId = number & { readonly __tenantDbBrand: "VirtualShardId" };
export type PhysicalShardIndex = number & { readonly __tenantDbBrand: "PhysicalShardIndex" };
export type InstanceId = string & { readonly __tenantDbBrand: "InstanceId" };
export type IncarnationId = string & { readonly __tenantDbBrand: "IncarnationId" };
export type OwnerEpoch = bigint & { readonly __tenantDbBrand: "OwnerEpoch" };
export type RecordVersion = bigint & { readonly __tenantDbBrand: "RecordVersion" };

export const MIN_VIRTUAL_SHARD_COUNT = 256;
export const MAX_VIRTUAL_SHARD_COUNT = 4096;
export const MAX_VIRTUAL_SHARD_ID = MAX_VIRTUAL_SHARD_COUNT - 1;
export const MAX_PHYSICAL_SHARD_INDEX = MAX_VIRTUAL_SHARD_ID;

export const TENANT_ID_PATTERN = /^[A-Za-z0-9_-]{1,64}$/;
export const UUIDV7_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
export const DATABASE_ID_PATTERN = /^[a-z][a-z0-9-]{2,63}$/;
export const SQLITE_DATABASE_ID_PATTERN = /^dbt-[0-9a-f]{32}$/;
export const SQLITE_QUERY_DATABASE_ID_PATTERN = /^sq-(0|[1-9]\d*)$/;
export const SCHEMA_FINGERPRINT_PATTERN = /^[0-9a-f]{64}$/;

export class IdentifierValidationError extends Error {
  readonly kind = "invalid-identifier";

  constructor(message: string) {
    super(message);
    this.name = "IdentifierValidationError";
  }
}

export function isTenantId(value: unknown): value is TenantId {
  return typeof value === "string" && TENANT_ID_PATTERN.test(value);
}

export function parseTenantId(value: unknown): TenantId {
  if (!isTenantId(value)) {
    throw new IdentifierValidationError("TenantId must match ^[A-Za-z0-9_-]{1,64}$");
  }
  return value;
}

export function isTenantKey(value: unknown): value is TenantKey {
  return typeof value === "string" && UUIDV7_PATTERN.test(value);
}

export function parseTenantKey(value: unknown): TenantKey {
  if (!isTenantKey(value)) {
    throw new IdentifierValidationError("TenantKey must be lowercase canonical UUIDv7 text");
  }
  return value;
}

export function parseUuidV7<T extends string>(value: unknown, label: string): T {
  if (typeof value !== "string" || !UUIDV7_PATTERN.test(value)) {
    throw new IdentifierValidationError(`${label} must be lowercase canonical UUIDv7 text`);
  }
  return value as T;
}

export function isDatabaseId(value: unknown): value is DatabaseId {
  return typeof value === "string" && DATABASE_ID_PATTERN.test(value);
}

export function parseDatabaseId(value: unknown): DatabaseId {
  if (!isDatabaseId(value)) {
    throw new IdentifierValidationError("DatabaseId must match ^[a-z][a-z0-9-]{2,63}$");
  }
  return value;
}

export function isGeneratedSqliteDatabaseId(value: unknown): value is DatabaseId {
  return typeof value === "string" && SQLITE_DATABASE_ID_PATTERN.test(value);
}

export function isSqliteQueryDatabaseId(value: unknown): value is DatabaseId {
  return typeof value === "string" && SQLITE_QUERY_DATABASE_ID_PATTERN.test(value);
}

export function isSchemaUnitId(value: unknown): value is SchemaUnitId {
  if (typeof value !== "string") {
    return false;
  }
  const parts = value.split("/");
  if (parts.length !== 2 || parts[0] === "" || parts[1] === "") {
    return false;
  }
  const prefix = parts[0]!;
  const suffix = parts[1]!;
  switch (prefix) {
    case "sqlite-db":
      if (!isGeneratedSqliteDatabaseId(suffix)) {
        return false;
      }
      break;
    case "sqlite-shard":
      if (!isSqliteQueryDatabaseId(suffix)) {
        return false;
      }
      break;
    case "postgres-query":
    case "postgres-schema":
      break;
    default:
      return false;
  }
  if (suffix.trim() !== suffix) {
    return false;
  }
  for (const char of suffix) {
    const codePoint = char.codePointAt(0) ?? 0;
    if (codePoint < 0x20 || codePoint === 0x7f || /\s/u.test(char)) {
      return false;
    }
  }
  return true;
}

export function parseSchemaUnitId(value: unknown): SchemaUnitId {
  if (!isSchemaUnitId(value)) {
    throw new IdentifierValidationError(
      "SchemaUnitId must be one of sqlite-db/<databaseId>, sqlite-shard/<databaseId>, postgres-query/<clusterDatabaseRef>, or postgres-schema/<schemaName>",
    );
  }
  return value;
}

export function isSchemaFingerprint(value: unknown): value is SchemaFingerprint {
  return typeof value === "string" && SCHEMA_FINGERPRINT_PATTERN.test(value);
}

export function parseSchemaFingerprint(value: unknown): SchemaFingerprint {
  if (!isSchemaFingerprint(value)) {
    throw new IdentifierValidationError("SchemaFingerprint must be exactly 64 lowercase hexadecimal characters");
  }
  return value;
}

export function isPowerOfTwo(value: number): boolean {
  return Number.isInteger(value) && value > 0 && (value & (value - 1)) === 0;
}

export interface ShardNamespaceParameters {
  readonly virtualShardCount: number;
  readonly queryPhysicalShardGroupSize: number;
}

export function validateShardNamespaceParameters(parameters: ShardNamespaceParameters): ShardNamespaceParameters {
  const { virtualShardCount, queryPhysicalShardGroupSize } = parameters;
  if (!isPowerOfTwo(virtualShardCount) || virtualShardCount < MIN_VIRTUAL_SHARD_COUNT || virtualShardCount > MAX_VIRTUAL_SHARD_COUNT) {
    throw new IdentifierValidationError(`virtualShardCount must be a power of two in [${MIN_VIRTUAL_SHARD_COUNT},${MAX_VIRTUAL_SHARD_COUNT}]`);
  }
  if (!isPowerOfTwo(queryPhysicalShardGroupSize) || queryPhysicalShardGroupSize < 1 || queryPhysicalShardGroupSize > 64) {
    throw new IdentifierValidationError("queryPhysicalShardGroupSize must be a power of two in [1,64]");
  }
  if (virtualShardCount % queryPhysicalShardGroupSize !== 0) {
    throw new IdentifierValidationError("virtualShardCount must be divisible by queryPhysicalShardGroupSize");
  }
  return parameters;
}

export function parseVirtualShardId(value: unknown, virtualShardCount = 1024): VirtualShardId {
  validateShardNamespaceParameters({ virtualShardCount, queryPhysicalShardGroupSize: 1 });
  if (!Number.isInteger(value) || (value as number) < 0 || (value as number) >= virtualShardCount) {
    throw new IdentifierValidationError(`VirtualShardId must be an integer in [0,${virtualShardCount})`);
  }
  return value as VirtualShardId;
}

export function sha256First8beModV(input: string | Uint8Array, virtualShardCount: number): VirtualShardId {
  validateShardNamespaceParameters({ virtualShardCount, queryPhysicalShardGroupSize: 1 });
  const digest = createHash("sha256").update(input).digest();
  let first8 = 0n;
  for (let index = 0; index < 8; index += 1) {
    first8 = (first8 << 8n) | BigInt(digest[index] ?? 0);
  }
  return parseVirtualShardId(Number(first8 % BigInt(virtualShardCount)), virtualShardCount);
}

export function computeVirtualShard(tenantId: TenantId | string, namespace: number | ShardNamespaceParameters = 1024): VirtualShardId {
  const validTenantId = parseTenantId(tenantId);
  const virtualShardCount = typeof namespace === "number" ? namespace : namespace.virtualShardCount;
  return sha256First8beModV(new TextEncoder().encode(validTenantId), virtualShardCount);
}

export function computePhysicalShardIndex(
  shardId: VirtualShardId | number,
  queryPhysicalShardGroupSize: number,
): PhysicalShardIndex {
  if (!isPowerOfTwo(queryPhysicalShardGroupSize) || queryPhysicalShardGroupSize < 1 || queryPhysicalShardGroupSize > 64) {
    throw new IdentifierValidationError("queryPhysicalShardGroupSize must be a power of two in [1,64]");
  }
  if (!Number.isInteger(shardId) || shardId < 0) {
    throw new IdentifierValidationError("shardId must be a non-negative integer");
  }
  return Math.floor(shardId / queryPhysicalShardGroupSize) as PhysicalShardIndex;
}

export function sqliteQueryDatabaseId(physicalShardIndex: PhysicalShardIndex | number): DatabaseId {
  if (!Number.isInteger(physicalShardIndex) || physicalShardIndex < 0) {
    throw new IdentifierValidationError("physicalShardIndex must be a non-negative integer");
  }
  return parseDatabaseId(`sq-${physicalShardIndex}`);
}

export function deriveSqliteQueryPhysicalShard(
  shardId: VirtualShardId | number,
  queryPhysicalShardGroupSize: number,
): { readonly physicalShardIndex: PhysicalShardIndex; readonly databaseId: DatabaseId; readonly firstShardId: VirtualShardId } {
  const physicalShardIndex = computePhysicalShardIndex(shardId, queryPhysicalShardGroupSize);
  return {
    physicalShardIndex,
    databaseId: sqliteQueryDatabaseId(physicalShardIndex),
    firstShardId: (physicalShardIndex * queryPhysicalShardGroupSize) as VirtualShardId,
  };
}
