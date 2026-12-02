import { canonicalJson, type JsonObject } from "./canonical-json.js";
import type { IsolationMode } from "./records.js";
import { ISOLATION_MODES } from "./records.js";

export const ERROR_CODES = [
  "TENANT_NOT_FOUND",
  "TENANT_CONTEXT_MISSING",
  "TENANT_UNAUTHORIZED",
  "TENANT_PROVISIONING",
  "TENANT_SUSPENDED",
  "TENANT_ARCHIVED",
  "TENANT_RESTORING",
  "TENANT_DELETING",
  "TENANT_DELETED",
  "TENANT_ERASING",
  "TENANT_ERASED",
  "TENANT_STATE_CONFLICT",
  "PROVISIONING_FAILED",
  "PROVISIONING_BLOCKED",
  "LIFECYCLE_OPERATION_CONFLICT",
  "EXPORT_NOT_FOUND",
  "DOWNLOAD_GRANT_EXPIRED",
  "ARCHIVE_NOT_FOUND",
  "RESTORE_AFTER_ERASURE",
  "LEGAL_HOLD_ACTIVE",
  "RETENTION_NOT_EXPIRED",
  "PRIVACY_INVENTORY_MISSING",
  "HANDLE_EXHAUSTED",
  "DATABASE_BUSY",
  "DATABASE_CLOSED",
  "DATABASE_CORRUPT",
  "OWNER_NOT_FOUND",
  "OWNER_FENCED",
  "STALE_EPOCH",
  "OWNER_MOVED",
  "MIGRATION_FAILED",
  "SCHEMA_FROZEN",
  "RESOURCE_EXHAUSTED",
  "BACKUP_FAILED",
  "RESTORE_FAILED",
  "REGISTRY_UNAVAILABLE",
  "REGISTRY_CONFLICT",
  "MOVEMENT_BLOCKED",
  "TRANSFER_FAILED",
  "ARTIFACT_NOT_FOUND",
  "ARTIFACT_CORRUPT",
  "ARTIFACT_FORMAT_UNSUPPORTED",
  "ARTIFACT_ACCESS_DENIED",
  "STORAGE_FENCE_UNAVAILABLE",
  "REPLICATION_UNAVAILABLE",
  "REPLICATION_BARRIER_FAILED",
  "CANCELLED",
  "DEADLINE_EXCEEDED",
] as const;

export type ErrorCode = (typeof ERROR_CODES)[number];
export const ERROR_CODE_SET: ReadonlySet<string> = new Set(ERROR_CODES);

export const ERROR_BACKENDS = ["sqlite", "postgres", "registry", "transport", "replication"] as const;
export type ErrorBackend = (typeof ERROR_BACKENDS)[number];

export interface TenantDbErrorInit {
  readonly op: string;
  readonly backend?: ErrorBackend;
  readonly isolation?: IsolationMode;
  readonly retryable?: boolean;
  readonly message: string;
  readonly details?: JsonObject;
  readonly ownerEpoch?: bigint;
  readonly recordVersion?: bigint;
  readonly cause?: unknown;
}

export interface TenantDbErrorWire {
  readonly code: ErrorCode;
  readonly op: string;
  readonly backend?: ErrorBackend;
  readonly isolation?: IsolationMode;
  readonly retryable: boolean;
  readonly message: string;
  readonly details?: JsonObject;
  readonly ownerEpoch?: string;
  readonly recordVersion?: string;
  readonly cause?: TenantDbErrorWire;
}

export class TenantDbError extends Error {
  readonly code: ErrorCode;
  readonly op: string;
  readonly backend: ErrorBackend | undefined;
  readonly isolation: IsolationMode | undefined;
  readonly retryable: boolean;
  readonly details: JsonObject | undefined;
  readonly ownerEpoch: bigint | undefined;
  readonly recordVersion: bigint | undefined;

  constructor(code: ErrorCode, init: TenantDbErrorInit) {
    super(init.message, init.cause === undefined ? undefined : { cause: init.cause });
    this.name = "TenantDbError";
    this.code = code;
    this.op = init.op;
    this.backend = init.backend;
    this.isolation = init.isolation;
    this.retryable = init.retryable ?? false;
    this.details = init.details;
    this.ownerEpoch = init.ownerEpoch;
    this.recordVersion = init.recordVersion;
  }

  toWire(): TenantDbErrorWire {
    return serializeTenantDbError(this);
  }

  toCanonicalJson(): string {
    return canonicalJson(this.toWire() as unknown as JsonObject);
  }
}

export function isErrorCode(value: unknown): value is ErrorCode {
  return typeof value === "string" && ERROR_CODE_SET.has(value);
}

export function isTenantDbError(value: unknown): value is TenantDbError {
  return value instanceof TenantDbError;
}

export class ErrorWireValidationError extends Error {
  readonly kind = "invalid-error-wire";

  constructor(message: string) {
    super(message);
    this.name = "ErrorWireValidationError";
  }
}

const INT64_DECIMAL_PATTERN = /^(?:0|-?[1-9]\d*)$/;
const INT64_MIN = -(1n << 63n);
const INT64_MAX = (1n << 63n) - 1n;
const ERROR_WIRE_FIELDS = new Set([
  "code",
  "op",
  "backend",
  "isolation",
  "retryable",
  "message",
  "details",
  "ownerEpoch",
  "recordVersion",
  "cause",
]);

function parseWireInt64(value: unknown, field: string): bigint {
  if (typeof value !== "string" || !INT64_DECIMAL_PATTERN.test(value)) {
    throw new ErrorWireValidationError(`${field} must be a canonical signed-int64 decimal string`);
  }
  const parsed = BigInt(value);
  if (parsed < INT64_MIN || parsed > INT64_MAX) {
    throw new ErrorWireValidationError(`${field} is outside signed int64 range`);
  }
  return parsed;
}

function validateInternalInt64(value: bigint, field: string): string {
  if (value < INT64_MIN || value > INT64_MAX) {
    throw new ErrorWireValidationError(`${field} is outside signed int64 range`);
  }
  return value.toString();
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export function serializeTenantDbError(error: TenantDbError): TenantDbErrorWire {
  const result: Record<string, unknown> = {
    code: error.code,
    op: error.op,
    retryable: error.retryable,
    message: error.message,
  };
  if (error.backend !== undefined) {
    result.backend = error.backend;
  }
  if (error.isolation !== undefined) {
    result.isolation = error.isolation;
  }
  if (error.details !== undefined) {
    canonicalJson(error.details);
    result.details = error.details;
  }
  if (error.ownerEpoch !== undefined) {
    result.ownerEpoch = validateInternalInt64(error.ownerEpoch, "ownerEpoch");
  }
  if (error.recordVersion !== undefined) {
    result.recordVersion = validateInternalInt64(error.recordVersion, "recordVersion");
  }
  if (error.cause instanceof TenantDbError) {
    result.cause = serializeTenantDbError(error.cause);
  }
  return result as unknown as TenantDbErrorWire;
}

export function deserializeTenantDbError(document: unknown): TenantDbError {
  if (!isPlainObject(document)) {
    throw new ErrorWireValidationError("TenantDbError wire document must be an object");
  }
  for (const key of Object.keys(document)) {
    if (!ERROR_WIRE_FIELDS.has(key)) {
      throw new ErrorWireValidationError(`unknown TenantDbError wire field ${JSON.stringify(key)}`);
    }
  }
  if (!isErrorCode(document.code)) {
    throw new ErrorWireValidationError("code is missing or is not a stable tenant-db error code");
  }
  if (typeof document.op !== "string" || document.op.length === 0) {
    throw new ErrorWireValidationError("op must be a non-empty string");
  }
  if (document.backend !== undefined && !ERROR_BACKENDS.includes(document.backend as ErrorBackend)) {
    throw new ErrorWireValidationError("backend is not a valid typed-error backend");
  }
  if (document.isolation !== undefined && !ISOLATION_MODES.includes(document.isolation as IsolationMode)) {
    throw new ErrorWireValidationError("isolation is not a valid isolation mode");
  }
  if (typeof document.retryable !== "boolean") {
    throw new ErrorWireValidationError("retryable must be boolean");
  }
  if (typeof document.message !== "string") {
    throw new ErrorWireValidationError("message must be a privacy-minimized string");
  }
  if (document.details !== undefined) {
    if (!isPlainObject(document.details)) {
      throw new ErrorWireValidationError("details must be an object");
    }
    canonicalJson(document.details as JsonObject);
  }

  let cause: TenantDbError | undefined;
  if (document.cause !== undefined) {
    if (!isPlainObject(document.cause)) {
      throw new ErrorWireValidationError("cause must be a nested TenantDbError object; array-form causes are forbidden");
    }
    cause = deserializeTenantDbError(document.cause);
  }

  return new TenantDbError(document.code, {
    op: document.op,
    ...(document.backend === undefined ? {} : { backend: document.backend as ErrorBackend }),
    ...(document.isolation === undefined ? {} : { isolation: document.isolation as IsolationMode }),
    retryable: document.retryable,
    message: document.message,
    ...(document.details === undefined ? {} : { details: document.details as JsonObject }),
    ...(document.ownerEpoch === undefined ? {} : { ownerEpoch: parseWireInt64(document.ownerEpoch, "ownerEpoch") }),
    ...(document.recordVersion === undefined ? {} : { recordVersion: parseWireInt64(document.recordVersion, "recordVersion") }),
    ...(cause === undefined ? {} : { cause }),
  });
}

export function tenantDbErrorFromWire(document: unknown): TenantDbError {
  return deserializeTenantDbError(document);
}

export function tenantDbErrorToWireJson(error: TenantDbError): string {
  return canonicalJson(serializeTenantDbError(error) as unknown as JsonObject);
}
