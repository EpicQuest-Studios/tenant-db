import { TenantDbError, serializeTenantDbError, deserializeTenantDbError, type TenantDbErrorWire } from "../core/errors.js";
import type { JsonObject } from "../core/canonical-json.js";

interface DriverErrorShape {
  readonly errcode?: number;
  readonly errstr?: string;
  readonly code?: string;
  readonly message?: string;
}

function shape(error: unknown): DriverErrorShape {
  return (typeof error === "object" && error !== null ? error : {}) as DriverErrorShape;
}

function privacySafeDetails(error: unknown): JsonObject {
  const driver = shape(error);
  const details: Record<string, string | number> = {};
  if (typeof driver.errcode === "number") details.sqliteErrcode = driver.errcode;
  if (typeof driver.code === "string" && /^[A-Z0-9_:-]{1,80}$/.test(driver.code)) details.driverCode = driver.code;
  return details as JsonObject;
}

export function mapSqliteDriverError(error: unknown, op: string): TenantDbError {
  if (error instanceof TenantDbError) return error;
  const driver = shape(error);
  const messageText = driver.message ?? (error instanceof Error ? error.message : String(error));
  const details = privacySafeDetails(error);
  const init = {
    op,
    backend: "sqlite" as const,
    message: "SQLite operation failed",
    details,
    cause: error,
  };
  if (driver.errcode === 5 || driver.errcode === 6 || /SQLITE_(BUSY|LOCKED)|database (?:is )?locked/i.test(messageText)) {
    return new TenantDbError("DATABASE_BUSY", { ...init, retryable: true, message: "SQLite database is busy or locked" });
  }
  if (driver.errcode === 9 || /interrupted|SQLITE_INTERRUPT/i.test(messageText)) {
    return new TenantDbError("CANCELLED", { ...init, retryable: false, message: "SQLite operation was interrupted" });
  }
  if (driver.errcode === 11 || driver.errcode === 26 || /SQLITE_CORRUPT|SQLITE_NOTADB|database disk image is malformed/i.test(messageText)) {
    return new TenantDbError("DATABASE_CORRUPT", { ...init, retryable: false, message: "SQLite database image is corrupt or foreign" });
  }
  if (driver.errcode === 13 || driver.errcode === 7 || /SQLITE_FULL|SQLITE_NOMEM|out of memory|disk.*full/i.test(messageText)) {
    return new TenantDbError("RESOURCE_EXHAUSTED", { ...init, retryable: false, message: "SQLite storage or memory resource is exhausted" });
  }
  // SPEC.md has no general SQL-constraint/statement error code in Draft 0.2.0.
  // Keep the driver cause internal and choose the narrow schema/migration bucket
  // rather than leaking SQL text, bind values, or rows over worker boundaries.
  return new TenantDbError("MIGRATION_FAILED", { ...init, retryable: false });
}

export function serializeWorkerError(error: unknown, op: string): TenantDbErrorWire {
  return serializeTenantDbError(mapSqliteDriverError(error, op));
}

export function deserializeWorkerError(wire: unknown): TenantDbError {
  try {
    return deserializeTenantDbError(wire);
  } catch {
    return new TenantDbError("TRANSFER_FAILED", {
      op: "sqlite.worker.deserializeError",
      backend: "sqlite",
      retryable: false,
      message: "worker returned an invalid typed-error document",
    });
  }
}
