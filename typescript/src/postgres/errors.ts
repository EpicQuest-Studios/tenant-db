import { TenantDbError, type ErrorCode } from "../core/errors.js";

function sqlState(error: unknown): string | undefined {
  if (typeof error === "object" && error !== null && "code" in error) {
    const code = (error as { readonly code?: unknown }).code;
    if (typeof code === "string" && /^[0-9A-Z]{5}$/.test(code)) {
      return code;
    }
  }
  return undefined;
}

function driverCode(error: unknown): string | undefined {
  if (typeof error === "object" && error !== null && "code" in error) {
    const code = (error as { readonly code?: unknown }).code;
    if (typeof code === "string") {
      return code;
    }
  }
  return undefined;
}

/** Map PostgreSQL SQLSTATE/driver failures to the narrow stable tenant-db taxonomy. */
export function mapPostgresError(error: unknown, op: string): TenantDbError {
  if (error instanceof TenantDbError) {
    return error;
  }
  const state = sqlState(error);
  const driver = driverCode(error);
  let code: ErrorCode = op.includes("migration") || op.includes("reconcil") || op.includes("scheduler")
    ? "MIGRATION_FAILED"
    : op.includes("restore")
      ? "RESTORE_FAILED"
      : op.includes("export") || op.includes("backup")
        ? "BACKUP_FAILED"
        : "TENANT_UNAUTHORIZED";
  let retryable = false;
  let message = "PostgreSQL statement failed";
  if (state === "42501" || state === "28000" || state === "28P01") {
    code = "TENANT_UNAUTHORIZED";
    message = "PostgreSQL privilege or authorization check failed";
  } else if (state === "55P03") {
    code = "DATABASE_BUSY";
    retryable = true;
    message = "PostgreSQL lock timeout or advisory-lock wait expired";
  } else if (state === "57014") {
    code = "CANCELLED";
    message = "PostgreSQL statement was cancelled";
  } else if (state === "40001" || state === "40P01") {
    code = "DATABASE_BUSY";
    retryable = true;
    message = "PostgreSQL concurrency conflict";
  } else if (state !== undefined && ["08000", "08003", "08006", "08001", "08004", "08007", "08P01"].includes(state)) {
    code = "DATABASE_CLOSED";
    retryable = true;
    message = "PostgreSQL connection failed or closed";
  } else if (driver !== undefined && ["CONNECTION_DESTROYED", "CONNECT_TIMEOUT", "CONNECTION_CLOSED", "CONNECTION_ENDED"].includes(driver)) {
    code = "DATABASE_CLOSED";
    retryable = true;
    message = "PostgreSQL connection failed or closed";
  } else if (driver === "QUEUE_TIMEOUT" || driver === "QUERY_TIMEOUT") {
    code = "DATABASE_BUSY";
    retryable = true;
    message = "PostgreSQL pool or query timeout";
  } else if (state === "25006") {
    code = "TENANT_UNAUTHORIZED";
    message = "PostgreSQL read-only transaction rejected a write";
  }
  return new TenantDbError(code, {
    op,
    backend: "postgres",
    retryable,
    message,
    ...(state === undefined ? {} : { details: { sqlState: state } }),
    cause: error,
  });
}

export function postgresSqlState(error: unknown): string | undefined {
  return sqlState(error);
}
