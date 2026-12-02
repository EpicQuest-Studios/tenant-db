import type { CallOptions } from "./call-options.js";
import type { TenantContext } from "./ports.js";

/** Values accepted by the embedded SQLite parameter binder. */
export type SqlBindValue = null | string | number | bigint | Uint8Array;
export type SqlBindParameters = readonly SqlBindValue[] | Readonly<Record<string, SqlBindValue>>;

export interface ExecuteResult {
  readonly rowsAffected: bigint;
  readonly lastInsertId?: bigint;
}

export interface TransactionOptions {
  readonly mode?: "deferred" | "immediate" | "exclusive";
  readonly readOnly?: boolean;
  readonly postgresIsolation?: "read-committed" | "repeatable-read" | "serializable";
  readonly timeoutMs?: number;
}

/** Explicit privilege marker required for trusted raw SQL in shared-row modes. */
export interface RawSqlOptions {
  readonly privilegedTrustedSql: true;
  readonly justification: string;
}

/**
 * Scoped transaction/savepoint facade. Transaction facades are not concurrency-safe;
 * nested calls form SQLite SAVEPOINTs rather than independent transactions.
 */
export interface TenantTransaction {
  execute(sql: string, params?: SqlBindParameters, options?: CallOptions): Promise<ExecuteResult>;
  query<T = Record<string, unknown>>(sql: string, params?: SqlBindParameters, options?: CallOptions): Promise<readonly T[]>;
  stream<T = Record<string, unknown>>(sql: string, params?: SqlBindParameters, options?: CallOptions): AsyncIterable<T>;
  transaction<T>(
    callback: (transaction: TenantTransaction) => T | Promise<T>,
    options?: TransactionOptions,
    callOptions?: CallOptions,
  ): Promise<T>;
}

/** Scoped tenant database facade supplied to withTenant callbacks. */
export interface TenantDatabase {
  readonly tenantContext: TenantContext;
  execute(sql: string, params?: SqlBindParameters, options?: CallOptions): Promise<ExecuteResult>;
  query<T = Record<string, unknown>>(sql: string, params?: SqlBindParameters, options?: CallOptions): Promise<readonly T[]>;
  stream<T = Record<string, unknown>>(sql: string, params?: SqlBindParameters, options?: CallOptions): AsyncIterable<T>;
  transaction<T>(
    callback: (transaction: TenantTransaction) => T | Promise<T>,
    options?: TransactionOptions,
    callOptions?: CallOptions,
  ): Promise<T>;
}
