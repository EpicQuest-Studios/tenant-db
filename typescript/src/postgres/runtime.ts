import { assertOperationCanStart, type CallOptions } from "../core/call-options.js";
import { parseTenantId, parseTenantKey, type TenantKey } from "../core/ids.js";
import type { ExecuteResult, SqlBindParameters, TenantDatabase, TenantTransaction, TransactionOptions } from "../core/tenant-api.js";
import type { TenantContext } from "../core/ports.js";
import { createPostgresJsPool, type PostgresLowLevelConnection } from "./driver.js";
import { admitPostgresTenantTransaction } from "./control.js";
import { mapPostgresError } from "./errors.js";
import { postgresError } from "./keys.js";
import { PostgresPool, validatePostgresRuntimeOptions } from "./pool.js";
import type { PostgresRuntimeOptions, PostgresTenantContext } from "./types.js";

function paramsOf(params: SqlBindParameters | undefined): readonly unknown[] {
  if (params === undefined) return [];
  if (Array.isArray(params)) return params as readonly unknown[];
  throw postgresError("MIGRATION_FAILED", "postgres.bind", "postgres.js uses positional parameters; named object bind maps are not part of the PostgreSQL tenant API");
}

function resultOf(rows: readonly unknown[] & { readonly count?: number }): ExecuteResult {
  return { rowsAffected: BigInt(rows.count ?? rows.length) };
}

function txBeginSql(options: TransactionOptions | undefined): string {
  if (options?.postgresIsolation === "serializable") {
    throw postgresError("MIGRATION_FAILED", "postgres.transaction.begin", "serializable tenant transactions are unsupported in v1");
  }
  if (options?.readOnly === true) return "BEGIN READ ONLY";
  return "BEGIN READ WRITE";
}

export class PostgresTenantTransaction implements TenantTransaction {
  private savepointCounter = 0;
  private finished = false;

  constructor(
    private readonly connection: PostgresLowLevelConnection,
    private readonly context: PostgresTenantContext,
    private readonly isolation: "postgres-query" | "postgres-schema",
    private readonly outermost: boolean,
  ) {}

  static async open(
    connection: PostgresLowLevelConnection,
    context: PostgresTenantContext,
    isolation: "postgres-query" | "postgres-schema",
    options: TransactionOptions | undefined,
    op: string,
  ): Promise<PostgresTenantTransaction> {
    await connection.execute(txBeginSql(options));
    try {
      await admitPostgresTenantTransaction(connection, {
        tenantKey: context.tenantKey,
        isolation,
        op,
        ...(context.schemaName === undefined ? {} : { expectedSchemaName: context.schemaName }),
      });
      return new PostgresTenantTransaction(connection, context, isolation, true);
    } catch (error) {
      await connection.execute("ROLLBACK").catch(() => 0n);
      throw error;
    }
  }

  private assertActive(op: string): void {
    if (this.finished) throw postgresError("DATABASE_CLOSED", op, "PostgreSQL transaction facade is closed");
  }

  async execute(sql: string, params?: SqlBindParameters, options?: CallOptions): Promise<ExecuteResult> {
    const op = "postgres.transaction.execute";
    assertOperationCanStart(options, op);
    this.assertActive(op);
    try {
      const rows = await this.connection.query<Record<string, unknown>>(sql, paramsOf(params)) as readonly Record<string, unknown>[] & { readonly count?: number };
      return resultOf(rows);
    } catch (error) {
      throw mapPostgresError(error, op);
    }
  }

  async query<T = Record<string, unknown>>(sql: string, params?: SqlBindParameters, options?: CallOptions): Promise<readonly T[]> {
    const op = "postgres.transaction.query";
    assertOperationCanStart(options, op);
    this.assertActive(op);
    try {
      return await this.connection.query<T>(sql, paramsOf(params));
    } catch (error) {
      throw mapPostgresError(error, op);
    }
  }

  async *stream<T = Record<string, unknown>>(sql: string, params?: SqlBindParameters, options?: CallOptions): AsyncIterable<T> {
    const rows = await this.query<T>(sql, params, options);
    for (const row of rows) yield row;
  }

  async transaction<T>(callback: (transaction: TenantTransaction) => T | Promise<T>, options?: TransactionOptions, callOptions?: CallOptions): Promise<T> {
    const op = "postgres.transaction.savepoint";
    assertOperationCanStart(callOptions, op);
    this.assertActive(op);
    if (options?.readOnly !== undefined || options?.postgresIsolation !== undefined || options?.mode !== undefined) {
      throw postgresError("MIGRATION_FAILED", op, "nested PostgreSQL savepoints inherit the outer transaction mode");
    }
    this.savepointCounter += 1;
    const name = `tenantdb_sp_${this.savepointCounter}`;
    await this.connection.execute(`SAVEPOINT ${name}`);
    const nested = new PostgresTenantTransaction(this.connection, this.context, this.isolation, false);
    try {
      const value = await callback(nested);
      await this.connection.execute(`RELEASE SAVEPOINT ${name}`);
      return value;
    } catch (error) {
      await this.connection.execute(`ROLLBACK TO SAVEPOINT ${name}`).catch(() => 0n);
      await this.connection.execute(`RELEASE SAVEPOINT ${name}`).catch(() => 0n);
      throw error;
    }
  }

  async commit(): Promise<void> {
    if (!this.outermost || this.finished) return;
    this.finished = true;
    await this.connection.execute("COMMIT");
  }

  async rollback(): Promise<void> {
    if (!this.outermost || this.finished) return;
    this.finished = true;
    await this.connection.execute("ROLLBACK").catch(() => 0n);
  }
}

class PostgresTenantDatabaseFacade implements TenantDatabase {
  constructor(private readonly runtime: PostgresTenantRuntime, readonly tenantContext: TenantContext) {}

  execute(sql: string, params?: SqlBindParameters, options?: CallOptions): Promise<ExecuteResult> {
    return this.runtime.runTenantTransaction(this.tenantContext, (transaction) => transaction.execute(sql, params, options), undefined, options);
  }

  query<T = Record<string, unknown>>(sql: string, params?: SqlBindParameters, options?: CallOptions): Promise<readonly T[]> {
    return this.runtime.runTenantTransaction(this.tenantContext, (transaction) => transaction.query<T>(sql, params, options), undefined, options);
  }

  async *stream<T = Record<string, unknown>>(sql: string, params?: SqlBindParameters, options?: CallOptions): AsyncIterable<T> {
    const connection = await this.runtime.pool.acquire("postgres.tenant.stream");
    let transaction: PostgresTenantTransaction | undefined;
    try {
      transaction = await this.runtime.openTenantTransaction(connection, this.tenantContext, undefined, "postgres.tenant.stream");
      const rows = await transaction.query<T>(sql, params, options);
      for (const row of rows) yield row;
      await transaction.commit();
    } catch (error) {
      if (transaction !== undefined) await transaction.rollback();
      throw error;
    } finally {
      await this.runtime.pool.release(connection);
    }
  }

  transaction<T>(callback: (transaction: TenantTransaction) => T | Promise<T>, options?: TransactionOptions, callOptions?: CallOptions): Promise<T> {
    return this.runtime.runTenantTransaction(this.tenantContext, callback, options, callOptions);
  }
}

export class PostgresTenantRuntime {
  readonly pool: PostgresPool;
  private readonly releaseMode;
  private closed = false;

  constructor(readonly options: PostgresRuntimeOptions) {
    const validated = validatePostgresRuntimeOptions(options);
    this.releaseMode = validated.releaseMode;
    this.pool = new PostgresPool(
      createPostgresJsPool(options.connection),
      options.connection,
      this.releaseMode,
      options.expectedSearchPath,
    );
  }

  private validateContext(context: TenantContext | PostgresTenantContext, op: string): PostgresTenantContext {
    if (context === undefined || context.tenantId === undefined || context.tenantKey === undefined) {
      this.pool.recordTenantContextFailure();
      throw postgresError("TENANT_CONTEXT_MISSING", op, "explicit tenant context is required");
    }
    return {
      tenantId: parseTenantId(context.tenantId),
      tenantKey: parseTenantKey(context.tenantKey),
      authenticatedPrincipalRef: context.authenticatedPrincipalRef,
      ...("schemaName" in context && context.schemaName !== undefined ? { schemaName: context.schemaName } : {}),
    };
  }

  async openTenantTransaction(connection: PostgresLowLevelConnection, contextInput: TenantContext | PostgresTenantContext, options: TransactionOptions | undefined, op: string): Promise<PostgresTenantTransaction> {
    const context = this.validateContext(contextInput, op);
    try {
      return await PostgresTenantTransaction.open(connection, context, this.options.isolation, options, op);
    } catch (error) {
      this.pool.recordLifecycleGuardFailure();
      throw error instanceof Error ? error : mapPostgresError(error, op);
    }
  }

  async runTenantTransaction<T>(
    contextInput: TenantContext | PostgresTenantContext,
    callback: (transaction: TenantTransaction) => T | Promise<T>,
    transactionOptions?: TransactionOptions,
    callOptions?: CallOptions,
  ): Promise<T> {
    const op = "postgres.tenant.transaction";
    assertOperationCanStart(callOptions, op);
    if (this.closed) throw postgresError("DATABASE_CLOSED", op, "PostgreSQL tenant runtime is closed");
    const context = this.validateContext(contextInput, op);
    const connection = await this.pool.acquire(op);
    let transaction: PostgresTenantTransaction | undefined;
    try {
      transaction = await this.openTenantTransaction(connection, context, transactionOptions, op);
      const value = await callback(transaction);
      await transaction.commit();
      return value;
    } catch (error) {
      if (transaction !== undefined) await transaction.rollback();
      throw error;
    } finally {
      await this.pool.release(connection);
    }
  }

  async withTenant<T>(context: TenantContext | PostgresTenantContext, callback: (database: TenantDatabase) => T | Promise<T>, options?: CallOptions): Promise<T> {
    const op = "postgres.tenant.withTenant";
    assertOperationCanStart(options, op);
    const validated = this.validateContext(context, op);
    return await callback(new PostgresTenantDatabaseFacade(this, validated));
  }

  async close(options?: CallOptions): Promise<void> {
    assertOperationCanStart(options, "postgres.runtime.close");
    if (!this.closed) {
      this.closed = true;
      await this.pool.end();
    }
  }
}

export function createPostgresTenantRuntime(options: PostgresRuntimeOptions): PostgresTenantRuntime {
  return new PostgresTenantRuntime(options);
}
