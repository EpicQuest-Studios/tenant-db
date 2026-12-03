import { assertOperationCanStart, type CallOptions } from "../core/call-options.js";
import { parseTenantId, parseTenantKey, type TenantKey } from "../core/ids.js";
import type { ExecuteResult, SqlBindParameters, TenantDatabase, TenantTransaction, TransactionOptions } from "../core/tenant-api.js";
import type { TenantContext } from "../core/ports.js";
import { assertPostgresConnectionBudget } from "./budget.js";
import { createPostgresJsPool, type PostgresLowLevelConnection } from "./driver.js";
import { admitPostgresTenantTransaction } from "./control.js";
import { mapPostgresError } from "./errors.js";
import { postgresError } from "./keys.js";
import { PostgresPool, validatePostgresConnectionConfig, validatePostgresRuntimeOptions } from "./pool.js";
import type { PostgresRuntimeOptions, PostgresTenantContext } from "./types.js";

function paramsOf(params: SqlBindParameters | undefined): readonly unknown[] {
  if (params === undefined) return [];
  if (Array.isArray(params)) return params as readonly unknown[];
  throw postgresError("TENANT_UNAUTHORIZED", "postgres.bind", "postgres.js uses positional parameters; named object bind maps are not part of the PostgreSQL tenant API");
}

function resultOf(rows: readonly unknown[] & { readonly count?: number }): ExecuteResult {
  return { rowsAffected: BigInt(rows.count ?? rows.length) };
}

function txBeginSql(options: TransactionOptions | undefined): string {
  if (options?.postgresIsolation !== undefined) {
    throw postgresError("TENANT_UNAUTHORIZED", "postgres.transaction.begin", "explicit PostgreSQL isolation overrides are unsupported in v1");
  }
  if (options?.mode !== undefined) throw postgresError("TENANT_UNAUTHORIZED", "postgres.transaction.begin", "generic transaction mode overrides are unsupported in v1");
  return options?.readOnly === true ? "BEGIN READ ONLY" : "BEGIN READ WRITE";
}

/** Replace comments and quoted content with spaces while preserving SQL shape. */
function maskSql(sql: string): string {
  let out = "";
  let i = 0;
  while (i < sql.length) {
    const rest = sql.slice(i);
    if (rest.startsWith("--")) {
      const end = sql.indexOf("\n", i + 2);
      const stop = end < 0 ? sql.length : end;
      out += " ".repeat(stop - i);
      i = stop;
    } else if (rest.startsWith("/*")) {
      const end = sql.indexOf("*/", i + 2);
      const stop = end < 0 ? sql.length : end + 2;
      out += " ".repeat(stop - i);
      i = stop;
    } else if (rest.startsWith("'")) {
      const start = i;
      i += 1;
      while (i < sql.length) {
        if (sql[i] === "'" && sql[i + 1] === "'") i += 2;
        else if (sql[i] === "'") { i += 1; break; }
        else i += 1;
      }
      out += " ".repeat(i - start);
    } else if (rest.startsWith('"')) {
      const start = i;
      i += 1;
      while (i < sql.length) {
        if (sql[i] === '"' && sql[i + 1] === '"') i += 2;
        else if (sql[i] === '"') { i += 1; break; }
        else i += 1;
      }
      out += " ".repeat(i - start);
    } else {
      const dollar = /^\$[A-Za-z_0-9]*\$/.exec(rest);
      if (dollar !== null) {
        const tag = dollar[0];
        const end = sql.indexOf(tag, i + tag.length);
        const stop = end < 0 ? sql.length : end + tag.length;
        out += " ".repeat(stop - i);
        i = stop;
      } else {
        out += sql[i];
        i += 1;
      }
    }
  }
  return out;
}

function splitStatements(masked: string): readonly string[] {
  const parts = masked.split(";").map((part) => part.trim()).filter((part) => part.length !== 0);
  return parts;
}

const FORBIDDEN_LEADING = /^(?:set|reset|begin|start|commit|rollback|end|savepoint|release|do|create|alter|drop|grant|revoke|truncate|comment|security|copy|listen|notify|unlisten|vacuum|analyze|call|execute|prepare|deallocate|discard|lock|checkpoint|cluster|reindex)\b/i;
const FORBIDDEN_FUNCTION = /\b(?:set_config|pg_advisory_[a-z0-9_]*|pg_cancel_backend|pg_terminate_backend|pg_read_file|pg_read_binary_file|pg_write_file|pg_ls_dir|pg_stat_file|pg_reload_conf|lo_import|lo_export)\s*\(/i;
const FORBIDDEN_SERVER_COPY = /\bcopy\b[\s\S]*\b(?:program|file|stdin|stdout)\b/i;

/**
 * SPEC-PG strong-profile SQL guard. This is deliberately fail-closed: only a
 * single SELECT/WITH/VALUES/INSERT/UPDATE/DELETE statement is admitted, while
 * session state, transaction control, privilege changes, advisory locks, DDL,
 * server-file functions, COPY plumbing, and DO blocks are rejected even inside
 * strings/comments cannot bypass the lexical mask.
 */
export function enforcePostgresStrongTenantSql(sql: string, op: string): void {
  const masked = maskSql(sql);
  const statements = splitStatements(masked);
  if (statements.length !== 1) throw postgresError("TENANT_UNAUTHORIZED", op, "strong PostgreSQL tenant SQL must contain exactly one statement");
  const statement = statements[0]!;
  if (!/^(?:select|with|values|insert|update|delete)\b/i.test(statement) || FORBIDDEN_LEADING.test(statement) || FORBIDDEN_FUNCTION.test(statement) || FORBIDDEN_SERVER_COPY.test(statement) || /^\s*select[\s\S]*\binto\b/i.test(statement)) {
    throw postgresError("TENANT_UNAUTHORIZED", op, "statement is forbidden in the strong PostgreSQL tenant-isolation profile");
  }
}

interface PostgresTransactionCompletionState { completion: "open" | "committed" | "rolledback" }

export class PostgresTenantTransaction implements TenantTransaction {
  private savepointCounter = 0;

  constructor(
    private readonly connection: PostgresLowLevelConnection,
    private readonly context: PostgresTenantContext,
    private readonly isolation: "postgres-query" | "postgres-schema",
    private readonly outermost: boolean,
    private readonly strongSql: boolean,
    private readonly completion: PostgresTransactionCompletionState = { completion: "open" },
  ) {}

  static async open(
    connection: PostgresLowLevelConnection,
    context: PostgresTenantContext,
    isolation: "postgres-query" | "postgres-schema",
    options: TransactionOptions | undefined,
    op: string,
    strongSql: boolean,
  ): Promise<PostgresTenantTransaction> {
    await connection.execute(txBeginSql(options));
    try {
      await admitPostgresTenantTransaction(connection, {
        tenantKey: context.tenantKey,
        isolation,
        op,
        ...(context.schemaName === undefined ? {} : { expectedSchemaName: context.schemaName }),
      });
      return new PostgresTenantTransaction(connection, context, isolation, true, strongSql);
    } catch (error) {
      await connection.execute("ROLLBACK").catch(() => 0n);
      throw error;
    }
  }

  private assertActive(op: string): void {
    if (this.completion.completion !== "open") throw postgresError("DATABASE_CLOSED", op, "PostgreSQL transaction facade is closed");
  }

  private guard(sql: string, op: string): void {
    if (this.strongSql) enforcePostgresStrongTenantSql(sql, op);
  }

  private async verifyPinnedTenantContext(op: string): Promise<void> {
    const rows = await this.connection.query<{ tenant_key: string | null }>(`SELECT current_setting('tenantdb.tenant_key', true) AS tenant_key`);
    if (rows[0]?.tenant_key !== this.context.tenantKey) {
      this.completion.completion = "rolledback";
      await this.connection.execute("ROLLBACK").catch(() => 0n);
      throw postgresError("TENANT_STATE_CONFLICT", op, "pinned tenant context changed or disappeared inside the transaction; rolled back fail-closed");
    }
  }

  private async beforeStatement(sql: string, op: string): Promise<void> {
    this.assertActive(op);
    this.guard(sql, op);
    paramsOf(undefined);
    await this.verifyPinnedTenantContext(op);
  }

  async execute(sql: string, params?: SqlBindParameters, options?: CallOptions): Promise<ExecuteResult> {
    const op = "postgres.transaction.execute";
    assertOperationCanStart(options, op);
    const args = paramsOf(params);
    await this.beforeStatement(sql, op);
    try {
      const rows = await this.connection.query<Record<string, unknown>>(sql, args) as readonly Record<string, unknown>[] & { readonly count?: number };
      await this.verifyPinnedTenantContext(op);
      return resultOf(rows);
    } catch (error) {
      throw mapPostgresError(error, op);
    }
  }

  async query<T = Record<string, unknown>>(sql: string, params?: SqlBindParameters, options?: CallOptions): Promise<readonly T[]> {
    const op = "postgres.transaction.query";
    assertOperationCanStart(options, op);
    const args = paramsOf(params);
    await this.beforeStatement(sql, op);
    try {
      const rows = await this.connection.query<T>(sql, args);
      await this.verifyPinnedTenantContext(op);
      return rows;
    } catch (error) {
      throw mapPostgresError(error, op);
    }
  }

  async *stream<T = Record<string, unknown>>(sql: string, params?: SqlBindParameters, options?: CallOptions): AsyncIterable<T> {
    const op = "postgres.transaction.stream";
    assertOperationCanStart(options, op);
    const args = paramsOf(params);
    await this.beforeStatement(sql, op);
    try {
      for await (const row of this.connection.cursor<T>(sql, args, 64)) yield row;
      await this.verifyPinnedTenantContext(op);
    } catch (error) {
      throw mapPostgresError(error, op);
    }
  }

  async transaction<T>(callback: (transaction: TenantTransaction) => T | Promise<T>, options?: TransactionOptions, callOptions?: CallOptions): Promise<T> {
    const op = "postgres.transaction.savepoint";
    assertOperationCanStart(callOptions, op);
    this.assertActive(op);
    if (options?.readOnly !== undefined || options?.postgresIsolation !== undefined || options?.mode !== undefined) {
      throw postgresError("TENANT_UNAUTHORIZED", op, "nested PostgreSQL savepoints inherit the outer transaction mode");
    }
    this.savepointCounter += 1;
    const name = `tenantdb_sp_${this.savepointCounter}`;
    await this.connection.execute(`SAVEPOINT ${name}`);
    const nested = new PostgresTenantTransaction(this.connection, this.context, this.isolation, false, this.strongSql, this.completion);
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
    if (!this.outermost || this.completion.completion === "committed") return;
    if (this.completion.completion === "rolledback") throw postgresError("DATABASE_CLOSED", "postgres.transaction.commit", "PostgreSQL transaction was already rolled back fail-closed");
    this.completion.completion = "committed";
    await this.connection.execute("COMMIT");
  }

  async rollback(): Promise<void> {
    if (!this.outermost || this.completion.completion !== "open") return;
    this.completion.completion = "rolledback";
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
    let committed = false;
    try {
      transaction = await this.runtime.openTenantTransaction(connection, this.tenantContext, undefined, "postgres.tenant.stream");
      for await (const row of transaction.stream<T>(sql, params, options)) yield row;
      await transaction.commit();
      committed = true;
    } finally {
      if (!committed && transaction !== undefined) await transaction.rollback();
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
  private readonly strongSql: boolean;
  private closed = false;

  constructor(readonly options: PostgresRuntimeOptions) {
    const validated = validatePostgresRuntimeOptions(options);
    const strongIsolation = options.strongIsolation ?? true;
    const unsafe = options.allowUnsafeRawSql === true;
    if (strongIsolation && unsafe) throw postgresError("TENANT_UNAUTHORIZED", "postgres.runtime.validate", "allowUnsafeRawSql cannot be combined with the strong isolation profile");
    if (!strongIsolation && !unsafe) throw postgresError("TENANT_UNAUTHORIZED", "postgres.runtime.validate", "weakening PostgreSQL isolation requires explicit allowUnsafeRawSql:true");
    if (unsafe && validated.profile !== "arbitrary-raw-sql") throw postgresError("TENANT_UNAUTHORIZED", "postgres.runtime.validate", "unsafe raw SQL requires the arbitrary-raw-sql pool profile");
    if (options.connectionBudget !== undefined) assertPostgresConnectionBudget(options.connectionBudget);
    validatePostgresConnectionConfig(options.connection, "runtime", { profile: validated.profile, releaseMode: validated.releaseMode, closedProfileProof: options.closedProfileProof === true });
    this.strongSql = strongIsolation;
    this.releaseMode = validated.releaseMode;
    this.pool = new PostgresPool(createPostgresJsPool(options.connection), options.connection, this.releaseMode, options.expectedSearchPath);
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
      return await PostgresTenantTransaction.open(connection, context, this.options.isolation, options, op, this.strongSql);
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
