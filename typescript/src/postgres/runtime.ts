import { assertOperationCanStart, type CallOptions } from "../core/call-options.js";
import { parseTenantId, parseTenantKey, type TenantKey } from "../core/ids.js";
import type { ExecuteResult, SqlBindParameters, TenantDatabase, TenantTransaction, TransactionOptions } from "../core/tenant-api.js";
import type { TenantContext } from "../core/ports.js";
import { assertPostgresConnectionBudget, observePostgresConnectionUtilization } from "./budget.js";
import { createPostgresJsPool, type PostgresLowLevelConnection } from "./driver.js";
import { admitPostgresTenantTransaction } from "./control.js";
import { mapPostgresError } from "./errors.js";
import { postgresError } from "./keys.js";
import { PostgresPool, validatePostgresConnectionConfig, validatePostgresRuntimeOptions } from "./pool.js";
import { inspectPostgresTenantSqlAst, parsePostgresAst, statementNodes } from "./sql-ast.js";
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

/**
 * SPEC.md §18 strong-profile SQL guard backed by PostgreSQL's own parse tree.  This is
 * deliberately fail-closed: exactly one SELECT/WITH/VALUES/INSERT/UPDATE/DELETE
 * statement is admitted. Session state, transaction control, privilege changes,
 * advisory locks, DDL, DO blocks, COPY plumbing, server-file/process functions,
 * quoted `"set_config"` spellings, and unaudited user functions are rejected by
 * recursive AST inspection no matter how deeply they are nested in CTEs/sublinks.
 */
export function enforcePostgresStrongTenantSql(sql: string, op: string): void {
  let ast;
  try {
    ast = parsePostgresAst(sql);
  } catch (error) {
    throw postgresError("TENANT_UNAUTHORIZED", op, "statement is not valid PostgreSQL in the strong tenant-isolation profile", false, { reason: error instanceof Error ? error.message : "parse failure" });
  }
  const statements = statementNodes(ast);
  if (statements.length !== 1) throw postgresError("TENANT_UNAUTHORIZED", op, "strong PostgreSQL tenant SQL must contain exactly one statement");
  const statement = statements[0]!;
  const kind = Object.keys(statement)[0] ?? "";
  if (!["SelectStmt", "InsertStmt", "UpdateStmt", "DeleteStmt"].includes(kind)) {
    throw postgresError("TENANT_UNAUTHORIZED", op, "statement is forbidden in the strong PostgreSQL tenant-isolation profile");
  }
  if (kind === "SelectStmt") {
    const body = statement.SelectStmt;
    if (typeof body === "object" && body !== null && "intoClause" in body) {
      throw postgresError("TENANT_UNAUTHORIZED", op, "SELECT INTO is forbidden in the strong PostgreSQL tenant-isolation profile");
    }
  }
  const issue = inspectPostgresTenantSqlAst(statement);
  if (issue !== undefined) {
    throw postgresError("TENANT_UNAUTHORIZED", op, "statement is forbidden in the strong PostgreSQL tenant-isolation profile", false, { violation: issue.kind, detail: issue.detail });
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
      // postgres.js cursors complete one network round trip per batch.  Verify the
      // pinned transaction-local tenant context after every batch and before any row
      // from that batch is yielded.  Consequently a malicious or corrupted statement
      // can never stream even one row after mutating tenantdb.tenant_key; rollback in
      // the caller then removes the unobserved effects.
      for await (const batch of this.connection.cursorBatches<T>(sql, args, 64)) {
        await this.verifyPinnedTenantContext(op);
        for (const row of batch) yield row;
      }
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
    if (this.runtime.options.connectionBudget !== undefined) await this.runtime.assertObservedConnectionBudget();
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
    this.pool = new PostgresPool(createPostgresJsPool(options.connection, { purpose: "runtime", profile: validated.profile, releaseMode: validated.releaseMode, closedProfileProof: options.closedProfileProof === true }), options.connection, this.releaseMode, options.expectedSearchPath);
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
    if (this.options.connectionBudget !== undefined) await this.assertObservedConnectionBudget();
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

  /** Runtime connection-budget feedback check. Construction performs the
   * synchronous declared-topology check; this async check adds measured
   * pg_stat_activity utilization, including tenantdb_migrator use, before a
   * production runtime starts serving or while it is running. */
  async assertObservedConnectionBudget(): Promise<void> {
    if (this.options.connectionBudget === undefined) return;
    await this.pool.withConnection(async (connection) => {
      assertPostgresConnectionBudget(this.options.connectionBudget!, await observePostgresConnectionUtilization(connection));
    }, "postgres.runtime.budget");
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
