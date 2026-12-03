import type { PostgresLowLevelConnection, PostgresLowLevelPool } from "./driver.js";
import { mapPostgresError } from "./errors.js";
import { postgresError } from "./keys.js";
import type {
  PostgresConnectionConfig,
  PostgresPoolerCompatibilityResult,
  PostgresPoolerMode,
  PostgresPoolProfile,
  PostgresPoolTelemetry,
  PostgresReleaseMode,
  PostgresRuntimeOptions,
} from "./types.js";

function nowNs(): bigint {
  return process.hrtime.bigint();
}

function baseTelemetry(maxConnections: number): PostgresPoolTelemetry {
  return {
    maxConnections,
    connections: 0,
    opening: 0,
    idle: 0,
    inUse: 0,
    waiting: 0,
    acquireCount: 0n,
    acquireTimeoutCount: 0n,
    acquireWaitNanosecondsTotal: 0n,
    releaseCount: 0n,
    resetCount: 0n,
    resetFailureCount: 0n,
    resetDurationNanosecondsTotal: 0n,
    dirtyConnectionCount: 0n,
    destroyedConnectionCount: 0n,
    tenantContextFailureCount: 0n,
    lifecycleGuardFailureCount: 0n,
    rlsVerificationFailureCount: 0n,
    searchPathInvariantFailureCount: 0n,
    advisoryLockWaitCount: 0n,
    advisoryLockTimeoutCount: 0n,
  };
}

export function evaluatePoolerCompatibility(input: {
  readonly poolerMode: PostgresPoolerMode;
  readonly releaseMode: PostgresReleaseMode;
  readonly profile: PostgresPoolProfile;
  readonly closedProfileProof?: boolean;
  readonly purpose?: "runtime" | "control" | "migrator" | "operator";
}): PostgresPoolerCompatibilityResult {
  if (input.purpose === "migrator" && input.poolerMode === "transaction") {
    return { supported: false, releaseMode: input.releaseMode, reason: "schema-reconciler uses session-level advisory locks; transaction pooling is forbidden for migrator connections" };
  }
  if (input.profile === "arbitrary-raw-sql") {
    if (input.poolerMode === "transaction") {
      return { supported: false, releaseMode: input.releaseMode, reason: "arbitrary raw SQL is unsupported through transaction pooling because client-side reset may reach another backend" };
    }
    if (input.releaseMode === "controlled") {
      return { supported: false, releaseMode: input.releaseMode, reason: "controlled reset is not proven for arbitrary raw SQL" };
    }
    return { supported: input.releaseMode === "strict" || input.releaseMode === "unsafe-no-reset", releaseMode: input.releaseMode, reason: input.releaseMode === "strict" ? "strict reset supports direct/session-pooled arbitrary SQL" : "unsafe no-reset is an explicit benchmark/trusted-workload opt-out" };
  }
  if (input.profile === "closed-tenant-api") {
    if (input.releaseMode === "controlled" && input.closedProfileProof !== true) {
      return { supported: false, releaseMode: input.releaseMode, reason: "controlled reset requires an explicit closed-profile proof" };
    }
    if (input.poolerMode === "transaction" && input.releaseMode !== "controlled" && input.releaseMode !== "unsafe-no-reset") {
      return { supported: false, releaseMode: input.releaseMode, reason: "transaction pooling requires controlled closed-profile proof or an explicit unsafe opt-out" };
    }
    return { supported: true, releaseMode: input.releaseMode, reason: "closed tenant API uses transaction-local state only" };
  }
  return { supported: true, releaseMode: input.releaseMode, reason: "benchmark/trusted workload profile" };
}

export function validatePostgresRuntimeOptions(options: PostgresRuntimeOptions): Required<Pick<PostgresRuntimeOptions, "releaseMode" | "profile">> {
  const releaseMode = options.releaseMode ?? "strict";
  const profile = options.profile ?? "arbitrary-raw-sql";
  const compatibility = evaluatePoolerCompatibility({
    poolerMode: options.connection.poolerMode ?? "direct",
    releaseMode,
    profile,
    ...(options.closedProfileProof === undefined ? {} : { closedProfileProof: options.closedProfileProof }),
    purpose: options.connection.purpose ?? "runtime",
  });
  if (!compatibility.supported) {
    throw postgresError("PROVISIONING_FAILED", "postgres.pool.validate", compatibility.reason);
  }
  if (releaseMode === "unsafe-no-reset" && options.allowUnsafeNoReset !== true) {
    throw postgresError("PROVISIONING_FAILED", "postgres.pool.validate", "unsafe-no-reset requires explicit benchmark/trusted-workload opt-in");
  }
  if (options.production === true) {
    const missing: string[] = [];
    if (options.connection.statementTimeoutMs === undefined) missing.push("statement_timeout");
    if (options.connection.lockTimeoutMs === undefined) missing.push("lock_timeout");
    if (options.connection.idleInTransactionSessionTimeoutMs === undefined) missing.push("idle_in_transaction_session_timeout");
    if (options.connection.applicationName.length === 0) missing.push("application_name");
    if (missing.length !== 0) {
      throw postgresError("PROVISIONING_FAILED", "postgres.pool.validate", `production PostgreSQL pool startup parameters are missing: ${missing.join(",")}`);
    }
  }
  if (options.isolation === "postgres-schema" && options.connection.prepare === true) {
    throw postgresError("PROVISIONING_FAILED", "postgres.pool.validate", "persistent prepared statements are disabled in postgres-schema mode");
  }
  return { releaseMode, profile };
}

export function validatePostgresConnectionConfig(
  config: PostgresConnectionConfig,
  purpose: "runtime" | "control" | "migrator" | "operator",
  options: { readonly profile?: PostgresPoolProfile; readonly releaseMode?: PostgresReleaseMode; readonly closedProfileProof?: boolean } = {},
): void {
  const compatibility = evaluatePoolerCompatibility({
    poolerMode: config.poolerMode ?? "direct",
    releaseMode: options.releaseMode ?? "strict",
    profile: options.profile ?? (purpose === "migrator" || purpose === "control" ? "closed-tenant-api" : "arbitrary-raw-sql"),
    closedProfileProof: options.closedProfileProof ?? (purpose === "migrator" || purpose === "control"),
    purpose,
  });
  if (!compatibility.supported) {
    throw postgresError(purpose === "migrator" ? "MIGRATION_FAILED" : "PROVISIONING_FAILED", "postgres.connection.validate", compatibility.reason);
  }
}

interface MutableTelemetry {
  acquireCount: bigint;
  acquireTimeoutCount: bigint;
  acquireWaitNanosecondsTotal: bigint;
  releaseCount: bigint;
  resetCount: bigint;
  resetFailureCount: bigint;
  resetDurationNanosecondsTotal: bigint;
  dirtyConnectionCount: bigint;
  destroyedConnectionCount: bigint;
  tenantContextFailureCount: bigint;
  lifecycleGuardFailureCount: bigint;
  rlsVerificationFailureCount: bigint;
  searchPathInvariantFailureCount: bigint;
  advisoryLockWaitCount: bigint;
  advisoryLockTimeoutCount: bigint;
}

export class PostgresPool {
  private readonly counters: MutableTelemetry = {
    acquireCount: 0n,
    acquireTimeoutCount: 0n,
    acquireWaitNanosecondsTotal: 0n,
    releaseCount: 0n,
    resetCount: 0n,
    resetFailureCount: 0n,
    resetDurationNanosecondsTotal: 0n,
    dirtyConnectionCount: 0n,
    destroyedConnectionCount: 0n,
    tenantContextFailureCount: 0n,
    lifecycleGuardFailureCount: 0n,
    rlsVerificationFailureCount: 0n,
    searchPathInvariantFailureCount: 0n,
    advisoryLockWaitCount: 0n,
    advisoryLockTimeoutCount: 0n,
  };
  private closed = false;

  constructor(
    private readonly lowLevel: PostgresLowLevelPool,
    readonly config: PostgresConnectionConfig,
    private readonly releaseMode: PostgresReleaseMode = "strict",
    private readonly expectedSearchPath?: string,
  ) {}

  async acquire(op = "postgres.pool.acquire"): Promise<PostgresLowLevelConnection> {
    if (this.closed) {
      throw postgresError("DATABASE_CLOSED", op, "PostgreSQL pool is closed");
    }
    const started = nowNs();
    try {
      const connection = await this.lowLevel.reserve();
      this.counters.acquireCount += 1n;
      this.counters.acquireWaitNanosecondsTotal += nowNs() - started;
      return connection;
    } catch (error) {
      if (typeof error === "object" && error !== null && "code" in error && (error as { code?: unknown }).code === "QUEUE_TIMEOUT") {
        this.counters.acquireTimeoutCount += 1n;
      }
      throw mapPostgresError(error, op);
    }
  }

  async withConnection<T>(callback: (connection: PostgresLowLevelConnection) => Promise<T>, op = "postgres.pool.withConnection"): Promise<T> {
    const connection = await this.acquire(op);
    try {
      return await callback(connection);
    } finally {
      await this.release(connection);
    }
  }

  async release(connection: PostgresLowLevelConnection, mode: PostgresReleaseMode = this.releaseMode): Promise<void> {
    const started = nowNs();
    let released = false;
    try {
      if (mode !== "unsafe-no-reset") {
        await this.resetConnection(connection, mode);
      }
    } finally {
      connection.release();
      released = true;
      this.counters.releaseCount += 1n;
      this.counters.resetDurationNanosecondsTotal += nowNs() - started;
    }
    if (!released) {
      connection.release();
    }
  }

  private async resetConnection(connection: PostgresLowLevelConnection, mode: PostgresReleaseMode): Promise<void> {
    try {
      // ROLLBACK outside a transaction is a harmless PostgreSQL notice, while inside
      // one it is the mandatory first step because DISCARD ALL is not transactional.
      await connection.execute("ROLLBACK").catch(() => 0n);
      if (mode === "strict") {
        await connection.execute("DISCARD ALL");
        this.counters.resetCount += 1n;
        return;
      }
      const violations = await this.controlledViolations(connection);
      if (violations.length !== 0) {
        this.counters.dirtyConnectionCount += 1n;
        await this.destroyConnection(connection);
        return;
      }
      this.counters.resetCount += 1n;
    } catch (error) {
      this.counters.resetFailureCount += 1n;
      await this.destroyConnection(connection).catch(() => undefined);
    }
  }

  private async controlledViolations(connection: PostgresLowLevelConnection): Promise<readonly string[]> {
    const rows = await connection.query<Record<string, unknown>>(`SELECT
      current_setting('tenantdb.tenant_key', true) AS tenant_key,
      current_setting('search_path') AS search_path,
      current_user AS current_user,
      session_user AS session_user,
      pg_my_temp_schema() AS temp_schema,
      (SELECT count(*)::bigint FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()) AS advisory_locks,
      (SELECT count(*)::bigint FROM pg_cursors) AS cursors,
      (SELECT count(*)::bigint FROM pg_prepared_statements) AS prepared_statements,
      (SELECT count(*)::bigint FROM pg_listening_channels()) AS listening_channels`);
    const row = rows[0] ?? {};
    const violations: string[] = [];
    if (row.tenant_key !== null && row.tenant_key !== undefined && row.tenant_key !== "") violations.push("tenant-guc");
    if (this.expectedSearchPath !== undefined && row.search_path !== this.expectedSearchPath) {
      this.counters.searchPathInvariantFailureCount += 1n;
      violations.push("search-path");
    }
    if (row.current_user !== row.session_user) violations.push("role-or-session-authorization");
    if (row.temp_schema !== null && row.temp_schema !== undefined && row.temp_schema !== 0) violations.push("temporary-objects");
    if (BigInt(row.advisory_locks as never ?? 0n) !== 0n) violations.push("session-advisory-locks");
    if (BigInt(row.cursors as never ?? 0n) !== 0n) violations.push("cursors");
    if (BigInt(row.prepared_statements as never ?? 0n) !== 0n) violations.push("prepared-statements");
    if (BigInt(row.listening_channels as never ?? 0n) !== 0n) violations.push("listen");
    return violations;
  }

  private async destroyConnection(connection: PostgresLowLevelConnection): Promise<void> {
    this.counters.destroyedConnectionCount += 1n;
    try {
      await connection.execute("SELECT pg_terminate_backend(pg_backend_pid())");
    } catch {
      // Terminating the current backend necessarily closes the socket; postgres.js
      // observes that close and never returns the dead backend to the idle pool.
    }
  }

  recordTenantContextFailure(): void { this.counters.tenantContextFailureCount += 1n; }
  recordLifecycleGuardFailure(): void { this.counters.lifecycleGuardFailureCount += 1n; }
  recordRlsVerificationFailure(): void { this.counters.rlsVerificationFailureCount += 1n; }
  recordAdvisoryLockWait(): void { this.counters.advisoryLockWaitCount += 1n; }
  recordAdvisoryLockTimeout(): void { this.counters.advisoryLockTimeoutCount += 1n; }

  telemetry(): PostgresPoolTelemetry {
    const stats = this.lowLevel.stats();
    return {
      ...baseTelemetry(this.config.maxConnections ?? 4),
      connections: stats.connections,
      opening: stats.opening,
      idle: stats.idle,
      inUse: stats.leased,
      waiting: stats.waiting,
      ...this.counters,
    };
  }

  async end(): Promise<void> {
    this.closed = true;
    await this.lowLevel.end();
  }
}
