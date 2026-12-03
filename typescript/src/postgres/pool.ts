import type { PostgresLowLevelConnection, PostgresLowLevelPool } from "./driver.js";
import { mapPostgresError } from "./errors.js";
import { postgresError } from "./keys.js";
import type {
  PostgresConnectionConfig,
  PostgresPoolTelemetry,
  PostgresReleaseMode,
} from "./types.js";
import { evaluatePoolerCompatibility } from "./pool-validation.js";
export { evaluatePoolerCompatibility, validatePostgresConnectionConfig, validatePostgresRuntimeOptions } from "./pool-validation.js";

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
      await connection.close();
    } catch {
      // Connection close is best-effort during reset failure handling; release is
      // idempotent and the driver discards broken backends independently.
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
