import { createUuidV7, parseSchemaFingerprint, parseSchemaUnitId, type SchemaFingerprint, type SchemaUnitId } from "../core/ids.js";
import { postgresError, quotePostgresIdentifier } from "./keys.js";
import type { TenantDataInventory } from "../core/records.js";
import type { PostgresLowLevelConnection } from "./driver.js";
import { validatePostgresConnectionConfig, type PostgresPool } from "./pool.js";
import { assertPostgresConnectionBudget, observePostgresConnectionUtilization } from "./budget.js";
import type { PostgresConnectionBudgetDeclaration } from "./types.js";
import { SchemaReconciler, DesiredState, Duration, type SqlConnection, type SqlDataSource, type DatabaseMetadata } from "@epicquest-studios/schema-reconciler-core";
import { PostgreSqlDialect } from "@epicquest-studios/schema-reconciler-postgresql";

export interface PostgresSchemaStateRow {
  readonly schemaUnitId: SchemaUnitId;
  readonly scope: "postgres-query-shared" | "postgres-schema";
  readonly schemaName: string;
  readonly targetVersion: bigint;
  readonly appliedVersion?: bigint;
  readonly minimumToleratedVersion: bigint;
  readonly status: "pending" | "claimed" | "reconciling" | "verifying" | "current" | "failed-retryable" | "failed-final" | "blocked";
  readonly schemaFingerprint?: SchemaFingerprint;
  readonly claimedBy?: string;
  readonly claimToken?: string;
  readonly claimExpiresAt?: Date;
  readonly attempts: number;
  readonly lastError?: string;
}

export interface PostgresSchemaClaim {
  readonly row: PostgresSchemaStateRow;
  readonly workerId: string;
  readonly claimToken: string;
  readonly leaseExpiresAt: Date;
}

function bigintOf(value: unknown): bigint {
  return typeof value === "bigint" ? value : BigInt(String(value ?? 0));
}
function stateRow(row: Record<string, unknown>): PostgresSchemaStateRow {
  return {
    schemaUnitId: parseSchemaUnitId(row.schema_unit_id),
    scope: row.scope as never,
    schemaName: String(row.schema_name),
    targetVersion: bigintOf(row.target_version),
    ...(row.applied_version === null || row.applied_version === undefined ? {} : { appliedVersion: bigintOf(row.applied_version) }),
    minimumToleratedVersion: bigintOf(row.minimum_tolerated_version),
    status: row.status as never,
    ...(typeof row.schema_fingerprint === "string" ? { schemaFingerprint: parseSchemaFingerprint(row.schema_fingerprint) } : {}),
    ...(typeof row.claimed_by === "string" ? { claimedBy: row.claimed_by } : {}),
    ...(typeof row.claim_token === "string" ? { claimToken: row.claim_token } : {}),
    ...(row.claim_expires_at instanceof Date ? { claimExpiresAt: row.claim_expires_at } : {}),
    attempts: Number(row.attempts ?? 0),
    ...(typeof row.last_error === "string" ? { lastError: row.last_error } : {}),
  };
}

export async function upsertPostgresSchemaState(
  connection: PostgresLowLevelConnection,
  input: { schemaUnitId: SchemaUnitId; scope: "postgres-query-shared" | "postgres-schema"; schemaName: string; targetVersion: bigint; minimumToleratedVersion: bigint },
): Promise<void> {
  await connection.execute(
    `INSERT INTO tenantdb_control.tenant_schema_state
     (schema_unit_id, scope, schema_name, target_version, minimum_tolerated_version, status)
     VALUES ($1,$2,$3,$4,$5,'pending')
     ON CONFLICT (schema_unit_id) DO UPDATE
       SET target_version = EXCLUDED.target_version,
           minimum_tolerated_version = EXCLUDED.minimum_tolerated_version,
           status = CASE WHEN tenantdb_control.tenant_schema_state.status = 'current'
                           AND tenantdb_control.tenant_schema_state.applied_version = EXCLUDED.target_version
                         THEN 'current' ELSE 'pending' END,
           updated_at = now()`,
    [input.schemaUnitId, input.scope, input.schemaName, input.targetVersion.toString(), input.minimumToleratedVersion.toString()],
  );
}

export async function readPostgresSchemaState(connection: PostgresLowLevelConnection, schemaUnitId: SchemaUnitId): Promise<PostgresSchemaStateRow | undefined> {
  const rows = await connection.query<Record<string, unknown>>(`SELECT * FROM tenantdb_control.tenant_schema_state WHERE schema_unit_id=$1`, [schemaUnitId]);
  return rows[0] === undefined ? undefined : stateRow(rows[0]);
}

export async function claimPostgresSchemaUnits(
  connection: PostgresLowLevelConnection,
  input: { workerId: string; limit: number; leaseMs: number; scope?: "postgres-query-shared" | "postgres-schema"; schemaUnitIds?: readonly string[] },
): Promise<readonly PostgresSchemaClaim[]> {
  await connection.execute("BEGIN");
  try {
    const rows = await connection.query<Record<string, unknown>>(
      `SELECT * FROM tenantdb_control.tenant_schema_state
       WHERE ($1::text IS NULL OR scope=$1)
         AND (cardinality($3::text[])=0 OR schema_unit_id=ANY($3::text[]))
         AND ((status='pending' AND target_version > coalesce(applied_version,-1))
           OR (status='failed-retryable' AND target_version > coalesce(applied_version,-1) AND (claim_expires_at IS NULL OR claim_expires_at <= now()))
           OR (status IN ('claimed','reconciling','verifying') AND claim_expires_at < now()))
       ORDER BY schema_unit_id LIMIT $2 FOR UPDATE SKIP LOCKED`,
      [input.scope ?? null, Math.max(1, input.limit), [...(input.schemaUnitIds ?? [])]],
    );
    const claims: PostgresSchemaClaim[] = [];
    for (const candidate of rows) {
      const token = createUuidV7();
      const expires = new Date(Date.now() + input.leaseMs);
      const updated = await connection.query<Record<string, unknown>>(
        `UPDATE tenantdb_control.tenant_schema_state
         SET status='claimed', claimed_by=$2, claim_token=$3::uuid, claim_expires_at=$4,
             lease_renewed_at=now(), attempts=attempts+1, last_error=NULL, updated_at=now()
         WHERE schema_unit_id=$1 RETURNING *`,
        [candidate.schema_unit_id, input.workerId, token, expires],
      );
      if (updated[0] !== undefined) claims.push({ row: stateRow(updated[0]), workerId: input.workerId, claimToken: token, leaseExpiresAt: expires });
    }
    await connection.execute("COMMIT");
    return claims;
  } catch (error) {
    await connection.execute("ROLLBACK").catch(() => 0n);
    throw error;
  }
}

export async function renewPostgresSchemaClaim(connection: PostgresLowLevelConnection, schemaUnitId: SchemaUnitId, workerId: string, claimToken: string, leaseMs: number): Promise<boolean> {
  const rows = await connection.query<{ renewed: boolean }>(
    `UPDATE tenantdb_control.tenant_schema_state
     SET claim_expires_at=$4, lease_renewed_at=now(), updated_at=now()
     WHERE schema_unit_id=$1 AND claimed_by=$2 AND claim_token=$3::uuid
     RETURNING true AS renewed`,
    [schemaUnitId, workerId, claimToken, new Date(Date.now() + leaseMs)],
  );
  return rows.length !== 0;
}

export async function transitionPostgresSchemaClaimStatus(
  connection: PostgresLowLevelConnection,
  input: { schemaUnitId: SchemaUnitId; workerId: string; claimToken: string; status: "reconciling" | "verifying" },
): Promise<boolean> {
  const rows = await connection.query<Record<string, unknown>>(
    `UPDATE tenantdb_control.tenant_schema_state
     SET status=$4, lease_renewed_at=now(), updated_at=now()
     WHERE schema_unit_id=$1 AND claimed_by=$2 AND claim_token=$3::uuid RETURNING schema_unit_id`,
    [input.schemaUnitId, input.workerId, input.claimToken, input.status],
  );
  return rows.length !== 0;
}

export async function completePostgresSchemaClaim(
  connection: PostgresLowLevelConnection,
  input: { schemaUnitId: SchemaUnitId; workerId: string; claimToken: string; appliedVersion: bigint; fingerprint: SchemaFingerprint },
): Promise<boolean> {
  const rows = await connection.query<Record<string, unknown>>(
    `UPDATE tenantdb_control.tenant_schema_state
     SET status='current', applied_version=$4, schema_fingerprint=$5, claimed_by=NULL, claim_token=NULL,
         claim_expires_at=NULL, last_error=NULL, updated_at=now()
     WHERE schema_unit_id=$1 AND claimed_by=$2 AND claim_token=$3::uuid RETURNING schema_unit_id`,
    [input.schemaUnitId, input.workerId, input.claimToken, input.appliedVersion.toString(), input.fingerprint],
  );
  return rows.length !== 0;
}

export async function failPostgresSchemaClaim(
  connection: PostgresLowLevelConnection,
  input: { schemaUnitId: SchemaUnitId; workerId: string; claimToken: string; final: boolean; message: string; maxAttempts?: number; backoffMs?: number },
): Promise<boolean> {
  const state = await readPostgresSchemaState(connection, input.schemaUnitId);
  const terminal = input.final || (input.maxAttempts !== undefined && (state?.attempts ?? 0) >= input.maxAttempts);
  const backoffMs = input.backoffMs ?? 1000;
  const jittered = Math.floor(backoffMs * Math.pow(2, Math.max(0, (state?.attempts ?? 1) - 1)) * (0.5 + Math.random() * 0.5));
  const rows = await connection.query<Record<string, unknown>>(
    `UPDATE tenantdb_control.tenant_schema_state
     SET status=$4, claimed_by=NULL, claim_token=NULL,
         claim_expires_at=CASE WHEN $4='failed-retryable' THEN now() + ($6::int * interval '1 millisecond') ELSE NULL END,
         lease_renewed_at=NULL, last_error=$5, updated_at=now()
     WHERE schema_unit_id=$1 AND claimed_by=$2 AND claim_token=$3::uuid RETURNING schema_unit_id`,
    [input.schemaUnitId, input.workerId, input.claimToken, terminal ? "failed-final" : "failed-retryable", input.message.slice(0, 512), jittered],
  );
  return rows.length !== 0;
}

class ReconcilerConnection implements SqlConnection {
  private autoCommit = true;
  private inTransaction = false;
  private closed = false;
  constructor(private readonly connection: PostgresLowLevelConnection, private readonly pool: PostgresPool, private readonly onClose?: () => void) {}
  private async ensure(): Promise<void> {
    if (!this.autoCommit && !this.inTransaction) {
      await this.connection.execute("BEGIN");
      this.inTransaction = true;
    }
  }
  async metadata(): Promise<DatabaseMetadata> {
    const rows = await this.connection.query<{ server_version_num: string }>(`SHOW server_version_num`);
    return { databaseProductName: "PostgreSQL", databaseMajorVersion: Math.floor(Number(rows[0]?.server_version_num ?? 0) / 10000) };
  }
  async execute(sql: string): Promise<void> { await this.ensure(); await this.connection.execute(sql); }
  async query<R = Record<string, unknown>>(sql: string, params: readonly unknown[] = []): Promise<R[]> { await this.ensure(); return [...await this.connection.query<R>(sql, params)]; }
  getAutoCommit(): boolean { return this.autoCommit; }
  async setAutoCommit(on: boolean): Promise<void> {
    if (this.autoCommit === on) return;
    if (on && this.inTransaction) { await this.connection.execute("COMMIT"); this.inTransaction = false; }
    this.autoCommit = on;
    if (!on) await this.ensure();
  }
  async commit(): Promise<void> { if (this.inTransaction) { await this.connection.execute("COMMIT"); this.inTransaction = false; } }
  async rollback(): Promise<void> { if (this.inTransaction) { await this.connection.execute("ROLLBACK").catch(() => 0n); this.inTransaction = false; } }
  async close(): Promise<void> {
    if (!this.closed) {
      this.closed = true;
      await this.rollback();
      await this.pool.release(this.connection);
      this.onClose?.();
    }
  }
}

class ReconcilerDataSource implements SqlDataSource {
  constructor(private readonly pool: PostgresPool, private readonly executor: PostgresReconciliationExecutor) {}
  async connect(): Promise<SqlConnection> {
    if (this.executor.reconcileTerminationRequested) throw postgresError("MIGRATION_FAILED", "postgres.reconciler.cancel", "reconciliation was cancelled after fleet lease loss");
    const connection = await this.pool.acquire("postgres.reconciler.connect");
    const pid = await this.executor.trackBackend(connection);
    if (this.executor.reconcileTerminationRequested) {
      await this.executor.terminateBackend(pid);
      connection.release();
      throw postgresError("MIGRATION_FAILED", "postgres.reconciler.cancel", "reconciliation was cancelled after fleet lease loss");
    }
    await connection.execute("SET ROLE tenantdb_owner");
    return new ReconcilerConnection(connection, this.pool, () => this.executor.untrackBackend(pid));
  }
}

export interface PostgresReconcileInput {
  readonly schemaUnitId: SchemaUnitId;
  readonly namespace: string;
  readonly desiredSchemaSql: string;
  readonly targetVersion: bigint;
  readonly lockTimeoutMs?: number;
  readonly statementTimeoutMs?: number;
}
export interface PostgresReconcileResult {
  readonly schemaUnitId: SchemaUnitId;
  readonly namespace: string;
  readonly appliedVersion: bigint;
  readonly schemaFingerprint: SchemaFingerprint;
  readonly outcome: string;
  readonly changed: boolean;
}

export class PostgresReconciliationExecutor {
  private readonly activeBackendPids = new Set<number>();
  reconcileTerminationRequested = false;
  constructor(private readonly pool: PostgresPool) {
    validatePostgresConnectionConfig(pool.config, "migrator");
  }
  async trackBackend(connection: PostgresLowLevelConnection): Promise<number> {
    const rows = await connection.query<{ pid: number }>(`SELECT pg_backend_pid() AS pid`);
    const pid = Number(rows[0]?.pid ?? 0);
    if (pid !== 0) this.activeBackendPids.add(pid);
    return pid;
  }
  untrackBackend(pid: number): void { this.activeBackendPids.delete(pid); }
  async terminateBackend(pid: number, control?: PostgresLowLevelConnection): Promise<void> {
    if (control !== undefined) {
      await control.execute(`SELECT pg_terminate_backend($1)`, [pid]).catch(() => 0n);
      return;
    }
    await this.pool.withConnection(async (connection) => {
      await connection.execute(`SELECT pg_terminate_backend($1)`, [pid]).catch(() => 0n);
    }, "postgres.reconciler.terminate").catch(() => undefined);
  }
  /** Fence-loss cancellation is immediate: every currently registered worker backend
   * is terminated so in-flight DDL stops rather than finishing after another worker
   * owns recovery. New connections are refused by reconcileTerminationRequested. */
  async terminateActiveBackends(control?: PostgresLowLevelConnection): Promise<void> {
    this.reconcileTerminationRequested = true;
    await Promise.all([...this.activeBackendPids].map((pid) => this.terminateBackend(pid, control)));
  }
  async reconcile(input: PostgresReconcileInput): Promise<PostgresReconcileResult> {
    this.reconcileTerminationRequested = false;
    await this.pool.withConnection(async (connection) => {
      const pid = await this.trackBackend(connection);
      try {
        if (this.reconcileTerminationRequested) throw postgresError("MIGRATION_FAILED", "postgres.reconciler.cancel", "reconciliation was cancelled after fleet lease loss");
        await connection.execute(`CREATE SCHEMA IF NOT EXISTS ${quotePostgresIdentifier(input.namespace)}`);
      } finally { this.untrackBackend(pid); }
    }, "postgres.reconciler.ensureNamespace");
    if (this.reconcileTerminationRequested) throw postgresError("MIGRATION_FAILED", "postgres.reconciler.cancel", "reconciliation was cancelled after fleet lease loss");
    const reconciler = SchemaReconciler.builder()
      .dataSource(new ReconcilerDataSource(this.pool, this))
      .namespace(input.namespace)
      .desiredState(DesiredState.ofScript(input.desiredSchemaSql))
      .dialect(new PostgreSqlDialect())
      .lockTimeout(Duration.ofMillis(input.lockTimeoutMs ?? 5000))
      .statementTimeout(Duration.ofMillis(input.statementTimeoutMs ?? 30000))
      .filter((id) => !id.name.startsWith("_tenant_db_"))
      .build();
    const report = await reconciler.reconcile();
    return {
      schemaUnitId: input.schemaUnitId,
      namespace: input.namespace,
      appliedVersion: input.targetVersion,
      schemaFingerprint: parseSchemaFingerprint(report.plan.desiredFingerprint),
      outcome: String(report.outcome),
      changed: report.applied.length !== 0,
    };
  }

  /** Apply the mandatory tenant-object hardening through the migrator/owner path.
   * Verification remains read-only and is performed separately by the control role. */
  async hardenNamespace(namespace: string): Promise<void> {
    await this.pool.withConnection(async (connection) => {
      await connection.execute("SET ROLE tenantdb_owner");
      const { applyPostgresRlsPolicy, postgresCanonicalTenantIndexSql } = await import("./rls.js");
      const { applyPostgresTenantTableGrants } = await import("./roles.js");
      const rows = await connection.query<{ table_name: string }>(
        `SELECT c.relname AS table_name FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
         WHERE n.nspname=$1 AND c.relkind IN ('r','p') AND pg_get_userbyid(c.relowner)='tenantdb_owner'`, [namespace]);
      for (const row of rows) {
        await connection.execute(postgresCanonicalTenantIndexSql(namespace, row.table_name));
        await applyPostgresRlsPolicy(connection, namespace, row.table_name);
        await applyPostgresTenantTableGrants(connection, namespace, row.table_name);
      }
    }, "postgres.reconciler.harden");
  }
}

export async function seedPostgresSchemaWorkerPermits(connection: PostgresLowLevelConnection, count = 8): Promise<void> {
  for (let index = 1; index <= count; index += 1) await connection.execute(`INSERT INTO tenantdb_control.migration_permit(permit_id) VALUES ($1) ON CONFLICT DO NOTHING`, [index]);
}

export async function acquirePostgresSchemaWorkerPermit(connection: PostgresLowLevelConnection, workerId: string, leaseMs: number): Promise<{ permitIndex: number; token: string } | undefined> {
  const token = createUuidV7();
  const rows = await connection.query<Record<string, unknown>>(
    `UPDATE tenantdb_control.migration_permit
     SET leased_by=$1, lease_token=$2::uuid, lease_expires_at=$3, updated_at=now()
     WHERE permit_id = (SELECT permit_id FROM tenantdb_control.migration_permit
       WHERE lease_expires_at IS NULL OR lease_expires_at < now() ORDER BY permit_id LIMIT 1 FOR UPDATE SKIP LOCKED)
     RETURNING permit_id`, [workerId, token, new Date(Date.now() + leaseMs)]);
  return rows[0] === undefined ? undefined : { permitIndex: Number(rows[0].permit_id), token };
}

export async function renewPostgresSchemaWorkerPermit(connection: PostgresLowLevelConnection, permitIndex: number, token: string, leaseMs: number): Promise<boolean> {
  const rows = await connection.query<Record<string, unknown>>(`UPDATE tenantdb_control.migration_permit SET lease_expires_at=$3,updated_at=now() WHERE permit_id=$1 AND lease_token=$2::uuid RETURNING permit_id`, [permitIndex, token, new Date(Date.now() + leaseMs)]);
  return rows.length !== 0;
}

export async function releasePostgresSchemaWorkerPermit(connection: PostgresLowLevelConnection, permitIndex: number, token: string): Promise<void> {
  await connection.execute(`UPDATE tenantdb_control.migration_permit SET leased_by=NULL, lease_token=NULL, lease_expires_at=NULL, updated_at=now() WHERE permit_id=$1 AND lease_token=$2::uuid`, [permitIndex, token]);
}

/** Mandatory pre-publish verification: no schema version is made current until every
 * tenant table has canonical forced RLS and the target schema exists. */
export async function verifyPostgresSchemaObjectsBeforeCurrent(connection: PostgresLowLevelConnection, schemaName: string, inventory?: TenantDataInventory): Promise<void> {
  const { verifyPostgresRlsPolicy } = await import("./rls.js");
  const rows = await connection.query<{ table_name: string; owner: string }>(
    `SELECT c.relname AS table_name, pg_get_userbyid(c.relowner) AS owner FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relkind IN ('r','p')`, [schemaName]);
  const findings: string[] = [];
  const schemaRows = await connection.query<{ nspname: string }>(`SELECT nspname FROM pg_namespace WHERE nspname=$1`, [schemaName]);
  if (schemaRows.length === 0) findings.push(`${schemaName}:schema-missing`);
  const mandatoryTenantTables = new Set<string>();
  if (inventory !== undefined) {
    for (const table of inventory.tables) {
      if (table.ownership !== "tenant") continue;
      const parts = table.table.split(".").filter((part) => part.length !== 0);
      const tableSchema = parts.length === 2 ? parts[0]! : schemaName;
      const tableName = parts.at(-1)!;
      if (tableSchema === schemaName) mandatoryTenantTables.add(tableName);
    }
  }
  if (schemaName === "public" && inventory === undefined) findings.push("public:mandatory-inventory-missing");
  for (const row of rows) {
    const mandatory = schemaName !== "public" || mandatoryTenantTables.has(row.table_name);
    if (schemaName === "public" && !mandatory) continue;
    if (row.owner !== "tenantdb_owner") {
      findings.push(`${schemaName}.${row.table_name}:owner-${row.owner}`);
      continue;
    }
    const report = await verifyPostgresRlsPolicy(connection, schemaName, row.table_name);
    if (!report.valid) findings.push(`${schemaName}.${row.table_name}:${report.findings.join(",")}`);
    mandatoryTenantTables.delete(row.table_name);
  }
  for (const missing of mandatoryTenantTables) findings.push(`${schemaName}.${missing}:mandatory-inventory-table-missing`);
  if (findings.length !== 0) throw postgresError("MIGRATION_FAILED", "postgres.migration.verify", "schema verification failed before current", false, { findings });
}

export class PostgresSchemaFleetScheduler {
  constructor(
    private readonly pool: PostgresPool,
    private readonly executor: PostgresReconciliationExecutor,
    private readonly workerId: string,
    private readonly leaseMs = 30000,
    private readonly maxAttempts = 5,
    private readonly connectionBudget?: PostgresConnectionBudgetDeclaration,
  ) {}

  async runOnce(input: { limit?: number; scope?: "postgres-query-shared" | "postgres-schema"; desiredSchemaByUnit: Readonly<Record<string, string>>; inventory?: TenantDataInventory }): Promise<readonly PostgresReconcileResult[]> {
    const results: PostgresReconcileResult[] = [];
    await this.pool.withConnection(async (control) => {
      if (this.connectionBudget !== undefined) assertPostgresConnectionBudget(this.connectionBudget, await observePostgresConnectionUtilization(control));
      await seedPostgresSchemaWorkerPermits(control);
      const permit = await acquirePostgresSchemaWorkerPermit(control, this.workerId, this.leaseMs);
      if (permit === undefined) return;
      try {
        const desiredUnitIds = Object.keys(input.desiredSchemaByUnit);
        const claims = await claimPostgresSchemaUnits(control, { workerId: this.workerId, limit: input.limit ?? 8, leaseMs: this.leaseMs, schemaUnitIds: desiredUnitIds, ...(input.scope === undefined ? {} : { scope: input.scope }) });
        for (const claim of claims) {
          const desired = input.desiredSchemaByUnit[claim.row.schemaUnitId];
          if (desired === undefined) {
            await failPostgresSchemaClaim(control, { schemaUnitId: claim.row.schemaUnitId, workerId: this.workerId, claimToken: claim.claimToken, final: false, maxAttempts: this.maxAttempts, message: "desired schema unavailable" });
            continue;
          }
          let leaseLost = false;
          const renewal = setInterval(() => {
            void (async () => {
              const [rowOk, permitOk] = await Promise.all([
                renewPostgresSchemaClaim(control, claim.row.schemaUnitId, this.workerId, claim.claimToken, this.leaseMs).catch(() => false),
                renewPostgresSchemaWorkerPermit(control, permit.permitIndex, permit.token, this.leaseMs).catch(() => false),
              ]);
              if (!rowOk || !permitOk) {
                leaseLost = true;
                void this.executor.terminateActiveBackends(control);
              }
            })();
          }, Math.max(100, Math.floor(this.leaseMs / 3)));
          try {
            const markedReconciling = await transitionPostgresSchemaClaimStatus(control, { schemaUnitId: claim.row.schemaUnitId, workerId: this.workerId, claimToken: claim.claimToken, status: "reconciling" });
            if (!markedReconciling) throw postgresError("MIGRATION_FAILED", "postgres.scheduler.lease", "schema claim lease was lost before reconciliation");
            const result = await this.executor.reconcile({ schemaUnitId: claim.row.schemaUnitId, namespace: claim.row.schemaName, desiredSchemaSql: desired, targetVersion: claim.row.targetVersion });
            if (leaseLost) throw postgresError("MIGRATION_FAILED", "postgres.scheduler.lease", "schema claim or worker permit lease was lost; cancellation is mandatory");
            const markedVerifying = await transitionPostgresSchemaClaimStatus(control, { schemaUnitId: claim.row.schemaUnitId, workerId: this.workerId, claimToken: claim.claimToken, status: "verifying" });
            if (!markedVerifying) throw postgresError("MIGRATION_FAILED", "postgres.scheduler.lease", "schema claim lease was lost before verification");
            const permitStillValid = await renewPostgresSchemaWorkerPermit(control, permit.permitIndex, permit.token, this.leaseMs);
            const claimStillValid = await renewPostgresSchemaClaim(control, claim.row.schemaUnitId, this.workerId, claim.claimToken, this.leaseMs);
            if (!permitStillValid || !claimStillValid) throw postgresError("MIGRATION_FAILED", "postgres.scheduler.lease", "schema claim or worker permit lease was lost before verification");
            await this.executor.hardenNamespace(claim.row.schemaName);
            await verifyPostgresSchemaObjectsBeforeCurrent(control, claim.row.schemaName, input.inventory);
            const completed = await completePostgresSchemaClaim(control, { schemaUnitId: claim.row.schemaUnitId, workerId: this.workerId, claimToken: claim.claimToken, appliedVersion: result.appliedVersion, fingerprint: result.schemaFingerprint });
            if (!completed) throw postgresError("MIGRATION_FAILED", "postgres.scheduler.complete", "schema claim lease was lost before completion");
            results.push(result);
          } catch (error) {
            await failPostgresSchemaClaim(control, { schemaUnitId: claim.row.schemaUnitId, workerId: this.workerId, claimToken: claim.claimToken, final: false, maxAttempts: this.maxAttempts, message: error instanceof Error ? error.message : "reconciliation failed" });
          } finally {
            clearInterval(renewal);
          }
        }
      } finally {
        await releasePostgresSchemaWorkerPermit(control, permit.permitIndex, permit.token);
      }
    }, "postgres.scheduler.runOnce");
    return results;
  }
}

export function validatePostgresMigratorPoolerMode(poolerMode: "direct" | "session" | "transaction"): void {
  if (poolerMode === "transaction") {
    throw postgresError("MIGRATION_FAILED", "postgres.migrator.validate", "tenantdb_migrator must use direct PostgreSQL or session pooling; PgBouncer transaction pooling is forbidden");
  }
}
