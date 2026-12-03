import { TenantDbError } from "../core/errors.js";
import { tenantLifecycleAdmissionError } from "../core/lifecycle-validation.js";
import { createUuidV7, parseTenantId, parseTenantKey, type TenantId, type TenantKey } from "../core/ids.js";
import { TENANT_LIFECYCLE_STATES, type TenantLifecycleState } from "../core/records.js";
import type { PostgresLowLevelConnection } from "./driver.js";
import { mapPostgresError } from "./errors.js";
import {
  combinePgLocksAdvisoryKey,
  newTenantKey,
  parsePostgresSchemaName,
  postgresError,
  postgresSchemaNameForTenantKey,
  postgresSchemaSchemaUnitId,
  quotePostgresIdentifier,
  tenantLifecycleAdvisoryLockKey,
} from "./keys.js";
import type { PostgresIsolationMode, PostgresTenantLifecycleRow, PostgresTenantProvisionResult } from "./types.js";

export const POSTGRES_CONTROL_SCHEMA_SQL = [
  `CREATE SCHEMA IF NOT EXISTS tenantdb_control`,
  `CREATE TABLE IF NOT EXISTS tenantdb_control.tenant_lifecycle (
    tenant_key uuid PRIMARY KEY,
    state text NOT NULL CHECK (state IN (
      'provisioning','active','suspended','archiving','archived','restoring',
      'deleting','deleted','purging','purged','erasing','erased'
    )),
    lifecycle_generation bigint NOT NULL,
    schema_name text CHECK (schema_name IS NULL OR schema_name ~ '^t_[0-9a-f]{32}$'),
    record_version bigint NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE TABLE IF NOT EXISTS tenantdb_control.tenant_identity (
    tenant_key uuid PRIMARY KEY REFERENCES tenantdb_control.tenant_lifecycle(tenant_key) ON DELETE CASCADE,
    tenant_id text NOT NULL UNIQUE,
    isolation text NOT NULL CHECK (isolation IN ('postgres-query','postgres-schema')),
    created_at timestamptz NOT NULL DEFAULT now()
  )`,
  `ALTER TABLE tenantdb_control.tenant_identity ADD COLUMN IF NOT EXISTS isolation text`,
  `UPDATE tenantdb_control.tenant_identity i
   SET isolation = CASE WHEN l.schema_name IS NULL THEN 'postgres-query' ELSE 'postgres-schema' END
   FROM tenantdb_control.tenant_lifecycle l
   WHERE l.tenant_key = i.tenant_key AND i.isolation IS NULL`,
  `ALTER TABLE tenantdb_control.tenant_identity ALTER COLUMN isolation SET NOT NULL`,
  `DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'tenant_identity_isolation_check') THEN
    ALTER TABLE tenantdb_control.tenant_identity ADD CONSTRAINT tenant_identity_isolation_check CHECK (isolation IN ('postgres-query','postgres-schema'));
  END IF;
END $$`,
  `CREATE TABLE IF NOT EXISTS tenantdb_control.tenant_schema_state (
    schema_unit_id text PRIMARY KEY,
    scope text NOT NULL CHECK (scope IN ('postgres-query-shared','postgres-schema')),
    schema_name text NOT NULL,
    target_version bigint NOT NULL,
    applied_version bigint,
    minimum_tolerated_version bigint NOT NULL,
    status text NOT NULL CHECK (status IN (
      'pending','claimed','reconciling','verifying','current',
      'failed-retryable','failed-final','blocked'
    )),
    schema_fingerprint text,
    claimed_by text,
    claim_token uuid,
    claim_expires_at timestamptz,
    lease_renewed_at timestamptz,
    attempts integer NOT NULL DEFAULT 0,
    last_error text,
    updated_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE TABLE IF NOT EXISTS tenantdb_control.schema_worker_permits (
    permit_index integer PRIMARY KEY,
    claimed_by text,
    claim_token uuid,
    claim_expires_at timestamptz,
    updated_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE TABLE IF NOT EXISTS tenantdb_control.erasure_tombstones (
    tenant_key uuid NOT NULL,
    scope text NOT NULL CHECK (scope IN ('tenant','data-subject')),
    subject_key text NOT NULL DEFAULT '',
    suppression_required_until timestamptz NOT NULL,
    evidence_hash text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_key, scope, subject_key)
  )`,
  `CREATE TABLE IF NOT EXISTS tenantdb_control.erasure_checkpoints (
    erasure_id uuid NOT NULL,
    tenant_key uuid NOT NULL,
    schema_name text NOT NULL,
    table_name text NOT NULL,
    rows_affected bigint NOT NULL,
    completed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (erasure_id, schema_name, table_name)
  )`,
] as const;

export async function createPostgresControlSchema(connection: PostgresLowLevelConnection): Promise<void> {
  for (const statement of POSTGRES_CONTROL_SCHEMA_SQL) {
    await connection.execute(statement);
  }
}

function bigintOf(value: unknown): bigint {
  if (typeof value === "bigint") return value;
  if (typeof value === "number") return BigInt(value);
  if (typeof value === "string") return BigInt(value);
  return 0n;
}

function lifecycleRow(row: Record<string, unknown>): PostgresTenantLifecycleRow {
  return {
    tenantKey: parseTenantKey(row.tenant_key),
    state: row.state as TenantLifecycleState,
    lifecycleGeneration: bigintOf(row.lifecycle_generation),
    ...(row.schema_name === null || row.schema_name === undefined ? {} : { schemaName: String(row.schema_name) }),
    recordVersion: bigintOf(row.record_version),
    updatedAt: row.updated_at instanceof Date ? row.updated_at : new Date(String(row.updated_at)),
  };
}

export async function readPostgresTenantLifecycle(connection: PostgresLowLevelConnection, tenantKey: TenantKey): Promise<PostgresTenantLifecycleRow | undefined> {
  const rows = await connection.query<Record<string, unknown>>(
    `SELECT tenant_key::text, state, lifecycle_generation, schema_name, record_version, updated_at
     FROM tenantdb_control.tenant_lifecycle WHERE tenant_key = $1::uuid`,
    [tenantKey],
  );
  return rows[0] === undefined ? undefined : lifecycleRow(rows[0]);
}

export async function provisionPostgresTenant(
  connection: PostgresLowLevelConnection,
  request: {
    readonly tenantId: TenantId;
    readonly isolation: PostgresIsolationMode;
    readonly activate?: boolean;
    readonly targetSchemaVersion?: bigint;
    readonly minimumToleratedSchemaVersion?: bigint;
  },
): Promise<PostgresTenantProvisionResult> {
  const op = "postgres.control.provisionTenant";
  const tenantId = parseTenantId(request.tenantId);
  const tenantKey = newTenantKey();
  const schemaName = request.isolation === "postgres-schema" ? postgresSchemaNameForTenantKey(tenantKey) : undefined;
  const state: TenantLifecycleState = request.activate === false ? "provisioning" : "active";
  await connection.execute("BEGIN");
  try {
    const duplicates = await connection.query<{ tenant_key: string }>(
      `SELECT tenant_key::text FROM tenantdb_control.tenant_identity WHERE tenant_id = $1`,
      [tenantId],
    );
    if (duplicates.length !== 0) {
      throw postgresError("LIFECYCLE_OPERATION_CONFLICT", op, "external tenant identity already has a PostgreSQL tenant incarnation");
    }
    if (schemaName !== undefined) {
      await connection.execute(`CREATE SCHEMA ${quotePostgresIdentifier(schemaName)}`);
    }
    await connection.execute(
      `INSERT INTO tenantdb_control.tenant_lifecycle
       (tenant_key, state, lifecycle_generation, schema_name, record_version, updated_at)
       VALUES ($1::uuid, $2, 1, $3, 1, now())`,
      [tenantKey, state, schemaName ?? null],
    );
    await connection.execute(
      `INSERT INTO tenantdb_control.tenant_identity (tenant_key, tenant_id, isolation) VALUES ($1::uuid, $2, $3)`,
      [tenantKey, tenantId, request.isolation],
    );
    if (schemaName !== undefined && request.targetSchemaVersion !== undefined) {
      await connection.execute(
        `INSERT INTO tenantdb_control.tenant_schema_state
         (schema_unit_id, scope, schema_name, target_version, minimum_tolerated_version, status)
         VALUES ($1, 'postgres-schema', $2, $3, $4, 'pending')`,
        [postgresSchemaSchemaUnitId(schemaName), schemaName, request.targetSchemaVersion.toString(), (request.minimumToleratedSchemaVersion ?? request.targetSchemaVersion).toString()],
      );
    }
    await connection.execute("COMMIT");
  } catch (error) {
    await connection.execute("ROLLBACK").catch(() => 0n);
    if (error instanceof TenantDbError) throw error;
    throw mapPostgresError(error, op);
  }
  return {
    tenantId,
    tenantKey,
    isolation: request.isolation,
    ...(schemaName === undefined ? {} : { schemaName }),
    state,
    lifecycleGeneration: 1n,
  };
}

export async function resolvePostgresTenantById(
  connection: PostgresLowLevelConnection,
  tenantId: TenantId,
): Promise<PostgresTenantProvisionResult | undefined> {
  const rows = await connection.query<Record<string, unknown>>(
    `SELECT i.tenant_key::text, l.state, l.lifecycle_generation, l.schema_name
     FROM tenantdb_control.tenant_identity i
     JOIN tenantdb_control.tenant_lifecycle l ON l.tenant_key = i.tenant_key
     WHERE i.tenant_id = $1`,
    [parseTenantId(tenantId)],
  );
  const row = rows[0];
  if (row === undefined) return undefined;
  const schemaName = row.schema_name === null || row.schema_name === undefined ? undefined : parsePostgresSchemaName(row.schema_name, "postgres.control.resolveTenant");
  return {
    tenantId,
    tenantKey: parseTenantKey(row.tenant_key),
    isolation: schemaName === undefined ? "postgres-query" : "postgres-schema",
    ...(schemaName === undefined ? {} : { schemaName }),
    state: row.state as TenantLifecycleState,
    lifecycleGeneration: bigintOf(row.lifecycle_generation),
  };
}

/**
 * SPEC-PG §2.3 strict admission. The caller must already have issued BEGIN;
 * this sequence deliberately performs no nested transaction or session state.
 */
export async function admitPostgresTenantTransaction(
  connection: PostgresLowLevelConnection,
  input: {
    readonly tenantKey: TenantKey;
    readonly isolation: PostgresIsolationMode;
    readonly op: string;
    readonly expectedSchemaName?: string;
  },
): Promise<PostgresTenantLifecycleRow> {
  const op = input.op;
  const tenantKey = parseTenantKey(input.tenantKey);
  const lockKey = tenantLifecycleAdvisoryLockKey(tenantKey);
  try {
    await connection.query(`SELECT pg_advisory_xact_lock_shared($1::bigint)`, [lockKey.toString()]);
  } catch (error) {
    throw mapPostgresError(error, op);
  }
  let row: PostgresTenantLifecycleRow | undefined;
  try {
    row = await readPostgresTenantLifecycle(connection, tenantKey);
  } catch (error) {
    throw mapPostgresError(error, op);
  }
  if (row === undefined) {
    throw postgresError("TENANT_NOT_FOUND", op, "tenant lifecycle row is absent");
  }
  const admissionError = tenantLifecycleAdmissionError(row.state, op);
  if (admissionError !== undefined) {
    throw admissionError;
  }
  await connection.query(`SELECT set_config('tenantdb.tenant_key', $1, true)`, [tenantKey]);
  if (input.isolation === "postgres-schema") {
    if (row.schemaName === undefined) {
      throw postgresError("TENANT_STATE_CONFLICT", op, "postgres-schema lifecycle row has no schema name");
    }
    const schemaName = parsePostgresSchemaName(row.schemaName, op);
    const derived = postgresSchemaNameForTenantKey(tenantKey);
    if (schemaName !== derived || (input.expectedSchemaName !== undefined && schemaName !== input.expectedSchemaName)) {
      throw postgresError("TENANT_STATE_CONFLICT", op, "postgres-schema lifecycle schema name does not match the tenant key incarnation");
    }
    await connection.execute(`SET LOCAL search_path = pg_catalog, ${quotePostgresIdentifier(schemaName)}`);
  }
  return row;
}

export async function quiescePostgresTenant(
  connection: PostgresLowLevelConnection,
  input: {
    readonly tenantKey: TenantKey;
    readonly targetState: TenantLifecycleState;
    readonly expectedRecordVersion?: bigint;
    readonly lockTimeoutMs?: number;
    readonly op?: string;
  },
): Promise<PostgresTenantLifecycleRow> {
  const op = input.op ?? "postgres.control.quiesceTenant";
  if (!TENANT_LIFECYCLE_STATES.includes(input.targetState)) {
    throw postgresError("TENANT_STATE_CONFLICT", op, "target lifecycle state is invalid");
  }
  const tenantKey = parseTenantKey(input.tenantKey);
  const lockKey = tenantLifecycleAdvisoryLockKey(tenantKey);
  await connection.execute("BEGIN");
  try {
    await connection.execute(`SET LOCAL lock_timeout = '${Math.max(1, input.lockTimeoutMs ?? 5000)}ms'`);
    await connection.query(`SELECT pg_advisory_xact_lock($1::bigint)`, [lockKey.toString()]);
    const update = await connection.query<Record<string, unknown>>(
      `UPDATE tenantdb_control.tenant_lifecycle
       SET state = $2, record_version = record_version + 1, updated_at = now()
       WHERE tenant_key = $1::uuid
         ${input.expectedRecordVersion === undefined ? "" : "AND record_version = $3"}
       RETURNING tenant_key::text, state, lifecycle_generation, schema_name, record_version, updated_at`,
      input.expectedRecordVersion === undefined
        ? [tenantKey, input.targetState]
        : [tenantKey, input.targetState, input.expectedRecordVersion.toString()],
    );
    if (update.length === 0) {
      const exists = await readPostgresTenantLifecycle(connection, tenantKey);
      if (exists === undefined) {
        throw postgresError("TENANT_NOT_FOUND", op, "tenant lifecycle row is absent");
      }
      throw postgresError("LIFECYCLE_OPERATION_CONFLICT", op, "tenant lifecycle record-version CAS failed");
    }
    await connection.execute("COMMIT");
    return lifecycleRow(update[0]!);
  } catch (error) {
    await connection.execute("ROLLBACK").catch(() => 0n);
    if (error instanceof TenantDbError) throw error;
    throw mapPostgresError(error, op);
  }
}

export interface PostgresAdvisoryLockHolder {
  readonly pid: number;
  readonly granted: boolean;
}

export async function listTenantLifecycleAdvisoryLockHolders(
  connection: PostgresLowLevelConnection,
  tenantKey: TenantKey,
): Promise<readonly PostgresAdvisoryLockHolder[]> {
  const wanted = tenantLifecycleAdvisoryLockKey(parseTenantKey(tenantKey));
  const rows = await connection.query<Record<string, unknown>>(
    `SELECT pid, classid, objid, objsubid, granted FROM pg_locks WHERE locktype = 'advisory'`,
  );
  return rows
    .filter((row) => Number(row.objsubid) === 1 && combinePgLocksAdvisoryKey(row.classid, row.objid) === wanted)
    .map((row) => ({ pid: Number(row.pid), granted: row.granted === true }));
}

export async function cancelTenantLifecycleAdvisoryLockHolders(
  connection: PostgresLowLevelConnection,
  tenantKey: TenantKey,
  terminate = false,
): Promise<number> {
  const holders = await listTenantLifecycleAdvisoryLockHolders(connection, tenantKey);
  let cancelled = 0;
  for (const holder of holders) {
    const rows = await connection.query<Record<string, unknown>>(
      terminate ? `SELECT pg_terminate_backend($1) AS done` : `SELECT pg_cancel_backend($1) AS done`,
      [holder.pid],
    );
    if (rows[0]?.done === true) cancelled += 1;
  }
  return cancelled;
}

export async function registerPostgresErasureTombstone(
  connection: PostgresLowLevelConnection,
  input: {
    readonly tenantKey: TenantKey;
    readonly scope: "tenant" | "data-subject";
    readonly dataSubjectRef?: string;
    readonly suppressionRequiredUntil: Date;
    readonly evidenceHash: string;
  },
): Promise<void> {
  await connection.execute(
    `INSERT INTO tenantdb_control.erasure_tombstones
     (tenant_key, scope, subject_key, suppression_required_until, evidence_hash)
     VALUES ($1::uuid, $2, $3, $4, $5)
     ON CONFLICT (tenant_key, scope, subject_key) DO UPDATE
     SET suppression_required_until = GREATEST(tenantdb_control.erasure_tombstones.suppression_required_until, EXCLUDED.suppression_required_until),
         evidence_hash = EXCLUDED.evidence_hash`,
    [input.tenantKey, input.scope, input.dataSubjectRef ?? "", input.suppressionRequiredUntil, input.evidenceHash],
  );
}

export async function postgresErasureTombstoneExists(
  connection: PostgresLowLevelConnection,
  tenantKey: TenantKey,
): Promise<boolean> {
  const rows = await connection.query<{ present: boolean }>(
    `SELECT EXISTS(SELECT 1 FROM tenantdb_control.erasure_tombstones WHERE tenant_key = $1::uuid AND scope = 'tenant') AS present`,
    [tenantKey],
  );
  return rows[0]?.present === true;
}

export async function assertPostgresRestoreNotSuppressed(connection: PostgresLowLevelConnection, tenantKey: TenantKey): Promise<void> {
  if (await postgresErasureTombstoneExists(connection, tenantKey)) {
    throw postgresError("RESTORE_AFTER_ERASURE", "postgres.restore.suppression", "cataloged artifact belongs to an erased tenant incarnation");
  }
}
