import { createHash } from "node:crypto";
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
  `CREATE SCHEMA IF NOT EXISTS tenantdb_control AUTHORIZATION tenantdb_admin`,
  `ALTER SCHEMA tenantdb_control OWNER TO tenantdb_admin`,
  `ALTER TABLE IF EXISTS tenantdb_control.tenant_identity OWNER TO tenantdb_admin`,
  `ALTER TABLE IF EXISTS tenantdb_control.tenant_lifecycle OWNER TO tenantdb_admin`,
  `ALTER TABLE IF EXISTS tenantdb_control.tenant_schema_state OWNER TO tenantdb_admin`,
  `ALTER TABLE IF EXISTS tenantdb_control.schema_migration_catalog OWNER TO tenantdb_admin`,
  `ALTER TABLE IF EXISTS tenantdb_control.migration_permit OWNER TO tenantdb_admin`,
  `ALTER TABLE IF EXISTS tenantdb_control.erasure_checkpoint OWNER TO tenantdb_admin`,
  `ALTER TABLE IF EXISTS tenantdb_control.erasure_propagation_receipt OWNER TO tenantdb_admin`,
  `ALTER TABLE IF EXISTS tenantdb_control.privacy_tombstone OWNER TO tenantdb_admin`,
  `ALTER TABLE IF EXISTS tenantdb_control.control_audit_event OWNER TO tenantdb_admin`,
  `ALTER TABLE IF EXISTS tenantdb_control.artifact_catalog OWNER TO tenantdb_admin`,
  `ALTER TABLE IF EXISTS tenantdb_control.download_grants OWNER TO tenantdb_admin`,
  `ALTER TABLE IF EXISTS tenantdb_control.lifecycle_operations OWNER TO tenantdb_admin`,
  `CREATE OR REPLACE FUNCTION tenantdb_control.observed_connection_utilization()
   RETURNS TABLE(user_name text, application_name text, state text, connection_count bigint)
   LANGUAGE sql
   SECURITY DEFINER
   STABLE
   SET search_path = tenantdb_control, pg_catalog
   AS $$
     SELECT coalesce(usename,'')::text, coalesce(application_name,'')::text, coalesce(state,'')::text, count(*)::bigint
     FROM pg_catalog.pg_stat_activity
     WHERE backend_type = 'client backend'
     GROUP BY 1,2,3
   $$`,
  `ALTER FUNCTION tenantdb_control.observed_connection_utilization() OWNER TO tenantdb_admin`,
  `REVOKE ALL ON FUNCTION tenantdb_control.observed_connection_utilization() FROM PUBLIC`,
  `GRANT EXECUTE ON FUNCTION tenantdb_control.observed_connection_utilization() TO tenantdb_runtime, tenantdb_control, tenantdb_migrator`,
  `SET ROLE tenantdb_admin`,
  `CREATE TABLE IF NOT EXISTS tenantdb_control.tenant_identity (
    tenant_key uuid PRIMARY KEY, tenant_id text NOT NULL UNIQUE,
    isolation text NOT NULL CHECK (isolation IN ('postgres-query','postgres-schema')),
    idempotency_key text, created_at timestamptz NOT NULL DEFAULT now()
  )`,
  `ALTER TABLE tenantdb_control.tenant_identity ADD COLUMN IF NOT EXISTS idempotency_key text`,
  `CREATE TABLE IF NOT EXISTS tenantdb_control.tenant_lifecycle (
    tenant_key uuid PRIMARY KEY,
    state text NOT NULL CHECK (state IN ('provisioning','active','suspended','archiving','archived','restoring','deleting','deleted','purging','purged','erasing','erased')),
    lifecycle_generation bigint NOT NULL,
    schema_name text CHECK (schema_name IS NULL OR schema_name ~ '^t_[0-9a-f]{32}$'),
    record_version bigint NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE TABLE IF NOT EXISTS tenantdb_control.tenant_schema_state (
    schema_unit_id text PRIMARY KEY,
    scope text NOT NULL CHECK (scope IN ('postgres-query-shared','postgres-schema')),
    schema_name text NOT NULL,
    target_version bigint NOT NULL,
    applied_version bigint,
    minimum_tolerated_version bigint NOT NULL,
    status text NOT NULL CHECK (status IN ('pending','claimed','reconciling','verifying','current','failed-retryable','failed-final','blocked')),
    schema_fingerprint text,
    claimed_by text,
    claim_token uuid,
    claim_expires_at timestamptz,
    lease_renewed_at timestamptz,
    attempts integer NOT NULL DEFAULT 0,
    last_error text,
    updated_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE TABLE IF NOT EXISTS tenantdb_control.schema_migration_catalog (
    schema_unit_id text PRIMARY KEY REFERENCES tenantdb_control.tenant_schema_state(schema_unit_id) ON DELETE CASCADE,
    desired_sql text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
  )`,
  `CREATE TABLE IF NOT EXISTS tenantdb_control.migration_permit (
    permit_id smallint PRIMARY KEY CHECK (permit_id BETWEEN 1 AND 8),
    leased_by text,
    lease_token uuid,
    lease_expires_at timestamptz,
    updated_at timestamptz NOT NULL DEFAULT now()
  )`,
  `INSERT INTO tenantdb_control.migration_permit(permit_id) SELECT generate_series(1,8) ON CONFLICT (permit_id) DO NOTHING`,
  `CREATE TABLE IF NOT EXISTS tenantdb_control.erasure_checkpoint (
    erasure_id uuid NOT NULL,
    tenant_key uuid NOT NULL,
    table_name text NOT NULL,
    scope text NOT NULL CHECK (scope IN ('tenant','data-subject')),
    state text NOT NULL CHECK (state IN ('completed')),
    rows_affected bigint NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (erasure_id, table_name, scope)
  )`,
  `CREATE TABLE IF NOT EXISTS tenantdb_control.privacy_tombstone (
    erasure_id uuid PRIMARY KEY,
    tenant_key uuid,
    data_subject_ref_hash text,
    scope text NOT NULL CHECK (scope IN ('tenant','data-subject')),
    suppression_required_until timestamptz NOT NULL,
    evidence_hash text NOT NULL CHECK (evidence_hash ~ '^[0-9a-f]{64}$'),
    completed_at timestamptz NOT NULL,
    record_version bigint NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS privacy_tombstone_tenant_idx ON tenantdb_control.privacy_tombstone(tenant_key)`,
  `CREATE TABLE IF NOT EXISTS tenantdb_control.control_audit_event (
    event_id text PRIMARY KEY,
    event_type text NOT NULL,
    actor_ref text NOT NULL,
    tenant_key uuid,
    operation_id text,
    artifact_id text,
    outcome text NOT NULL,
    reason text,
    evidence_hash text,
    created_at timestamptz NOT NULL,
    privacy_class text NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS tenantdb_control.artifact_catalog (
    artifact_id text PRIMARY KEY,
    tenant_key uuid,
    purpose text NOT NULL,
    state text NOT NULL CHECK (state IN ('staging','published','available','expired','purge-pending','purged','failed')),
    locator_uri text NOT NULL,
    manifest_sha256 text NOT NULL,
    retention_class text NOT NULL,
    retain_until timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    validated_at timestamptz,
    purged_at timestamptz,
    record_version bigint NOT NULL DEFAULT 1
  )`,
  `CREATE INDEX IF NOT EXISTS artifact_catalog_tenant_idx ON tenantdb_control.artifact_catalog(tenant_key)`,
  `ALTER TABLE tenantdb_control.artifact_catalog ADD COLUMN IF NOT EXISTS purpose text`,
  `ALTER TABLE tenantdb_control.artifact_catalog ADD COLUMN IF NOT EXISTS state text`,
  `ALTER TABLE tenantdb_control.artifact_catalog ADD COLUMN IF NOT EXISTS locator_uri text`,
  `ALTER TABLE tenantdb_control.artifact_catalog ADD COLUMN IF NOT EXISTS retain_until timestamptz`,
  `ALTER TABLE tenantdb_control.artifact_catalog ADD COLUMN IF NOT EXISTS created_at timestamptz`,
  `ALTER TABLE tenantdb_control.artifact_catalog ADD COLUMN IF NOT EXISTS validated_at timestamptz`,
  `ALTER TABLE tenantdb_control.artifact_catalog ADD COLUMN IF NOT EXISTS purged_at timestamptz`,
  `DO $$
  BEGIN
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='tenantdb_control' AND table_name='artifact_catalog' AND column_name='artifact_kind') THEN
      ALTER TABLE tenantdb_control.artifact_catalog
        ALTER COLUMN artifact_kind DROP NOT NULL,
        ALTER COLUMN format_version DROP NOT NULL,
        ALTER COLUMN payload_sha256 DROP NOT NULL,
        ALTER COLUMN encryption_mode DROP NOT NULL,
        ALTER COLUMN produced_by DROP NOT NULL,
        ALTER COLUMN produced_at DROP NOT NULL,
        ALTER COLUMN immutable DROP NOT NULL;
    END IF;
  END $$`,
  `CREATE TABLE IF NOT EXISTS tenantdb_control.erasure_propagation_receipt (
    erasure_id uuid NOT NULL,
    tenant_key uuid NOT NULL,
    copy_class text NOT NULL,
    state text NOT NULL CHECK (state IN ('pending','in-progress','completed','blocked','not-applicable','retention-exception')),
    evidence_ref text NOT NULL,
    receipt_hash text NOT NULL CHECK (receipt_hash ~ '^[0-9a-f]{64}$'),
    retention_exception_expires_at timestamptz,
    verified_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (erasure_id, copy_class)
  )`,
  `ALTER TABLE IF EXISTS tenantdb_control.erasure_propagation_receipt OWNER TO tenantdb_admin`,
  `CREATE TABLE IF NOT EXISTS tenantdb_control.download_grants (
    grant_id text PRIMARY KEY,
    artifact_id text NOT NULL,
    tenant_key uuid NOT NULL,
    state text NOT NULL CHECK (state IN ('active','expired','revoked','exhausted','purged')),
    requester_ref text NOT NULL,
    delivery text NOT NULL CHECK (delivery IN ('application-mediated','signed-url')),
    expires_at timestamptz NOT NULL,
    max_downloads integer,
    download_count integer NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now(),
    last_downloaded_at timestamptz,
    revoked_at timestamptz,
    record_version bigint NOT NULL DEFAULT 1
  )`,
  `CREATE TABLE IF NOT EXISTS tenantdb_control.lifecycle_operations (
    operation_id uuid PRIMARY KEY,
    idempotency_key text NOT NULL,
    tenant_key uuid NOT NULL,
    tenant_id_hash text,
    kind text NOT NULL CHECK (kind IN ('provision','suspend','resume','archive','restore','export','delete','purge','erase')),
    state text NOT NULL CHECK (state IN ('pending','running','blocked','waiting-approval','completed','failed','cancelled')),
    prior_tenant_state text,
    target_tenant_state text,
    checkpoint_json text,
    error_code text,
    actor_ref text NOT NULL,
    reason text NOT NULL,
    approval_ref text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    record_version bigint NOT NULL DEFAULT 1,
    UNIQUE (kind, tenant_key, idempotency_key)
  )`,
  `ALTER TABLE tenantdb_control.lifecycle_operations ADD COLUMN IF NOT EXISTS tenant_id_hash text`,
  `ALTER TABLE tenantdb_control.lifecycle_operations ADD COLUMN IF NOT EXISTS prior_tenant_state text`,
  `ALTER TABLE tenantdb_control.lifecycle_operations ADD COLUMN IF NOT EXISTS error_code text`,
  `ALTER TABLE tenantdb_control.lifecycle_operations ADD COLUMN IF NOT EXISTS approval_ref text`,
  `ALTER TABLE tenantdb_control.lifecycle_operations ADD COLUMN IF NOT EXISTS completed_at timestamptz`,
  `ALTER TABLE tenantdb_control.lifecycle_operations ADD COLUMN IF NOT EXISTS record_version bigint NOT NULL DEFAULT 1`,
  `ALTER TABLE tenantdb_control.lifecycle_operations ALTER COLUMN operation_id TYPE uuid USING operation_id::uuid`,
  `ALTER TABLE tenantdb_control.lifecycle_operations DROP CONSTRAINT IF EXISTS lifecycle_operations_idempotency_key_key`,
  `CREATE UNIQUE INDEX IF NOT EXISTS lifecycle_operations_kind_tenant_key_idempotency_key_idx ON tenantdb_control.lifecycle_operations(kind,tenant_key,idempotency_key)`,
  `RESET ROLE`,
] as const;

export async function createPostgresControlSchema(connection: PostgresLowLevelConnection): Promise<void> {
  for (const statement of POSTGRES_CONTROL_SCHEMA_SQL) {
    await connection.execute(statement);
  }
}

/** Idempotent operator bootstrap shared in behavior with Go: roles first, then
 * admin-owned control schema, then least-privilege grants. Repairing ownership is
 * deliberate so TS/Go bootstrap order does not matter on an existing database. */
export async function bootstrapPostgresControlPlane(
  connection: PostgresLowLevelConnection,
  passwords?: Parameters<typeof import("./roles.js").applyPostgresRoleMigration>[1],
): Promise<void> {
  const { applyPostgresRoleMigration, applyPostgresControlGrants } = await import("./roles.js");
  await applyPostgresRoleMigration(connection, passwords);
  await createPostgresControlSchema(connection);
  await applyPostgresControlGrants(connection);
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
  // Provisioning never silently activates an unverified incarnation.  Even when a
  // caller requests activation, activation is a separate validated transition
  // performed by activatePostgresTenant after reconciliation/RLS/object evidence exists.
  const state: TenantLifecycleState = "provisioning";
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
      await connection.execute(`CREATE SCHEMA ${quotePostgresIdentifier(schemaName)} AUTHORIZATION tenantdb_owner`);
      const { postgresTenantSchemaGovernanceStatements } = await import("./roles.js");
      for (const statement of postgresTenantSchemaGovernanceStatements(schemaName)) await connection.execute(statement);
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
    await connection.execute(
      `INSERT INTO tenantdb_control.lifecycle_operations(operation_id,idempotency_key,tenant_key,kind,state,target_tenant_state,actor_ref,reason)
       VALUES($1::uuid,$2,$3::uuid,'provision','completed',$4,'postgres-control-plane','provision tenant')`,
      [createUuidV7(), `provision:${tenantId}`, tenantKey, state],
    );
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

/** Validate reconciliation/RLS/object-governance evidence and then perform the
 * provisioning→active lifecycle transition in one control transaction.  Active
 * tenants are validated idempotently; tenants in any other non-provisioning
 * state fail closed rather than bypassing the core lifecycle matrix. */
export async function activatePostgresTenant(
  connection: PostgresLowLevelConnection,
  input: {
    readonly tenantKey: TenantKey;
    readonly inventory?: { readonly tables: readonly { readonly table: string; readonly tenantKeyColumn: string; readonly ownership: string; readonly includeInTenantExport: boolean }[] };
    readonly operationId?: string;
    readonly actorRef?: string;
    readonly reason?: string;
  },
): Promise<PostgresTenantLifecycleRow> {
  const op = "postgres.control.activateTenant";
  const tenantKey = parseTenantKey(input.tenantKey);
  await connection.execute("BEGIN");
  try {
    const rows = await connection.query<Record<string, unknown>>(
      `SELECT tenant_key::text, state, lifecycle_generation, schema_name, record_version, updated_at
       FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid FOR UPDATE`,
      [tenantKey],
    );
    const row = rows[0] === undefined ? undefined : lifecycleRow(rows[0]);
    if (row === undefined) throw postgresError("TENANT_NOT_FOUND", op, "tenant lifecycle row was not found");
    const identityRows = await connection.query<{ isolation: string }>(`SELECT isolation FROM tenantdb_control.tenant_identity WHERE tenant_key=$1::uuid`, [tenantKey]);
    const isolation = identityRows[0]?.isolation;
    if (isolation !== "postgres-query" && isolation !== "postgres-schema") throw postgresError("TENANT_NOT_FOUND", op, "tenant identity row is missing or invalid");

    if (isolation === "postgres-schema") {
      const schemaName = row.schemaName;
      if (schemaName === undefined || schemaName !== postgresSchemaNameForTenantKey(tenantKey)) {
        throw postgresError("TENANT_PROVISIONING", op, "schema-mode tenant lifecycle schema name does not match the centrally derived tenant-key projection");
      }
      const stateRows = await connection.query<Record<string, unknown>>(
        `SELECT target_version::text, minimum_tolerated_version::text, applied_version::text, status
         FROM tenantdb_control.tenant_schema_state WHERE schema_unit_id=$1 AND schema_name=$2`,
        [postgresSchemaSchemaUnitId(schemaName), schemaName],
      );
      const schemaState = stateRows[0];
      if (schemaState === undefined || schemaState.status !== "current" || schemaState.applied_version !== schemaState.target_version) {
        throw postgresError("TENANT_PROVISIONING", op, "schema reconciliation has not reached the target current version");
      }
      const { verifyPostgresObjectGovernance } = await import("./roles.js");
      const governance = await verifyPostgresObjectGovernance(connection, { schemaNames: [schemaName] });
      if (!governance.valid) {
        throw postgresError("TENANT_PROVISIONING", op, `tenant object governance is invalid: ${governance.findings.join("; ") || "unknown violation"}`);
      }
      const tables = await connection.query<{ tablename: string }>(`SELECT tablename FROM pg_tables WHERE schemaname=$1 ORDER BY tablename`, [schemaName]);
      const { verifyPostgresRlsPolicy } = await import("./rls.js");
      for (const table of tables) {
        const report = await verifyPostgresRlsPolicy(connection, schemaName, table.tablename);
        if (!report.valid) throw postgresError("TENANT_PROVISIONING", op, `tenant table RLS is invalid for ${schemaName}.${table.tablename}: ${report.findings.join(",")}`);
      }
    } else {
      if (input.inventory === undefined || input.inventory.tables.length === 0) {
        throw postgresError("PRIVACY_INVENTORY_MISSING", op, "query-mode activation requires the tenant data inventory so row-level tenant objects can be validated");
      }
      const { verifyPostgresRlsPolicy } = await import("./rls.js");
      const sharedState = await connection.query<{ status: string }>(`SELECT status FROM tenantdb_control.tenant_schema_state WHERE scope='postgres-query-shared' LIMIT 1`);
      if (sharedState[0] !== undefined && sharedState[0].status !== "current") throw postgresError("TENANT_PROVISIONING", op, "shared postgres-query schema reconciliation is not current");
      for (const table of input.inventory.tables) {
        if (table.ownership === "internal" || !table.includeInTenantExport) continue;
        if (table.tenantKeyColumn.length === 0) throw postgresError("PRIVACY_INVENTORY_MISSING", op, `query-mode table ${table.table} lacks a tenant key column`);
        const parts = table.table.split(".").map((part) => part.replaceAll("\"", ""));
        if (parts.length !== 2 || parts.some((part) => part.length === 0)) throw postgresError("PRIVACY_INVENTORY_MISSING", op, `invalid qualified inventory table ${table.table}`);
        const report = await verifyPostgresRlsPolicy(connection, parts[0]!, parts[1]!);
        if (!report.valid) throw postgresError("TENANT_PROVISIONING", op, `tenant table RLS is invalid for ${table.table}: ${report.findings.join(",")}`);
      }
    }

    if (row.state === "provisioning") {
      assertPostgresLifecycleTransitionAllowed(row.state, "active", op);
      const updated = await connection.query<Record<string, unknown>>(
        `UPDATE tenantdb_control.tenant_lifecycle
         SET state='active', lifecycle_generation=lifecycle_generation+1, record_version=record_version+1, updated_at=now()
         WHERE tenant_key=$1::uuid AND state='provisioning' AND record_version=$2
         RETURNING tenant_key::text, state, lifecycle_generation, schema_name, record_version, updated_at`,
        [tenantKey, row.recordVersion.toString()],
      );
      if (updated[0] === undefined) throw postgresError("LIFECYCLE_OPERATION_CONFLICT", op, "tenant lifecycle changed during activation");
      const operationId = input.operationId ?? createUuidV7();
      await connection.execute(
        `INSERT INTO tenantdb_control.lifecycle_operations(operation_id,idempotency_key,tenant_key,kind,state,prior_tenant_state,target_tenant_state,actor_ref,reason,completed_at)
         VALUES($1::uuid,$2,$3::uuid,'provision','completed','provisioning','active',$4,$5,now())
         ON CONFLICT (kind,tenant_key,idempotency_key) DO NOTHING`,
        [operationId, `activate:${tenantKey}:${operationId}`, tenantKey, input.actorRef ?? "postgres-control-plane", input.reason ?? "activate provisioned tenant"],
      );
      await emitPostgresControlAuditEvent(connection, { eventType: "postgres.lifecycle.activate", actorRef: input.actorRef ?? "postgres-control-plane", outcome: "success", tenantKey, operationId });
      await connection.execute("COMMIT");
      return lifecycleRow(updated[0]);
    }
    if (row.state !== "active") {
      assertPostgresLifecycleTransitionAllowed(row.state, "active", op);
      const resumed = await connection.query<Record<string, unknown>>(
        `UPDATE tenantdb_control.tenant_lifecycle
         SET state='active', record_version=record_version+1, updated_at=now()
         WHERE tenant_key=$1::uuid AND state=$2 AND record_version=$3
         RETURNING tenant_key::text, state, lifecycle_generation, schema_name, record_version, updated_at`,
        [tenantKey, row.state, row.recordVersion.toString()],
      );
      if (resumed[0] === undefined) throw postgresError("LIFECYCLE_OPERATION_CONFLICT", op, "tenant lifecycle changed during activation");
      const operationId = input.operationId ?? createUuidV7();
      await emitPostgresControlAuditEvent(connection, { eventType: "postgres.lifecycle.activate", actorRef: input.actorRef ?? "postgres-control-plane", outcome: "success", tenantKey, operationId });
      await connection.execute("COMMIT");
      return lifecycleRow(resumed[0]);
    }
    await connection.execute("COMMIT");
    return row;
  } catch (error) {
    await connection.execute("ROLLBACK").catch(() => 0n);
    if (error instanceof TenantDbError) throw error;
    throw mapPostgresError(error, op);
  }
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
 * SPEC.md §18.2.3 strict admission. The caller must already have issued BEGIN;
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
    readonly currentState: TenantLifecycleState;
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
  assertPostgresLifecycleTransitionAllowed(input.currentState, input.targetState, op);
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

const LIFECYCLE_TRANSITIONS: Readonly<Record<TenantLifecycleState, readonly TenantLifecycleState[]>> = {
  provisioning: ["active", "restoring", "deleting"],
  active: ["suspended", "archiving", "restoring", "deleting", "erasing"],
  suspended: ["active", "archiving", "restoring", "deleting", "erasing"],
  archiving: ["archived", "active", "suspended"],
  archived: ["archiving", "restoring", "deleting", "erasing", "purging"],
  restoring: ["active", "suspended", "archived"],
  deleting: ["deleted"],
  deleted: ["purging", "restoring", "erasing"],
  purging: ["purged"],
  purged: ["purging", "erasing"],
  erasing: ["erased"],
  erased: [],
};

export function isPostgresLifecycleTransitionAllowed(from: TenantLifecycleState, to: TenantLifecycleState): boolean {
  return LIFECYCLE_TRANSITIONS[from]?.includes(to) === true;
}

export function assertPostgresLifecycleTransitionAllowed(from: TenantLifecycleState | undefined, to: TenantLifecycleState, op: string): void {
  if (from !== undefined && from !== to && !isPostgresLifecycleTransitionAllowed(from, to)) {
    throw postgresError("TENANT_STATE_CONFLICT", op, "tenant lifecycle transition is not allowed by the core state machine");
  }
}

export async function transitionPostgresTenantLifecycle(
  connection: PostgresLowLevelConnection,
  input: Omit<Parameters<typeof quiescePostgresTenant>[1], "currentState"> & { readonly cancelRunaway?: boolean; readonly terminateRunaway?: boolean },
): Promise<PostgresTenantLifecycleRow> {
  const current = await readPostgresTenantLifecycle(connection, input.tenantKey);
  if (current === undefined) throw postgresError("TENANT_NOT_FOUND", input.op ?? "postgres.control.transition", "tenant lifecycle row is absent");
  if (current.state === input.targetState) return current;
  assertPostgresLifecycleTransitionAllowed(current.state, input.targetState, input.op ?? "postgres.control.transition");
  try {
    return await quiescePostgresTenant(connection, { ...input, currentState: current.state });
  } catch (error) {
    if (input.cancelRunaway === true || input.terminateRunaway === true) {
      await cancelTenantLifecycleAdvisoryLockHolders(connection, input.tenantKey, input.terminateRunaway === true);
      return await quiescePostgresTenant(connection, { ...input, currentState: current.state });
    }
    throw error;
  }
}

export async function recordPostgresLifecycleOperation(
  connection: PostgresLowLevelConnection,
  input: {
    readonly operationId?: string; readonly idempotencyKey: string; readonly tenantKey: TenantKey; readonly kind: string;
    readonly state: string; readonly actorRef: string; readonly reason: string; readonly targetTenantState?: TenantLifecycleState; readonly checkpointJson?: string;
  },
): Promise<string> {
  const id = input.operationId ?? createUuidV7();
  await connection.execute(
    `INSERT INTO tenantdb_control.lifecycle_operations(operation_id,idempotency_key,tenant_key,kind,state,target_tenant_state,checkpoint_json,actor_ref,reason)
     VALUES($1::uuid,$2,$3::uuid,$4,$5,$6,$7,$8,$9)
     ON CONFLICT(kind,tenant_key,idempotency_key) DO UPDATE SET updated_at=now()`,
    [id, input.idempotencyKey, input.tenantKey, input.kind, input.state, input.targetTenantState ?? null, input.checkpointJson ?? null, input.actorRef, input.reason],
  );
  return id;
}

export async function emitPostgresControlAuditEvent(
  connection: PostgresLowLevelConnection,
  input: { readonly eventType: string; readonly actorRef: string; readonly outcome: string; readonly tenantKey?: TenantKey; readonly operationId?: string; readonly artifactId?: string; readonly evidenceHash?: string; readonly reason?: string },
): Promise<void> {
  await connection.execute(
    `INSERT INTO tenantdb_control.control_audit_event(event_id,event_type,actor_ref,tenant_key,operation_id,artifact_id,outcome,reason,evidence_hash,created_at,privacy_class)
     VALUES($1,$2,$3,$4::uuid,$5,$6,$7,$8,$9,now(),'pseudonymous') ON CONFLICT(event_id) DO NOTHING`,
    [createUuidV7(), input.eventType, input.actorRef, input.tenantKey ?? null, input.operationId ?? null, input.artifactId ?? null, input.outcome, input.reason ?? null, input.evidenceHash ?? null],
  );
}

export interface PostgresDownloadGrantRow {
  readonly grantId: string; readonly artifactId: string; readonly tenantKey: TenantKey; readonly state: string; readonly expiresAt: Date; readonly downloadCount: number;
}

export async function createPostgresDownloadGrant(connection: PostgresLowLevelConnection, input: {
  readonly artifactId: string; readonly tenantKey: TenantKey; readonly requesterRef: string; readonly delivery?: string; readonly expiresAt: Date; readonly maxDownloads?: number; readonly grantId?: string;
}): Promise<PostgresDownloadGrantRow> {
  const grantId = input.grantId ?? createUuidV7();
  await connection.execute(
    `INSERT INTO tenantdb_control.download_grants(grant_id,artifact_id,tenant_key,state,requester_ref,delivery,expires_at,max_downloads)
     VALUES($1,$2,$3::uuid,'active',$4,$5,$6,$7)`,
    [grantId, input.artifactId, input.tenantKey, input.requesterRef, input.delivery ?? "application-mediated", input.expiresAt, input.maxDownloads ?? null],
  );
  await emitPostgresControlAuditEvent(connection, { eventType: "postgres.download-grant.create", actorRef: input.requesterRef, outcome: "success", tenantKey: input.tenantKey, artifactId: input.artifactId });
  return { grantId, artifactId: input.artifactId, tenantKey: input.tenantKey, state: "active", expiresAt: input.expiresAt, downloadCount: 0 };
}

export async function resolvePostgresDownloadGrant(connection: PostgresLowLevelConnection, grantId: string): Promise<PostgresDownloadGrantRow> {
  const rows = await connection.query<Record<string, unknown>>(`SELECT * FROM tenantdb_control.download_grants WHERE grant_id=$1`, [grantId]);
  const row = rows[0];
  if (row === undefined || row.state === "purged") throw postgresError("EXPORT_NOT_FOUND", "postgres.download-grant.resolve", "download grant does not exist");
  if (row.state === "expired" || (row.expires_at instanceof Date && row.expires_at.getTime() <= Date.now())) {
    await connection.execute(`UPDATE tenantdb_control.download_grants SET state='expired',record_version=record_version+1 WHERE grant_id=$1 AND state='active'`, [grantId]);
    throw postgresError("DOWNLOAD_GRANT_EXPIRED", "postgres.download-grant.resolve", "download grant is expired");
  }
  if (row.state !== "active") throw postgresError("ARTIFACT_ACCESS_DENIED", "postgres.download-grant.resolve", "download grant is not active");
  const count = Number(row.download_count ?? 0);
  const max = row.max_downloads === null || row.max_downloads === undefined ? undefined : Number(row.max_downloads);
  if (max !== undefined && count >= max) {
    await connection.execute(`UPDATE tenantdb_control.download_grants SET state='exhausted',record_version=record_version+1 WHERE grant_id=$1`, [grantId]);
    throw postgresError("ARTIFACT_ACCESS_DENIED", "postgres.download-grant.resolve", "download grant is exhausted");
  }
  await connection.execute(`UPDATE tenantdb_control.download_grants SET download_count=download_count+1,last_downloaded_at=now(),record_version=record_version+1 WHERE grant_id=$1`, [grantId]);
  await emitPostgresControlAuditEvent(connection, { eventType: "postgres.download-grant.download", actorRef: String(row.requester_ref), outcome: "success", tenantKey: parseTenantKey(row.tenant_key), artifactId: String(row.artifact_id) });
  return { grantId, artifactId: String(row.artifact_id), tenantKey: parseTenantKey(row.tenant_key), state: "active", expiresAt: row.expires_at as Date, downloadCount: count + 1 };
}

export async function revokePostgresDownloadGrant(connection: PostgresLowLevelConnection, grantId: string, actorRef: string): Promise<void> {
  await connection.execute(`UPDATE tenantdb_control.download_grants SET state='revoked',revoked_at=now(),record_version=record_version+1 WHERE grant_id=$1 AND state='active'`, [grantId]);
  await emitPostgresControlAuditEvent(connection, { eventType: "postgres.download-grant.revoke", actorRef, outcome: "success" });
}

export async function purgePostgresDownloadGrant(connection: PostgresLowLevelConnection, grantId: string, actorRef: string): Promise<void> {
  await connection.execute(`UPDATE tenantdb_control.download_grants SET state='purged',record_version=record_version+1 WHERE grant_id=$1 AND state IN ('expired','revoked','exhausted')`, [grantId]);
  await emitPostgresControlAuditEvent(connection, { eventType: "postgres.download-grant.purge", actorRef, outcome: "success" });
}

export async function registerPostgresErasureTombstone(
  connection: PostgresLowLevelConnection,
  input: {
    readonly tenantKey: TenantKey;
    readonly scope: "tenant" | "data-subject";
    readonly dataSubjectRef?: string;
    readonly suppressionRequiredUntil: Date;
    readonly evidenceHash: string;
    readonly erasureId?: string;
  },
): Promise<void> {
  await connection.execute(
    `INSERT INTO tenantdb_control.privacy_tombstone
     (erasure_id, tenant_key, scope, data_subject_ref_hash, suppression_required_until, evidence_hash, completed_at, record_version)
     VALUES ($6::uuid, $1::uuid, $2, NULLIF($3, ''), $4, $5, now(), 1)
     ON CONFLICT (erasure_id) DO UPDATE
     SET suppression_required_until = GREATEST(tenantdb_control.privacy_tombstone.suppression_required_until, EXCLUDED.suppression_required_until),
         evidence_hash = EXCLUDED.evidence_hash`,
    [input.tenantKey, input.scope, input.dataSubjectRef === undefined ? "" : createHash("sha256").update(input.dataSubjectRef, "utf8").digest("hex"), input.suppressionRequiredUntil, input.evidenceHash, input.erasureId ?? createUuidV7()],
  );
}

export async function postgresErasureTombstoneExists(
  connection: PostgresLowLevelConnection,
  tenantKey: TenantKey,
): Promise<boolean> {
  const rows = await connection.query<{ present: boolean }>(
    `SELECT EXISTS(SELECT 1 FROM tenantdb_control.privacy_tombstone WHERE tenant_key = $1::uuid AND scope = 'tenant' AND suppression_required_until > now()) AS present`,
    [tenantKey],
  );
  return rows[0]?.present === true;
}

export async function assertPostgresRestoreNotSuppressed(connection: PostgresLowLevelConnection, tenantKey: TenantKey): Promise<void> {
  if (await postgresErasureTombstoneExists(connection, tenantKey)) {
    throw postgresError("RESTORE_AFTER_ERASURE", "postgres.restore.suppression", "cataloged artifact belongs to an erased tenant incarnation");
  }
}
