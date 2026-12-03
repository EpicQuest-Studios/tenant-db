import type { PostgresLowLevelConnection } from "./driver.js";
import { quotePostgresIdentifier, quotePostgresQualifiedName } from "./keys.js";
import type { PostgresRoleVerificationReport } from "./types.js";

function sqlLiteral(value: string): string {
  return `'${value.replaceAll("'", "''")}'`;
}

export interface PostgresRolePasswords {
  readonly tenantdbMigrator?: string;
  readonly tenantdbRuntime?: string;
  readonly tenantdbControl?: string;
}

export function postgresRoleMigrationStatements(passwords: PostgresRolePasswords = {}): readonly string[] {
  const statements: string[] = [];
  const role = (name: string, attributes: string, password?: string) => `DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = ${sqlLiteral(name)}) THEN
    CREATE ROLE ${quotePostgresIdentifier(name)} ${attributes}${password === undefined ? "" : ` PASSWORD ${sqlLiteral(password)}`};
  END IF;
END $$;
ALTER ROLE ${quotePostgresIdentifier(name)} WITH ${attributes}${password === undefined ? "" : ` PASSWORD ${sqlLiteral(password)}`}`;
  statements.push(role("tenantdb_owner", "NOLOGIN NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE"));
  statements.push(role("tenantdb_migrator", "LOGIN NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE INHERIT", passwords.tenantdbMigrator));
  statements.push(role("tenantdb_runtime", "LOGIN NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE INHERIT", passwords.tenantdbRuntime));
  statements.push(role("tenantdb_control", "LOGIN NOSUPERUSER BYPASSRLS NOCREATEDB NOCREATEROLE INHERIT", passwords.tenantdbControl));
  statements.push(`GRANT tenantdb_owner TO tenantdb_migrator`);
  statements.push(`REVOKE tenantdb_owner FROM tenantdb_runtime`);
  statements.push(`REVOKE tenantdb_migrator FROM tenantdb_runtime`);
  statements.push(`REVOKE tenantdb_control FROM tenantdb_runtime`);
  return statements;
}

export function postgresControlGrantStatements(): readonly string[] {
  return [
    `GRANT USAGE ON SCHEMA tenantdb_control TO tenantdb_runtime, tenantdb_migrator`,
    `GRANT SELECT ON tenantdb_control.tenant_lifecycle TO tenantdb_runtime, tenantdb_migrator`,
    `GRANT SELECT, INSERT, UPDATE ON tenantdb_control.tenant_schema_state TO tenantdb_migrator`,
    `GRANT SELECT, INSERT, UPDATE ON tenantdb_control.schema_worker_permits TO tenantdb_migrator`,
    `REVOKE INSERT, UPDATE, DELETE ON tenantdb_control.tenant_lifecycle FROM tenantdb_runtime`,
    `REVOKE ALL ON tenantdb_control.tenant_schema_state FROM tenantdb_runtime`,
    `REVOKE ALL ON tenantdb_control.erasure_tombstones FROM tenantdb_runtime`,
    `REVOKE ALL ON tenantdb_control.erasure_checkpoints FROM tenantdb_runtime`,
  ];
}

export async function applyPostgresRoleMigration(connection: PostgresLowLevelConnection, passwords: PostgresRolePasswords = {}): Promise<void> {
  for (const statement of postgresRoleMigrationStatements(passwords)) await connection.execute(statement);
}

export async function applyPostgresControlGrants(connection: PostgresLowLevelConnection): Promise<void> {
  for (const statement of postgresControlGrantStatements()) await connection.execute(statement);
}

export function postgresTenantTableGrantStatements(schemaName: string, tableName: string): readonly string[] {
  const schema = quotePostgresIdentifier(schemaName);
  const table = quotePostgresQualifiedName(schemaName, tableName);
  return [
    `GRANT USAGE ON SCHEMA ${schema} TO tenantdb_runtime, tenantdb_control`,
    `GRANT SELECT, INSERT, UPDATE, DELETE ON ${table} TO tenantdb_runtime`,
    `GRANT SELECT, INSERT, UPDATE, DELETE ON ${table} TO tenantdb_control`,
    `REVOKE TRUNCATE, REFERENCES, TRIGGER ON ${table} FROM tenantdb_runtime`,
  ];
}

export async function applyPostgresTenantTableGrants(connection: PostgresLowLevelConnection, schemaName: string, tableName: string): Promise<void> {
  for (const statement of postgresTenantTableGrantStatements(schemaName, tableName)) await connection.execute(statement);
}

export async function verifyPostgresRoleMatrix(connection: PostgresLowLevelConnection): Promise<PostgresRoleVerificationReport> {
  const roleRows = await connection.query<Record<string, unknown>>(
    `SELECT rolname, rolcanlogin, rolsuper, rolbypassrls FROM pg_roles WHERE rolname IN ('tenantdb_owner','tenantdb_migrator','tenantdb_runtime','tenantdb_control')`,
  );
  const roles: Record<string, { exists: boolean; login: boolean; superuser: boolean; bypassRls: boolean }> = {};
  for (const name of ["tenantdb_owner", "tenantdb_migrator", "tenantdb_runtime", "tenantdb_control"]) {
    const row = roleRows.find((candidate) => candidate.rolname === name);
    roles[name] = {
      exists: row !== undefined,
      login: row?.rolcanlogin === true,
      superuser: row?.rolsuper === true,
      bypassRls: row?.rolbypassrls === true,
    };
  }
  const privilegeRows = await connection.query<Record<string, unknown>>(
    `SELECT
      has_table_privilege('tenantdb_runtime','tenantdb_control.tenant_lifecycle','SELECT') AS runtime_lifecycle_select,
      has_table_privilege('tenantdb_runtime','tenantdb_control.tenant_lifecycle','INSERT') AS runtime_lifecycle_insert,
      has_table_privilege('tenantdb_runtime','tenantdb_control.tenant_lifecycle','UPDATE') AS runtime_lifecycle_update,
      has_table_privilege('tenantdb_runtime','tenantdb_control.tenant_lifecycle','DELETE') AS runtime_lifecycle_delete,
      has_table_privilege('tenantdb_runtime','tenantdb_control.tenant_schema_state','SELECT') AS runtime_state_select,
      has_table_privilege('tenantdb_runtime','tenantdb_control.tenant_schema_state','INSERT') AS runtime_state_insert,
      has_table_privilege('tenantdb_runtime','tenantdb_control.tenant_schema_state','UPDATE') AS runtime_state_update,
      has_table_privilege('tenantdb_runtime','tenantdb_control.tenant_schema_state','DELETE') AS runtime_state_delete,
      pg_has_role('tenantdb_migrator','tenantdb_owner','member') AS migrator_inherits_owner`,
  );
  const p = privilegeRows[0] ?? {};
  const runtimeLifecycle = {
    SELECT: p.runtime_lifecycle_select === true,
    INSERT: p.runtime_lifecycle_insert === true,
    UPDATE: p.runtime_lifecycle_update === true,
    DELETE: p.runtime_lifecycle_delete === true,
  };
  const runtimeState = {
    SELECT: p.runtime_state_select === true,
    INSERT: p.runtime_state_insert === true,
    UPDATE: p.runtime_state_update === true,
    DELETE: p.runtime_state_delete === true,
  };
  const findings: string[] = [];
  if (!roles.tenantdb_owner!.exists || roles.tenantdb_owner!.login || roles.tenantdb_owner!.superuser || roles.tenantdb_owner!.bypassRls) findings.push("owner-role-shape");
  if (!roles.tenantdb_migrator!.exists || !roles.tenantdb_migrator!.login || roles.tenantdb_migrator!.superuser || roles.tenantdb_migrator!.bypassRls) findings.push("migrator-role-shape");
  if (!roles.tenantdb_runtime!.exists || !roles.tenantdb_runtime!.login || roles.tenantdb_runtime!.superuser || roles.tenantdb_runtime!.bypassRls) findings.push("runtime-role-shape");
  if (!roles.tenantdb_control!.exists || !roles.tenantdb_control!.login || roles.tenantdb_control!.superuser || !roles.tenantdb_control!.bypassRls) findings.push("control-role-shape");
  if (!runtimeLifecycle.SELECT || runtimeLifecycle.INSERT || runtimeLifecycle.UPDATE || runtimeLifecycle.DELETE) findings.push("runtime-lifecycle-grants");
  if (runtimeState.SELECT || runtimeState.INSERT || runtimeState.UPDATE || runtimeState.DELETE) findings.push("runtime-schema-state-grants");
  const migratorInheritsOwner = p.migrator_inherits_owner === true;
  if (!migratorInheritsOwner) findings.push("migrator-owner-membership");
  return { valid: findings.length === 0, findings, roles, migratorInheritsOwner, runtimeLifecyclePrivileges: runtimeLifecycle, runtimeSchemaStatePrivileges: runtimeState };
}
