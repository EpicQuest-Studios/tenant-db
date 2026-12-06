import type { PostgresLowLevelConnection } from "./driver.js";
import { mapPostgresError } from "./errors.js";
import { quotePostgresIdentifier, quotePostgresQualifiedName } from "./keys.js";
import type { PostgresObjectGovernanceReport, PostgresRoleVerificationReport } from "./types.js";

const lit = (value: string) => `'${value.replaceAll("'", "''")}'`;
export const POSTGRES_CANONICAL_ROLES = ["tenantdb_admin", "tenantdb_owner", "tenantdb_migrator", "tenantdb_runtime", "tenantdb_control", "tenantdb_auditor"] as const;

export interface PostgresRolePasswords {
  readonly tenantdbMigrator?: string;
  readonly tenantdbRuntime?: string;
  readonly tenantdbControl?: string;
  readonly tenantdbAuditor?: string;
}

export function postgresRoleMigrationStatements(passwords: PostgresRolePasswords = {}): readonly string[] {
  const role = (name: string, attrs: string, password?: string) => `DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = ${lit(name)}) THEN
    CREATE ROLE ${quotePostgresIdentifier(name)} ${attrs}${password === undefined ? "" : ` PASSWORD ${lit(password)}`};
  END IF;
END $$;
ALTER ROLE ${quotePostgresIdentifier(name)} WITH ${attrs}${password === undefined ? "" : ` PASSWORD ${lit(password)}`}`;
  return [
    role("tenantdb_admin", "NOLOGIN NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE NOREPLICATION"),
    role("tenantdb_owner", "NOLOGIN NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE NOREPLICATION"),
    role("tenantdb_migrator", "LOGIN NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE NOREPLICATION INHERIT", passwords.tenantdbMigrator),
    role("tenantdb_runtime", "LOGIN NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE NOREPLICATION INHERIT", passwords.tenantdbRuntime),
    role("tenantdb_control", "LOGIN NOSUPERUSER BYPASSRLS NOCREATEDB NOCREATEROLE NOREPLICATION INHERIT", passwords.tenantdbControl),
    role("tenantdb_auditor", "LOGIN NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE NOREPLICATION INHERIT", passwords.tenantdbAuditor),
    `GRANT tenantdb_owner TO tenantdb_migrator`,
    `GRANT pg_signal_backend TO tenantdb_control`,
    `GRANT pg_read_all_stats TO tenantdb_admin`,
    `REVOKE tenantdb_owner FROM tenantdb_runtime`,
    `REVOKE tenantdb_migrator FROM tenantdb_runtime`,
    `REVOKE tenantdb_control FROM tenantdb_runtime`,
    `REVOKE tenantdb_admin FROM tenantdb_runtime`,
    `REVOKE tenantdb_runtime FROM tenantdb_control`,
    `REVOKE tenantdb_runtime FROM tenantdb_migrator`,
  ];
}

export function postgresControlGrantStatements(): readonly string[] {
  return [
    `GRANT USAGE ON SCHEMA tenantdb_control TO tenantdb_runtime, tenantdb_migrator, tenantdb_control, tenantdb_auditor`,
    `REVOKE ALL ON ALL TABLES IN SCHEMA tenantdb_control FROM tenantdb_runtime`,
    `REVOKE ALL ON ALL TABLES IN SCHEMA tenantdb_control FROM tenantdb_migrator`,
    `GRANT SELECT ON tenantdb_control.tenant_lifecycle TO tenantdb_runtime, tenantdb_migrator`,
    `GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA tenantdb_control TO tenantdb_control`,
    `GRANT SELECT ON ALL TABLES IN SCHEMA tenantdb_control TO tenantdb_auditor`,
    `GRANT SELECT, INSERT, UPDATE ON tenantdb_control.tenant_schema_state TO tenantdb_migrator`,
    `GRANT SELECT, INSERT, UPDATE ON tenantdb_control.schema_migration_catalog TO tenantdb_migrator`,
    `GRANT SELECT, UPDATE ON tenantdb_control.migration_permit TO tenantdb_migrator`,
    `ALTER DEFAULT PRIVILEGES FOR ROLE tenantdb_admin IN SCHEMA tenantdb_control GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO tenantdb_control`,
    `ALTER DEFAULT PRIVILEGES FOR ROLE tenantdb_admin IN SCHEMA tenantdb_control GRANT SELECT ON TABLES TO tenantdb_auditor`,
  ];
}

export async function applyPostgresRoleMigration(connection: PostgresLowLevelConnection, passwords: PostgresRolePasswords = {}): Promise<void> {
  const op = "postgres.roles.apply";
  try {
    for (const statement of postgresRoleMigrationStatements(passwords)) await connection.execute(statement);
    const rows = await connection.query<{ current_database: string }>(`SELECT current_database()`);
    const database = rows[0]?.current_database;
    if (database) await connection.execute(`GRANT CREATE ON DATABASE ${quotePostgresIdentifier(database)} TO tenantdb_migrator, tenantdb_owner, tenantdb_control`);
    await connection.execute(`GRANT CREATE, USAGE ON SCHEMA public TO tenantdb_owner`);
    await connection.execute(`GRANT USAGE ON SCHEMA public TO tenantdb_runtime, tenantdb_control`);
  } catch (error) { throw mapPostgresError(error, op); }
}

export async function applyPostgresControlGrants(connection: PostgresLowLevelConnection): Promise<void> {
  const op = "postgres.control.grants";
  try { for (const statement of postgresControlGrantStatements()) await connection.execute(statement); }
  catch (error) { throw mapPostgresError(error, op); }
}

export function postgresTenantTableGrantStatements(schemaName: string, tableName: string): readonly string[] {
  const schema = quotePostgresIdentifier(schemaName);
  const table = quotePostgresQualifiedName(schemaName, tableName);
  return [
    `GRANT USAGE ON SCHEMA ${schema} TO tenantdb_runtime, tenantdb_control`,
    `GRANT SELECT, INSERT, UPDATE, DELETE ON ${table} TO tenantdb_runtime`,
    `GRANT SELECT, INSERT, UPDATE, DELETE ON ${table} TO tenantdb_control`,
    `REVOKE TRUNCATE, REFERENCES, TRIGGER ON ${table} FROM tenantdb_runtime`,
    `REVOKE TRUNCATE ON ${table} FROM tenantdb_control`,
  ];
}

export function postgresTenantSequenceGrantStatements(schemaName: string, sequenceName: string): readonly string[] {
  const schema = quotePostgresIdentifier(schemaName);
  const sequence = quotePostgresQualifiedName(schemaName, sequenceName);
  return [
    `REVOKE ALL ON SEQUENCE ${sequence} FROM PUBLIC`,
    `GRANT USAGE, SELECT ON SEQUENCE ${sequence} TO tenantdb_runtime`,
    `GRANT USAGE, SELECT, UPDATE ON SEQUENCE ${sequence} TO tenantdb_control`,
  ];
}

export function postgresTenantSchemaGovernanceStatements(schemaName: string): readonly string[] {
  const schema = quotePostgresIdentifier(schemaName);
  return [
    `GRANT USAGE ON SCHEMA ${schema} TO tenantdb_runtime, tenantdb_control, tenantdb_migrator`,
    `ALTER DEFAULT PRIVILEGES FOR ROLE tenantdb_owner IN SCHEMA ${schema} GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO tenantdb_runtime`,
    `ALTER DEFAULT PRIVILEGES FOR ROLE tenantdb_owner IN SCHEMA ${schema} GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO tenantdb_control`,
    `ALTER DEFAULT PRIVILEGES FOR ROLE tenantdb_owner IN SCHEMA ${schema} GRANT USAGE, SELECT ON SEQUENCES TO tenantdb_runtime`,
    `ALTER DEFAULT PRIVILEGES FOR ROLE tenantdb_owner IN SCHEMA ${schema} GRANT USAGE, SELECT, UPDATE ON SEQUENCES TO tenantdb_control`,
  ];
}

export async function applyPostgresTenantTableGrants(connection: PostgresLowLevelConnection, schemaName: string, tableName: string): Promise<void> {
  for (const statement of postgresTenantTableGrantStatements(schemaName, tableName)) await connection.execute(statement);
}

export async function verifyPostgresRoleMatrix(connection: PostgresLowLevelConnection): Promise<PostgresRoleVerificationReport> {
  const op = "postgres.roles.verify";
  try {
    const roleRows = await connection.query<Record<string, unknown>>(`SELECT rolname, rolcanlogin, rolsuper, rolbypassrls FROM pg_roles WHERE rolname = ANY($1::text[])`, [[...POSTGRES_CANONICAL_ROLES]]);
    const roles: Record<string, { exists: boolean; login: boolean; superuser: boolean; bypassRls: boolean }> = {};
    for (const name of POSTGRES_CANONICAL_ROLES) {
      const row = roleRows.find((candidate) => candidate.rolname === name);
      roles[name] = { exists: row !== undefined, login: row?.rolcanlogin === true, superuser: row?.rolsuper === true, bypassRls: row?.rolbypassrls === true };
    }
    const p = (await connection.query<Record<string, unknown>>(`SELECT
      has_schema_privilege('tenantdb_runtime','tenantdb_control','USAGE') AS runtime_schema_usage,
      has_schema_privilege('tenantdb_control','tenantdb_control','USAGE') AS control_schema_usage,
      has_table_privilege('tenantdb_runtime','tenantdb_control.tenant_lifecycle','SELECT') AS rls,
      has_table_privilege('tenantdb_runtime','tenantdb_control.tenant_lifecycle','INSERT') AS rli,
      has_table_privilege('tenantdb_runtime','tenantdb_control.tenant_lifecycle','UPDATE') AS rlu,
      has_table_privilege('tenantdb_runtime','tenantdb_control.tenant_lifecycle','DELETE') AS rld,
      has_table_privilege('tenantdb_runtime','tenantdb_control.tenant_schema_state','SELECT') AS rss,
      has_table_privilege('tenantdb_runtime','tenantdb_control.tenant_schema_state','INSERT') AS rsi,
      has_table_privilege('tenantdb_runtime','tenantdb_control.tenant_schema_state','UPDATE') AS rsu,
      has_table_privilege('tenantdb_runtime','tenantdb_control.tenant_schema_state','DELETE') AS rsd,
      has_table_privilege('tenantdb_control','tenantdb_control.tenant_lifecycle','SELECT') AS cls,
      has_table_privilege('tenantdb_control','tenantdb_control.tenant_lifecycle','INSERT') AS cli,
      has_table_privilege('tenantdb_control','tenantdb_control.tenant_lifecycle','UPDATE') AS clu,
      has_table_privilege('tenantdb_control','tenantdb_control.tenant_lifecycle','DELETE') AS cld,
      has_table_privilege('tenantdb_migrator','tenantdb_control.tenant_schema_state','SELECT') AS mss,
      has_table_privilege('tenantdb_migrator','tenantdb_control.tenant_schema_state','INSERT') AS msi,
      has_table_privilege('tenantdb_migrator','tenantdb_control.tenant_schema_state','UPDATE') AS msu,
      pg_has_role('tenantdb_migrator','tenantdb_owner','member') AS migrator_inherits_owner,
      pg_has_role('tenantdb_runtime','tenantdb_control','member') AS rc,
      pg_has_role('tenantdb_runtime','tenantdb_owner','member') AS ro,
      pg_has_role('tenantdb_runtime','tenantdb_migrator','member') AS rm,
      pg_has_role('tenantdb_runtime','tenantdb_admin','member') AS ra`))[0] ?? {};
    const runtimeLifecycle = { SELECT: p.rls === true, INSERT: p.rli === true, UPDATE: p.rlu === true, DELETE: p.rld === true };
    const runtimeState = { SELECT: p.rss === true, INSERT: p.rsi === true, UPDATE: p.rsu === true, DELETE: p.rsd === true };
    const findings: string[] = [];
    const expect = (name: string, login: boolean, bypass: boolean) => {
      const r = roles[name]!;
      if (!r.exists || r.login !== login || r.superuser || r.bypassRls !== bypass) findings.push(`${name}-role-shape`);
    };
    expect("tenantdb_admin", false, false); expect("tenantdb_owner", false, false); expect("tenantdb_migrator", true, false);
    expect("tenantdb_runtime", true, false); expect("tenantdb_control", true, true); expect("tenantdb_auditor", true, false);
    if (p.runtime_schema_usage !== true || p.control_schema_usage !== true) findings.push("control-schema-usage");
    if (!runtimeLifecycle.SELECT || runtimeLifecycle.INSERT || runtimeLifecycle.UPDATE || runtimeLifecycle.DELETE) findings.push("runtime-lifecycle-grants");
    if (runtimeState.SELECT || runtimeState.INSERT || runtimeState.UPDATE || runtimeState.DELETE) findings.push("runtime-schema-state-grants");
    if (p.cls !== true || p.cli !== true || p.clu !== true || p.cld !== true) findings.push("control-lifecycle-grants");
    if (p.mss !== true || p.msi !== true || p.msu !== true) findings.push("migrator-schema-state-grants");
    const migratorInheritsOwner = p.migrator_inherits_owner === true;
    if (!migratorInheritsOwner) findings.push("migrator-owner-membership");
    if (p.rc === true || p.ro === true || p.rm === true || p.ra === true) findings.push("runtime-forbidden-membership");
    return { valid: findings.length === 0, findings, roles, migratorInheritsOwner, runtimeLifecyclePrivileges: runtimeLifecycle, runtimeSchemaStatePrivileges: runtimeState };
  } catch (error) { throw mapPostgresError(error, op); }
}

const TENANTDB_CONTROL_SCHEMA = "tenantdb_control";
const REVIEWED_CONNECTION_UTILIZATION_FUNCTION = "tenantdb_control.observed_connection_utilization()";

function governanceFunctionName(row: Record<string, unknown>): string {
  return `${String(row.schema_name)}.${String(row.function_name)}(${String(row.args ?? "")})`;
}

function normalizedSearchPathConfig(value: unknown): string | undefined {
  if (typeof value !== "string") return undefined;
  for (const entry of value.split("\n")) {
    const trimmed = entry.trim();
    if (!trimmed.startsWith("search_path=")) continue;
    return trimmed.slice("search_path=".length).split(",").map((part) => part.trim()).filter((part) => part.length !== 0).join(",");
  }
  return undefined;
}

function expectCanonicalConnectionUtilizationFunction(row: Record<string, unknown>, name: string, findings: string[]): void {
  if (row.owner !== "tenantdb_admin") findings.push(`security-definer-owner:${name}:${String(row.owner)}`);
  if (row.security_definer !== true) findings.push(`security-definer-not-definer:${name}`);
  const searchPath = normalizedSearchPathConfig(row.config);
  if (searchPath !== "tenantdb_control,pg_catalog") findings.push(`security-definer-search-path:${name}:${searchPath ?? "absent"}`);
  if (row.language !== "sql" || row.volatility !== "s") findings.push(`security-definer-shape:${name}:${String(row.language)}:${String(row.volatility)}`);
  if (row.runtime_execute !== true || row.control_execute !== true || row.migrator_execute !== true || row.auditor_execute === true || row.public_execute === true) {
    findings.push(`security-definer-grants:${name}`);
  }
}

export async function verifyPostgresObjectGovernance(
  connection: PostgresLowLevelConnection,
  input: { readonly schemaNames?: readonly string[]; readonly securityDefinerAllowlist?: readonly string[] } = {},
): Promise<PostgresObjectGovernanceReport> {
  const schemas = [...(input.schemaNames ?? [])];
  const rows = await connection.query<Record<string, unknown>>(
    `SELECT n.nspname AS schema_name,c.relname AS object_name,pg_get_userbyid(c.relowner) AS owner,
       has_table_privilege('tenantdb_runtime',c.oid,'TRUNCATE') AS runtime_truncate,
       has_table_privilege('tenantdb_control',c.oid,'TRUNCATE') AS control_truncate
     FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
     WHERE c.relkind IN ('r','p') AND n.nspname NOT IN ('pg_catalog','information_schema')
       AND (n.nspname='tenantdb_control' OR cardinality($1::text[])=0 OR n.nspname=ANY($1::text[]))`, [schemas]);
  const functions = await connection.query<Record<string, unknown>>(
    `SELECT n.nspname AS schema_name,p.proname AS function_name,pg_get_function_identity_arguments(p.oid) AS args,
       pg_get_userbyid(p.proowner) AS owner,p.prosecdef AS security_definer,array_to_string(p.proconfig,E'\n') AS config,
       l.lanname AS language,p.provolatile::text AS volatility,
       has_function_privilege('tenantdb_runtime',p.oid,'EXECUTE') AS runtime_execute,
       has_function_privilege('tenantdb_control',p.oid,'EXECUTE') AS control_execute,
       has_function_privilege('tenantdb_migrator',p.oid,'EXECUTE') AS migrator_execute,
       has_function_privilege('tenantdb_auditor',p.oid,'EXECUTE') AS auditor_execute,
       (p.proacl IS NULL OR EXISTS(SELECT 1 FROM aclexplode(p.proacl) acl WHERE acl.grantee=0 AND acl.privilege_type='EXECUTE')) AS public_execute
     FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace JOIN pg_language l ON l.oid=p.prolang
     WHERE p.prosecdef AND n.nspname NOT IN ('pg_catalog','information_schema')`);
  const defaults = await connection.query<{ present: boolean }>(
    `SELECT EXISTS(SELECT 1 FROM pg_default_acl d JOIN pg_roles r ON r.oid=d.defaclrole JOIN pg_namespace n ON n.oid=d.defaclnamespace
      WHERE r.rolname='tenantdb_owner' AND (cardinality($1::text[])=0 OR n.nspname=ANY($1::text[]))) AS present`, [schemas]);
  const findings: string[] = [];
  const ownerViolations: string[] = [];
  for (const row of rows) {
    const schemaName = String(row.schema_name);
    const object = `${schemaName}.${String(row.object_name)}`;
    const expectedOwner = schemaName === TENANTDB_CONTROL_SCHEMA ? "tenantdb_admin" : "tenantdb_owner";
    if (row.owner !== expectedOwner) { ownerViolations.push(object); findings.push(`owner:${object}:${String(row.owner)}`); }
    if (row.runtime_truncate === true) findings.push(`runtime-truncate:${object}`);
    if (row.control_truncate === true) findings.push(`control-truncate:${object}`);
  }
  const allow = new Set(input.securityDefinerAllowlist ?? []);
  allow.add(REVIEWED_CONNECTION_UTILIZATION_FUNCTION);
  const securityDefinerFunctions = functions.map(governanceFunctionName);
  let canonicalUtilizationSeen = false;
  for (const row of functions) {
    const name = governanceFunctionName(row);
    if (name === REVIEWED_CONNECTION_UTILIZATION_FUNCTION) {
      canonicalUtilizationSeen = true;
      expectCanonicalConnectionUtilizationFunction(row, name, findings);
    } else if (!allow.has(name)) {
      findings.push(`security-definer:${name}`);
    }
  }
  if (!canonicalUtilizationSeen) findings.push(`security-definer-missing:${REVIEWED_CONNECTION_UTILIZATION_FUNCTION}`);
  const sequences = await connection.query<Record<string, unknown>>(
    `SELECT n.nspname AS schema_name,c.relname AS object_name,pg_get_userbyid(c.relowner) AS owner,
       has_sequence_privilege('tenantdb_runtime',c.oid,'USAGE') AS runtime_usage,
       has_sequence_privilege('tenantdb_control',c.oid,'USAGE') AS control_usage,
       has_sequence_privilege('tenantdb_control',c.oid,'UPDATE') AS control_update
     FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
     WHERE c.relkind='S' AND n.nspname NOT IN ('pg_catalog','information_schema')
       AND (n.nspname='tenantdb_control' OR cardinality($1::text[])=0 OR n.nspname=ANY($1::text[]))`, [schemas]);
  for (const row of sequences) {
    const schemaName = String(row.schema_name);
    const object = `${schemaName}.${String(row.object_name)}`;
    const expectedOwner = schemaName === TENANTDB_CONTROL_SCHEMA ? "tenantdb_admin" : "tenantdb_owner";
    if (row.owner !== expectedOwner) { ownerViolations.push(object); findings.push(`sequence-owner:${object}:${String(row.owner)}`); }
    if (schemaName !== TENANTDB_CONTROL_SCHEMA) {
      if (row.runtime_usage !== true) findings.push(`runtime-sequence-usage-missing:${object}`);
      if (row.control_usage !== true || row.control_update !== true) findings.push(`control-sequence-privileges-missing:${object}`);
    }
  }
  const executable = await connection.query<Record<string, unknown>>(
    `SELECT n.nspname AS schema_name,p.proname AS function_name,pg_get_function_identity_arguments(p.oid) AS args,
       has_function_privilege('tenantdb_runtime',p.oid,'EXECUTE') AS runtime_execute
     FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
     WHERE n.nspname NOT IN ('pg_catalog','information_schema')
       AND (n.nspname='tenantdb_control' OR cardinality($1::text[])=0 OR n.nspname=ANY($1::text[]))`, [schemas]);
  for (const row of executable) {
    const name = governanceFunctionName(row);
    if (row.runtime_execute === true && !allow.has(name)) findings.push(`runtime-function-execute-unapproved:${name}`);
  }
  const extensionRows = await connection.query<Record<string, unknown>>(
    `SELECT e.extname,e.extversion,n.nspname AS schema_name,pg_get_userbyid(e.extowner) AS owner
     FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace WHERE e.extname<>'plpgsql' ORDER BY e.extname`);
  const extensionViolations: string[] = [];
  for (const row of extensionRows) {
    const label = `${String(row.extname)}@${String(row.schema_name)}:${String(row.extversion)}`;
    const inTenantSchema = String(row.schema_name).match(/^t_[0-9a-f]{32}$/) !== null || schemas.includes(String(row.schema_name));
    if (inTenantSchema) {
      extensionViolations.push(label);
      findings.push(`extension-inside-tenant-schema:${label}`);
    }
    if (["tenantdb_runtime","tenantdb_owner","tenantdb_control","tenantdb_migrator"].includes(String(row.owner))) {
      extensionViolations.push(label);
      findings.push(`extension-owner:${label}:${String(row.owner)}`);
    }
  }
  const sharedRows = await connection.query<Record<string, unknown>>(
    `SELECT 'type' AS kind,n.nspname AS schema_name,t.typname AS object_name,pg_get_userbyid(t.typowner) AS owner
     FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace
     WHERE n.nspname='public' AND t.typtype IN ('e','c','d') AND NOT EXISTS(SELECT 1 FROM pg_class c WHERE c.reltype=t.oid)
     UNION ALL
     SELECT 'function',n.nspname,p.proname,pg_get_userbyid(p.proowner) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='public' AND p.prokind IN ('f','p')
     UNION ALL
     SELECT 'sequence',n.nspname,c.relname,pg_get_userbyid(c.relowner) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relkind='S'`);
  const sharedObjectViolations: string[] = [];
  for (const row of sharedRows) {
    const label = `${String(row.kind)}:${String(row.schema_name)}.${String(row.object_name)}`;
    if (String(row.owner) === "tenantdb_runtime") {
      sharedObjectViolations.push(label);
      findings.push(`shared-object-runtime-owner:${label}`);
    }
    if (String(row.owner) === "tenantdb_control") {
      sharedObjectViolations.push(label);
      findings.push(`shared-object-control-owner:${label}`);
    }
  }
  const defaultPrivilegesPresent = defaults[0]?.present === true;
  if (!defaultPrivilegesPresent) findings.push("tenant-owner-default-privileges-missing");
  return { valid: findings.length === 0, findings, objectsChecked: rows.length, ownerViolations, securityDefinerFunctions, defaultPrivilegesPresent, extensionViolations, sharedObjectViolations, sharedObjectsChecked: extensionRows.length + sharedRows.length };
}
