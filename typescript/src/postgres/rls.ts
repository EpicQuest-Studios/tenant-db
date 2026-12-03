import { mapPostgresError } from "./errors.js";
import type { PostgresLowLevelConnection } from "./driver.js";
import { postgresError, quotePostgresIdentifier, quotePostgresQualifiedName } from "./keys.js";
import type { PostgresRlsVerificationReport } from "./types.js";

export const POSTGRES_TENANT_ISOLATION_POLICY = "tenant_isolation";
export const POSTGRES_TENANT_RLS_EXPRESSION = "tenant_id = nullif(current_setting('tenantdb.tenant_key', true), '')::uuid";

export function postgresCanonicalTenantIndexSql(schemaName: string, tableName: string, indexName?: string): string {
  const name = indexName ?? `${tableName}_tenant_id_idx`;
  return `CREATE INDEX IF NOT EXISTS ${quotePostgresIdentifier(name)} ON ${quotePostgresQualifiedName(schemaName, tableName)} (tenant_id)`;
}

export function postgresRlsPolicyStatements(schemaName: string, tableName: string): readonly string[] {
  const table = quotePostgresQualifiedName(schemaName, tableName);
  return [
    `ALTER TABLE ${table} ENABLE ROW LEVEL SECURITY`,
    `ALTER TABLE ${table} FORCE ROW LEVEL SECURITY`,
    `DROP POLICY IF EXISTS ${POSTGRES_TENANT_ISOLATION_POLICY} ON ${table}`,
    `CREATE POLICY ${POSTGRES_TENANT_ISOLATION_POLICY} ON ${table}
      FOR ALL TO tenantdb_runtime
      USING (${POSTGRES_TENANT_RLS_EXPRESSION})
      WITH CHECK (${POSTGRES_TENANT_RLS_EXPRESSION})`,
  ];
}

export async function applyPostgresRlsPolicy(connection: PostgresLowLevelConnection, schemaName: string, tableName: string): Promise<void> {
  for (const statement of postgresRlsPolicyStatements(schemaName, tableName)) await connection.execute(statement);
}

function compactSqlExpression(expression: string): string {
  return expression.toLowerCase().replace(/\s+/g, "").replace(/'::text/g, "'").replace(/\('tenantdb\.tenant_key'::text,/g, "('tenantdb.tenant_key',");
}

/** Compare pg_get_expr output semantically enough for the one canonical policy shape.
 * PostgreSQL normalizes whitespace, outer parentheses, casts, and optional table
 * qualification; all of those equivalent renderings are accepted, while changed
 * constants/functions/columns/operators are not. */
export function isCanonicalPostgresTenantRlsExpression(expression: string, tenantKeyColumn = "tenant_id"): boolean {
  const compact = compactSqlExpression(expression);
  const column = tenantKeyColumn.toLowerCase().replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const pattern = new RegExp(`^\\(*(?:[a-z_][a-z0-9_]*\\.)?${column}=\\(*nullif\\(current_setting\\('tenantdb\\.tenant_key'(?:'::text)?,true\\),''\\)\\)*::uuid\\)*$`);
  return pattern.test(compact);
}


export async function verifyPostgresRlsPolicy(
  connection: PostgresLowLevelConnection,
  schemaName: string,
  tableName: string,
  tenantKeyColumn = "tenant_id",
  throwOnInvalid = false,
): Promise<PostgresRlsVerificationReport> {
  const op = "postgres.rls.verify";
  let tableRows: readonly Record<string, unknown>[];
  let policyRows: readonly Record<string, unknown>[];
  try {
    tableRows = await connection.query<Record<string, unknown>>(
      `SELECT c.oid, c.relrowsecurity, c.relforcerowsecurity,
              EXISTS(
                SELECT 1 FROM pg_index i
                JOIN pg_attribute ca ON ca.attrelid = c.oid AND ca.attnum = ANY(i.indkey::int2[])
                WHERE i.indrelid = c.oid AND ca.attname = $3
              ) AS tenant_key_index_present
       FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
       WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r','p')`,
      [schemaName, tableName, tenantKeyColumn],
    );
    policyRows = tableRows.length === 0 ? [] : await connection.query<Record<string, unknown>>(
      `SELECT p.polname, p.polcmd, p.polpermissive,
              coalesce((SELECT array_agg(coalesce(r.rolname, p.oid::text)) FROM unnest(p.polroles) AS x(oid) LEFT JOIN pg_roles r ON r.oid=x.oid), '{}'::text[]) AS role_names,
              ('tenantdb_runtime'::regrole::oid = ANY(p.polroles)) AS policy_for_runtime,
              (0::oid = ANY(p.polroles)) AS policy_for_public,
              pg_get_expr(p.polqual, p.polrelid) AS using_expression,
              pg_get_expr(p.polwithcheck, p.polrelid) AS check_expression
       FROM pg_policy p WHERE p.polrelid = $1::oid ORDER BY p.polname`,
      [String(tableRows[0]!.oid)],
    );
  } catch (error) {
    throw mapPostgresError(error, op);
  }

  const row = tableRows[0];
  const canonical = policyRows.find((policy) => policy.polname === POSTGRES_TENANT_ISOLATION_POLICY);
  const usingExpression = canonical?.using_expression == null ? "" : String(canonical.using_expression);
  const checkExpression = canonical?.check_expression == null ? "" : String(canonical.check_expression);
  const findings: string[] = [];
  const usingValid = usingExpression.length !== 0 && isCanonicalPostgresTenantRlsExpression(usingExpression, tenantKeyColumn);
  const checkValid = checkExpression.length !== 0 && isCanonicalPostgresTenantRlsExpression(checkExpression, tenantKeyColumn);
  const report = {
    schemaName,
    tableName,
    rowSecurityEnabled: row?.relrowsecurity === true,
    rowSecurityForced: row?.relforcerowsecurity === true,
    policyExists: canonical !== undefined,
    policyForRuntimeRole: canonical?.policy_for_runtime === true || canonical?.policy_for_public === true,
    usingExpressionPresent: usingValid,
    withCheckExpressionPresent: checkValid,
    tenantKeyIndexPresent: row?.tenant_key_index_present === true,
    valid: false,
    findings,
  } satisfies PostgresRlsVerificationReport;
  if (row === undefined) findings.push("tenant-table-missing");
  if (!report.rowSecurityEnabled) findings.push("relrowsecurity-false");
  if (!report.rowSecurityForced) findings.push("relforcerowsecurity-false");
  if (canonical === undefined) findings.push("tenant-isolation-policy-missing");
  else {
    if (!report.policyForRuntimeRole) findings.push("tenant-isolation-policy-not-scoped-to-runtime");
    if (!usingValid) findings.push("tenant-isolation-using-expression-drift");
    if (checkExpression.length === 0) findings.push("tenant-isolation-with-check-missing");
    else if (!checkValid) findings.push("tenant-isolation-with-check-expression-drift");
  }
  if (!report.tenantKeyIndexPresent) findings.push("tenant-key-index-missing");
  for (const policy of policyRows) {
    if (policy.polname === POSTGRES_TENANT_ISOLATION_POLICY) continue;
    if (policy.polpermissive === true && (policy.policy_for_runtime === true || policy.policy_for_public === true)) findings.push(`extra-permissive-policy:${String(policy.polname)}`);
    if (policy.polwithcheck === null || policy.polwithcheck === undefined) {
      const cmd = String(policy.polcmd ?? "*");
      if (cmd === "*" || cmd === "a" || cmd === "w") findings.push(`policy-without-check:${String(policy.polname)}`);
    }
  }
  const valid = findings.length === 0;
  const finalReport = { ...report, valid, findings };
  if (!valid && throwOnInvalid) throw postgresError("DATABASE_CORRUPT", op, "RLS catalog verification failed", false, { findings: [...findings] });
  return finalReport;
}
