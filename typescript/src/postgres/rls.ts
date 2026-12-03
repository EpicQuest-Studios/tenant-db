import type { PostgresLowLevelConnection } from "./driver.js";
import { postgresError, quotePostgresQualifiedName } from "./keys.js";
import type { PostgresRlsVerificationReport } from "./types.js";

export const POSTGRES_TENANT_ISOLATION_POLICY = "tenant_isolation";
export const POSTGRES_TENANT_RLS_EXPRESSION = "tenant_id = nullif(current_setting('tenantdb.tenant_key', true), '')::uuid";

export function postgresCanonicalTenantIndexSql(schemaName: string, tableName: string, indexName?: string): string {
  const name = indexName ?? `${tableName}_tenant_id_idx`;
  return `CREATE INDEX IF NOT EXISTS ${quotePostgresQualifiedName(schemaName, name)} ON ${quotePostgresQualifiedName(schemaName, tableName)} (tenant_id)`;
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
  for (const statement of postgresRlsPolicyStatements(schemaName, tableName)) {
    await connection.execute(statement);
  }
}

export async function verifyPostgresRlsPolicy(
  connection: PostgresLowLevelConnection,
  schemaName: string,
  tableName: string,
  tenantKeyColumn = "tenant_id",
  throwOnInvalid = false,
): Promise<PostgresRlsVerificationReport> {
  const rows = await connection.query<Record<string, unknown>>(
    `SELECT c.relrowsecurity, c.relforcerowsecurity,
            p.polname, p.polroles, pg_get_expr(p.polqual, p.polrelid) AS using_expression,
            pg_get_expr(p.polwithcheck, p.polrelid) AS check_expression,
            ('tenantdb_runtime'::regrole::oid = ANY(p.polroles)) AS policy_for_runtime,
            EXISTS(
              SELECT 1 FROM pg_index i
              JOIN pg_class it ON it.oid = i.indexrelid
              JOIN pg_attribute ca ON ca.attrelid = c.oid AND ca.attnum = ANY(i.indkey::int2[])
              WHERE i.indrelid = c.oid AND ca.attname = $3
            ) AS tenant_key_index_present
     FROM pg_class c
     JOIN pg_namespace n ON n.oid = c.relnamespace
     LEFT JOIN pg_policy p ON p.polrelid = c.oid AND p.polname = 'tenant_isolation'
     WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r','p')`,
    [schemaName, tableName, tenantKeyColumn],
  ).catch(() => []);
  const row = rows[0];
  const findings: string[] = [];
  if (row === undefined) {
    findings.push("tenant-table-missing");
  }
  const usingExpression = row?.using_expression === null || row?.using_expression === undefined ? "" : String(row.using_expression);
  const checkExpression = row?.check_expression === null || row?.check_expression === undefined ? "" : String(row.check_expression);
  const report: PostgresRlsVerificationReport = {
    schemaName,
    tableName,
    rowSecurityEnabled: row?.relrowsecurity === true,
    rowSecurityForced: row?.relforcerowsecurity === true,
    policyExists: row?.polname === POSTGRES_TENANT_ISOLATION_POLICY,
    policyForRuntimeRole: row?.policy_for_runtime === true,
    usingExpressionPresent: usingExpression.includes("tenantdb.tenant_key") && usingExpression.includes(tenantKeyColumn),
    withCheckExpressionPresent: checkExpression.includes("tenantdb.tenant_key") && checkExpression.includes(tenantKeyColumn),
    tenantKeyIndexPresent: row?.tenant_key_index_present === true,
    valid: false,
    findings,
  };
  if (!report.rowSecurityEnabled) findings.push("relrowsecurity-false");
  if (!report.rowSecurityForced) findings.push("relforcerowsecurity-false");
  if (!report.policyExists) findings.push("tenant-isolation-policy-missing");
  if (!report.policyForRuntimeRole) findings.push("tenant-isolation-policy-not-scoped-to-runtime");
  if (!report.usingExpressionPresent) findings.push("tenant-isolation-using-missing");
  if (!report.withCheckExpressionPresent) findings.push("tenant-isolation-with-check-missing");
  if (!report.tenantKeyIndexPresent) findings.push("tenant-key-index-missing");
  const valid = findings.length === 0;
  const finalReport = { ...report, valid, findings };
  if (!valid && throwOnInvalid) {
    throw postgresError("MIGRATION_FAILED", "postgres.rls.verify", "RLS catalog verification failed", false, { findings: [...findings] });
  }
  return finalReport;
}
