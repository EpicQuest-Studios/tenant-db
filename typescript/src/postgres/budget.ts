import type { PostgresLowLevelConnection } from "./driver.js";
import { postgresError } from "./keys.js";
import type { PostgresConnectionBudgetDeclaration, PostgresConnectionBudgetEvaluation, PostgresObservedConnectionUtilization } from "./types.js";

export function evaluatePostgresConnectionBudget(declaration: PostgresConnectionBudgetDeclaration): PostgresConnectionBudgetEvaluation {
  const findings: string[] = [];
  let applicationConnections = 0;
  for (const application of declaration.applications) {
    const instances = Math.max(application.instances, application.autoscalingMaximumInstances ?? application.instances);
    if (application.instances < 0 || (application.autoscalingMaximumInstances !== undefined && application.autoscalingMaximumInstances < application.instances)) {
      findings.push(`application ${application.name} has invalid instance/autoscaling maximums`);
    }
    applicationConnections += instances * application.pools.reduce((sum, pool) => sum + pool.maxServerConnections, 0);
  }
  const reconciliationConnections = declaration.reconciliationWorkers * (declaration.connectionsPerReconcile ?? 2);
  const serverConnectionsRequired = applicationConnections + reconciliationConnections + declaration.backgroundJobs + declaration.migrations + declaration.backupOperatorConnections + declaration.otherApplications;
  const effectiveServerLimit = declaration.maxConnections - declaration.superuserReservedConnections - declaration.headroom;
  const remainingHeadroom = effectiveServerLimit - serverConnectionsRequired;
  if (serverConnectionsRequired >= effectiveServerLimit) findings.push("declared topology exceeds the server connection budget");
  for (const [label, value] of [["maxConnections", declaration.maxConnections], ["superuserReservedConnections", declaration.superuserReservedConnections], ["headroom", declaration.headroom], ["reconciliationWorkers", declaration.reconciliationWorkers], ["backgroundJobs", declaration.backgroundJobs], ["migrations", declaration.migrations], ["backupOperatorConnections", declaration.backupOperatorConnections], ["otherApplications", declaration.otherApplications]] as const) {
    if (!Number.isSafeInteger(value) || value < 0) findings.push(`${label} must be a non-negative integer`);
  }
  return { valid: findings.length === 0, serverConnectionsRequired, effectiveServerLimit, remainingHeadroom, applicationConnections, reconciliationConnections, findings };
}

export function assertPostgresConnectionBudget(declaration: PostgresConnectionBudgetDeclaration): PostgresConnectionBudgetEvaluation {
  const evaluation = evaluatePostgresConnectionBudget(declaration);
  if (!evaluation.valid) {
    throw postgresError("RESOURCE_EXHAUSTED", "postgres.budget.validate", "declared PostgreSQL topology exceeds the connection budget", false, { findings: [...evaluation.findings] });
  }
  return evaluation;
}

export async function observePostgresConnectionUtilization(connection: PostgresLowLevelConnection): Promise<PostgresObservedConnectionUtilization> {
  const rows = await connection.query<Record<string, unknown>>(
    `SELECT coalesce(usename,'') AS user_name, coalesce(application_name,'') AS application_name, coalesce(state,'') AS state, count(*)::bigint AS count
     FROM pg_stat_activity WHERE backend_type = 'client backend' GROUP BY 1,2,3`,
  );
  const byUser: Record<string, number> = {};
  const byApplication: Record<string, number> = {};
  const byState: Record<string, number> = {};
  let total = 0;
  for (const row of rows) {
    const count = Number(row.count);
    total += count;
    byUser[String(row.user_name)] = (byUser[String(row.user_name)] ?? 0) + count;
    byApplication[String(row.application_name)] = (byApplication[String(row.application_name)] ?? 0) + count;
    byState[String(row.state)] = (byState[String(row.state)] ?? 0) + count;
  }
  return { total, byUser, byApplication, byState };
}
