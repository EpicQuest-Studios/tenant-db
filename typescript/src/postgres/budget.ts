import type { PostgresLowLevelConnection } from "./driver.js";
import { postgresError } from "./keys.js";
import type { PostgresConnectionBudgetDeclaration, PostgresConnectionBudgetEvaluation, PostgresObservedConnectionUtilization } from "./types.js";

function nonNegativeSafeInteger(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

function budgetInput(label: string, value: unknown, findings: string[]): number {
  if (!nonNegativeSafeInteger(value)) {
    findings.push(`${label} must be a finite non-negative safe integer`);
    return 0;
  }
  return value;
}

function checkedSum(label: string, left: number, right: number, findings: string[]): number {
  const value = left + right;
  if (!Number.isSafeInteger(value)) {
    findings.push(`${label} overflows safe connection arithmetic`);
    return 0;
  }
  return value;
}

function checkedProduct(label: string, left: number, right: number, findings: string[]): number {
  const value = left * right;
  if (!Number.isSafeInteger(value)) {
    findings.push(`${label} overflows safe connection arithmetic`);
    return 0;
  }
  return value;
}

export function evaluatePostgresConnectionBudget(declaration: PostgresConnectionBudgetDeclaration, observedUtilization?: PostgresObservedConnectionUtilization): PostgresConnectionBudgetEvaluation {
  const findings: string[] = [];
  const maxConnections = budgetInput("maxConnections", declaration.maxConnections, findings);
  const superuserReservedConnections = budgetInput("superuserReservedConnections", declaration.superuserReservedConnections, findings);
  const headroom = budgetInput("headroom", declaration.headroom, findings);
  const reconciliationWorkers = budgetInput("reconciliationWorkers", declaration.reconciliationWorkers, findings);
  const connectionsPerReconcile = declaration.connectionsPerReconcile === undefined
    ? 2
    : budgetInput("connectionsPerReconcile", declaration.connectionsPerReconcile, findings);
  const backgroundJobs = budgetInput("backgroundJobs", declaration.backgroundJobs, findings);
  const migrations = budgetInput("migrations", declaration.migrations, findings);
  const backupOperatorConnections = budgetInput("backupOperatorConnections", declaration.backupOperatorConnections, findings);
  const otherApplications = budgetInput("otherApplications", declaration.otherApplications, findings);

  let applicationConnections = 0;
  for (const [applicationIndex, application] of declaration.applications.entries()) {
    const applicationLabel = `applications[${applicationIndex}].${application.name}`;
    const instances = budgetInput(`${applicationLabel}.instances`, application.instances, findings);
    const autoscalingMaximum = application.autoscalingMaximumInstances === undefined
      ? instances
      : budgetInput(`${applicationLabel}.autoscalingMaximumInstances`, application.autoscalingMaximumInstances, findings);
    if (nonNegativeSafeInteger(application.instances) && application.autoscalingMaximumInstances !== undefined && nonNegativeSafeInteger(application.autoscalingMaximumInstances) && application.autoscalingMaximumInstances < application.instances) {
      findings.push(`application ${application.name} has invalid instance/autoscaling maximums`);
    }
    let poolConnections = 0;
    for (const [poolIndex, pool] of application.pools.entries()) {
      poolConnections = checkedSum(
        `${applicationLabel}.pools[${poolIndex}].connection arithmetic`,
        poolConnections,
        budgetInput(`${applicationLabel}.pools[${poolIndex}].${pool.name}.maxServerConnections`, pool.maxServerConnections, findings),
        findings,
      );
    }
    applicationConnections = checkedSum(
      `application ${application.name} connection arithmetic`,
      applicationConnections,
      checkedProduct(`application ${application.name} connection arithmetic`, Math.max(instances, autoscalingMaximum), poolConnections, findings),
      findings,
    );
  }

  const declaredReconciliationConnections = checkedProduct("reconciliation connection arithmetic", reconciliationWorkers, connectionsPerReconcile, findings);
  let measuredMigrationConnections = 0;
  let observedTotal: number | undefined;
  if (observedUtilization !== undefined) {
    observedTotal = budgetInput("observedUtilization.total", observedUtilization.total, findings);
    for (const [label, values] of [["observedUtilization.byUser", observedUtilization.byUser], ["observedUtilization.byApplication", observedUtilization.byApplication], ["observedUtilization.byState", observedUtilization.byState]] as const) {
      for (const [key, value] of Object.entries(values)) {
        const validated = budgetInput(`${label}.${key}`, value, findings);
        if (label === "observedUtilization.byUser" && key === "tenantdb_migrator") measuredMigrationConnections = validated;
      }
    }
  }
  const reconciliationConnections = Math.max(declaredReconciliationConnections, measuredMigrationConnections);
  let serverConnectionsRequired = applicationConnections;
  for (const [label, value] of [
    ["reconciliationConnections", reconciliationConnections],
    ["backgroundJobs", backgroundJobs],
    ["migrations", migrations],
    ["backupOperatorConnections", backupOperatorConnections],
    ["otherApplications", otherApplications],
  ] as const) {
    serverConnectionsRequired = checkedSum(label, serverConnectionsRequired, value, findings);
  }
  const effectiveServerLimit = maxConnections - superuserReservedConnections - headroom;
  const remainingHeadroom = effectiveServerLimit - serverConnectionsRequired;
  if (serverConnectionsRequired >= effectiveServerLimit) findings.push("declared topology exceeds the server connection budget");
  if (observedUtilization !== undefined && observedTotal !== undefined) {
    if (measuredMigrationConnections > declaredReconciliationConnections) findings.push("observed migration-worker utilization exceeds the declared reconciliation budget");
    if (observedTotal >= effectiveServerLimit) findings.push("observed server connection utilization leaves no budgeted headroom");
    if (observedTotal > serverConnectionsRequired + headroom) findings.push("observed server connection utilization exceeds declared topology plus headroom");
  }
  return { valid: findings.length === 0, serverConnectionsRequired, effectiveServerLimit, remainingHeadroom, applicationConnections, reconciliationConnections, findings };
}

export function assertPostgresConnectionBudget(declaration: PostgresConnectionBudgetDeclaration, observedUtilization?: PostgresObservedConnectionUtilization): PostgresConnectionBudgetEvaluation {
  const evaluation = evaluatePostgresConnectionBudget(declaration, observedUtilization);
  if (!evaluation.valid) {
    throw postgresError("RESOURCE_EXHAUSTED", "postgres.budget.validate", "declared PostgreSQL topology exceeds the connection budget", false, { findings: [...evaluation.findings] });
  }
  return evaluation;
}

export async function observePostgresConnectionUtilization(connection: PostgresLowLevelConnection): Promise<PostgresObservedConnectionUtilization> {
  const rows = await connection.query<Record<string, unknown>>(
    `SELECT user_name, application_name, state, connection_count AS count
     FROM tenantdb_control.observed_connection_utilization()`,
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
