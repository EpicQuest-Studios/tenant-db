import { readdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { canonicalJson, parseJsonWithDuplicateDetection, type JsonObject, type JsonValue } from "../core/canonical-json.js";
import { TenantDbError } from "../core/errors.js";
import type { TenantId } from "../core/ids.js";
import { createPostgresJsPool, type PostgresLowLevelPool } from "../postgres/driver.js";
import { PostgresPool } from "../postgres/pool.js";
import { createPostgresControlSchema, provisionPostgresTenant, quiescePostgresTenant, resolvePostgresTenantById, assertPostgresRestoreNotSuppressed } from "../postgres/control.js";
import type { PostgresTenantLifecycleRow } from "../postgres/types.js";
import { PostgresTenantRuntime } from "../postgres/runtime.js";
import { applyPostgresRlsPolicy, verifyPostgresRlsPolicy } from "../postgres/rls.js";
import { applyPostgresControlGrants, applyPostgresRoleMigration, applyPostgresTenantTableGrants, verifyPostgresRoleMatrix } from "../postgres/roles.js";
import { evaluatePoolerCompatibility } from "../postgres/pool.js";
import { evaluatePostgresConnectionBudget } from "../postgres/budget.js";
import { exportPostgresTenantBundle, restorePostgresTenantBundle } from "../postgres/artifacts.js";
import { erasePostgresTenantData } from "../postgres/erasure.js";
import { claimPostgresSchemaUnits, completePostgresSchemaClaim, renewPostgresSchemaClaim, upsertPostgresSchemaState, PostgresReconciliationExecutor, PostgresSchemaFleetScheduler } from "../postgres/migration.js";
import { postgresSchemaNameForTenantKey, postgresSchemaSchemaUnitId } from "../postgres/keys.js";
import { machineReadableReportJson, type ConformanceVector, type MachineReadableTckReport, type TckResult, type VectorOutcome, type OperationOutcome } from "./tck-runner.js";

function ok(value: JsonValue): TckResult { return { status: "ok", value }; }
function err(error: unknown): TckResult { if (process.env.PG_TCK_DEBUG === "1") console.error("PG_TCK_DEBUG", error); return { status: "error", error: error instanceof TenantDbError ? { code: error.code } : { kind: "unexpected-error" } }; }
function same(a: TckResult, b: TckResult): boolean { return canonicalJson(a as never) === canonicalJson(b as never); }

interface PgContext {
  control: PostgresPool;
  runtime: PostgresTenantRuntime;
  tenantId: TenantId;
  tenantKey?: string;
  schemaName?: string;
  tenantRow?: PostgresTenantLifecycleRow;
  provisionedKeys: string[];
}

function runtimeUrl(url: string): string {
  const parsed = new URL(url);
  parsed.username = "tenantdb_runtime";
  parsed.password = "runtime_test_password";
  return parsed.toString();
}

async function createContext(vector: ConformanceVector, url: string): Promise<PgContext> {
  const isolation = vector.mode === "postgres-schema" ? "postgres-schema" as const : "postgres-query" as const;
  const control = new PostgresPool(createPostgresJsPool({ url, applicationName: "tenantdb-pg-tck-control", maxConnections: 3 }), { url, applicationName: "tenantdb-pg-tck-control", maxConnections: 3 });
  const runtime = new PostgresTenantRuntime({ connection: { url: runtimeUrl(url), applicationName: "tenantdb-pg-tck-runtime", maxConnections: 3 }, isolation });
  const tenantId = String(vector.setup.tenantId ?? "pg-tck-tenant") as TenantId;
  const context: PgContext = { control, runtime, tenantId, provisionedKeys: [] };
  await control.withConnection(async (connection) => {
    await createPostgresControlSchema(connection);
    await applyPostgresRoleMigration(connection, { tenantdbRuntime: "runtime_test_password", tenantdbControl: "control_test_password", tenantdbMigrator: "migrator_test_password" });
    await applyPostgresControlGrants(connection);
    const existing = await resolvePostgresTenantById(connection, tenantId);
    if (existing !== undefined) {
      await connection.execute(`DELETE FROM tenantdb_control.tenant_identity WHERE tenant_id=$1`, [tenantId]);
      await connection.execute(`DELETE FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid`, [existing.tenantKey]);
      if (existing.schemaName !== undefined) await connection.execute(`DROP SCHEMA IF EXISTS "${existing.schemaName}" CASCADE`);
    }
    const provisioned = await provisionPostgresTenant(connection, { tenantId, isolation, activate: true, targetSchemaVersion: 1n });
    context.tenantKey = provisioned.tenantKey as string;
    if (provisioned.schemaName !== undefined) context.schemaName = provisioned.schemaName;
    context.provisionedKeys.push(provisioned.tenantKey);
    context.tenantRow = { tenantKey: provisioned.tenantKey, state: provisioned.state, lifecycleGeneration: provisioned.lifecycleGeneration, ...(provisioned.schemaName === undefined ? {} : { schemaName: provisioned.schemaName }), recordVersion: 1n, updatedAt: new Date() };
    const schema = isolation === "postgres-query" ? "public" : provisioned.schemaName!;
    await connection.execute(`DROP TABLE IF EXISTS "${schema}"."tck_items"`);
    await connection.execute(`CREATE TABLE "${schema}"."tck_items"(id integer NOT NULL, tenant_id uuid, subject text, payload text)`);
    if (isolation === "postgres-query") {
      await connection.execute(`ALTER TABLE "${schema}"."tck_items" ALTER COLUMN tenant_id SET NOT NULL`);
      await applyPostgresTenantTableGrants(connection, schema, "tck_items");
      await applyPostgresRlsPolicy(connection, schema, "tck_items");
    } else {
      await applyPostgresTenantTableGrants(connection, schema, "tck_items");
    }
    await connection.execute(`CREATE INDEX IF NOT EXISTS "tck_items_tenant_id_idx" ON "${schema}"."tck_items"(tenant_id)`);
  });
  return context;
}

async function closeContext(context: PgContext): Promise<void> {
  await context.runtime.close().catch(() => undefined);
  await context.control.withConnection(async (connection) => {
    for (const key of context.provisionedKeys) {
      await connection.execute(`DELETE FROM tenantdb_control.erasure_checkpoints WHERE tenant_key=$1::uuid`, [key]).catch(() => 0n);
      await connection.execute(`DELETE FROM tenantdb_control.erasure_tombstones WHERE tenant_key=$1::uuid`, [key]).catch(() => 0n);
      await connection.execute(`DELETE FROM tenantdb_control.tenant_identity WHERE tenant_key=$1::uuid`, [key]).catch(() => 0n);
      await connection.execute(`DELETE FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid`, [key]).catch(() => 0n);
    }
  }).catch(() => undefined);
  await context.control.end().catch(() => undefined);
}

function tenantContext(context: PgContext) {
  return { tenantId: context.tenantId, tenantKey: context.tenantKey!, authenticatedPrincipalRef: "pg-tck-principal", ...(context.schemaName === undefined ? {} : { schemaName: context.schemaName }) } as never;
}

async function operation(name: string, vector: ConformanceVector, context: PgContext): Promise<TckResult> {
  try {
    switch (name) {
      case "missing-context": {
        try { await context.runtime.withTenant(undefined as never, async () => undefined); return ok({ unexpected: true }); }
        catch (error) { return err(error); }
      }
      case "strict-admission": {
        const write = await context.runtime.withTenant(tenantContext(context), async (db) => db.execute(`INSERT INTO tck_items(id,tenant_id,subject,payload) VALUES(1,$1,'s','payload')`, [context.tenantKey as never]));
        const read = await context.runtime.withTenant(tenantContext(context), async (db) => db.transaction(async (tx) => tx.query(`SELECT payload FROM tck_items WHERE id=1`), { readOnly: true }));
        return ok({ writeRows: (write as never as {rowsAffected:bigint}).rowsAffected.toString(), readRows: (read as never as readonly unknown[]).length, payload: String((read as never as readonly Record<string,unknown>[])[0]?.payload ?? "") });
      }
      case "readonly-rejects-write": {
        try { await context.runtime.withTenant(tenantContext(context), async (db) => db.transaction(async (tx) => tx.execute(`INSERT INTO tck_items(id,tenant_id) VALUES(2,$1)`, [context.tenantKey as never]), { readOnly: true })); return ok({ unexpected: true }); }
        catch (error) { return err(error); }
      }
      case "rollback-clears-context": {
        let propagated = false;
        try {
          await context.runtime.withTenant(tenantContext(context), async (db) => db.transaction(async (tx) => {
            await tx.execute(`INSERT INTO tck_items(id,tenant_id) VALUES(3,$1)`, [context.tenantKey as never]);
            throw new Error("intentional rollback");
          }));
        } catch { propagated = true; }
        const rows = await context.control.withConnection(async (c) => c.query(`SELECT count(*)::bigint AS n FROM public.tck_items WHERE id=3`));
        return ok({ propagated, visibleRows: rows[0]?.n?.toString?.() ?? String(rows[0]?.n ?? 0) });
      }
      case "force-rls-verification": {
        const report = await context.control.withConnection(async (c) => verifyPostgresRlsPolicy(c, "public", "tck_items"));
        return ok({ valid: report.valid, enabled: report.rowSecurityEnabled, forced: report.rowSecurityForced, using: report.usingExpressionPresent, check: report.withCheckExpressionPresent });
      }
      case "rls-contamination": {
        await context.control.withConnection(async (c) => c.execute(`INSERT INTO public.tck_items(id,tenant_id,payload) VALUES(10,'00000000-0000-7000-8000-000000000099'::uuid,'other')`));
        const rows = await context.runtime.withTenant(tenantContext(context), async (db) => db.query(`SELECT id,payload FROM public.tck_items ORDER BY id`));
        return ok({ rowCount: (rows as never as readonly unknown[]).length, contaminated: (rows as never as readonly Record<string,unknown>[]).some((row) => row.id === 10) });
      }
      case "rls-insert-wrong-tenant": {
        try { await context.runtime.withTenant(tenantContext(context), async (db) => db.execute(`INSERT INTO tck_items(id,tenant_id,payload) VALUES(11,'00000000-0000-7000-8000-000000000099'::uuid,'bad')`)); return ok({ unexpected: true }); }
        catch (error) { return err(error); }
      }
      case "schema-search-path": {
        const rows = await context.runtime.withTenant(tenantContext(context), async (db) => db.transaction(async (tx) => {
          await tx.execute(`INSERT INTO tck_items(id,tenant_id,payload) VALUES(20,$1,'schema')`, [context.tenantKey as never]);
          return tx.query(`SELECT current_schemas(true)::text AS schema_name, count(*)::bigint AS rows_in_table FROM tck_items GROUP BY 1`);
        }));
        const direct = await context.control.withConnection(async (c) => c.query(`SELECT count(*)::bigint AS n FROM "${context.schemaName}"."tck_items" WHERE id=20`));
        return ok({ schemaMatches: String((rows as never as readonly Record<string,unknown>[])[0]?.schema_name ?? "").includes(String(context.schemaName)), tableRows: (rows as never as readonly Record<string,unknown>[])[0]?.rows_in_table?.toString?.() ?? "0", directRows: direct[0]?.n?.toString?.() ?? "0" });
      }
      case "pooler-matrix": {
        const migratorTransaction = evaluatePoolerCompatibility({ poolerMode: "transaction", releaseMode: "strict", profile: "closed-tenant-api", closedProfileProof: true, purpose: "migrator" });
        const rawTransaction = evaluatePoolerCompatibility({ poolerMode: "transaction", releaseMode: "strict", profile: "arbitrary-raw-sql" });
        const closedControlled = evaluatePoolerCompatibility({ poolerMode: "transaction", releaseMode: "controlled", profile: "closed-tenant-api", closedProfileProof: true });
        return ok({ migratorTransactionSupported: migratorTransaction.supported, rawTransactionSupported: rawTransaction.supported, closedControlledSupported: closedControlled.supported });
      }
      case "lifecycle-guard": {
        await context.control.withConnection(async (c) => quiescePostgresTenant(c, { tenantKey: context.tenantKey! as never, targetState: "suspended" }));
        let denied: TckResult;
        try { await context.runtime.withTenant(tenantContext(context), async (db) => db.query(`SELECT 1`)); denied = ok({ unexpected: true }); }
        catch (error) { denied = err(error); }
        await context.control.withConnection(async (c) => quiescePostgresTenant(c, { tenantKey: context.tenantKey! as never, targetState: "active" }));
        return denied;
      }
      case "claim-lease": {
        return await context.control.withConnection(async (c) => {
          const unitId = "postgres-query/tck-cluster" as never;
          await upsertPostgresSchemaState(c, { schemaUnitId: unitId, scope: "postgres-query-shared", schemaName: "public", targetVersion: 2n, minimumToleratedVersion: 1n });
          const claims = await claimPostgresSchemaUnits(c, { workerId: "worker-a", limit: 1, leaseMs: 5000, scope: "postgres-query-shared" });
          const claim = claims.find((row) => row.row.schemaUnitId === unitId);
          if (claim === undefined) return ok({ claimed: false });
          const renewed = await renewPostgresSchemaClaim(c, unitId, "worker-a", claim.claimToken, 5000);
          const wrongComplete = await completePostgresSchemaClaim(c, { schemaUnitId: unitId, workerId: "worker-b", claimToken: claim.claimToken, appliedVersion: 2n, fingerprint: "0".repeat(64) as never });
          const completed = await completePostgresSchemaClaim(c, { schemaUnitId: unitId, workerId: "worker-a", claimToken: claim.claimToken, appliedVersion: 2n, fingerprint: "0".repeat(64) as never });
          await c.execute(`DELETE FROM tenantdb_control.tenant_schema_state WHERE schema_unit_id=$1`, [unitId]);
          return ok({ claimed: true, renewed, wrongCompleteRejected: !wrongComplete, completed });
        });
      }
      case "connection-budget": {
        const evaluation = evaluatePostgresConnectionBudget({ budgetVersion: "pg-tck-budget-v1", maxConnections: 100, superuserReservedConnections: 3, headroom: 10, reconciliationWorkers: 2, connectionsPerReconcile: 2, backgroundJobs: 3, migrations: 2, backupOperatorConnections: 2, otherApplications: 5, applications: [{ name: "api", instances: 2, autoscalingMaximumInstances: 4, pools: [{ name: "runtime", maxServerConnections: 4 }] }] });
        return ok({ valid: evaluation.valid, required: evaluation.serverConnectionsRequired, remainingHeadroom: evaluation.remainingHeadroom });
      }
      case "export-restore": {
        await context.runtime.withTenant(tenantContext(context), async (db) => db.execute(`INSERT INTO tck_items(id,tenant_id,payload) VALUES(30,$1,'export')`, [context.tenantKey as never]));
        return await context.control.withConnection(async (c) => {
          const exported = await exportPostgresTenantBundle(c, { tenantKey: context.tenantKey! as never, isolation: vector.mode === "postgres-schema" ? "postgres-schema" : "postgres-query", ...(context.schemaName === undefined ? {} : { schemaName: context.schemaName }), tables: [{ schemaName: vector.mode === "postgres-schema" ? context.schemaName! : "public", tableName: "tck_items", ...(vector.mode === "postgres-schema" ? {} : { tenantKeyColumn: "tenant_id" }), exportOrder: 1, eraseOrder: 1 }] });
          await c.execute(`DELETE FROM ${vector.mode === "postgres-schema" ? `"${context.schemaName}"` : "public"}.tck_items WHERE id=30`);
          const restored = await restorePostgresTenantBundle(c, { artifact: exported.artifact, expectedTenantKey: context.tenantKey! as never, isolation: vector.mode === "postgres-schema" ? "postgres-schema" : "postgres-query" });
          return ok({ artifactBytesPositive: exported.artifact.length > 0, manifestTables: exported.manifest.tableManifest?.length ?? 0, restoredTables: restored.restoredTables.length, rowsInserted: restored.rowsInserted.toString() });
        });
      }
      case "erasure-suppression": {
        return await context.control.withConnection(async (c) => {
          const erased = await erasePostgresTenantData(c, { tenantKey: context.tenantKey! as never, isolation: vector.mode === "postgres-schema" ? "postgres-schema" : "postgres-query", ...(context.schemaName === undefined ? {} : { schemaName: context.schemaName }) });
          let suppressed = false;
          try { await assertPostgresRestoreNotSuppressed(c, context.tenantKey! as never); } catch (error) { suppressed = error instanceof TenantDbError && error.code === "RESTORE_AFTER_ERASURE"; }
          return ok({ rowsAffected: erased.rowsAffected.toString(), tombstoneRegistered: erased.tombstoneRegistered, checkpointed: erased.checkpoints.length > 0, restoreSuppressed: suppressed });
        });
      }
      case "schema-reconcile": {
        const unitId = "postgres-query/tck-reconcile" as never;
        return await context.control.withConnection(async (c) => {
          await upsertPostgresSchemaState(c, { schemaUnitId: unitId, scope: "postgres-query-shared", schemaName: "public", targetVersion: 3n, minimumToleratedVersion: 1n });
          const executor = new PostgresReconciliationExecutor(context.control);
          const scheduler = new PostgresSchemaFleetScheduler(context.control, executor, "tck-worker", 5000);
          const results = await scheduler.runOnce({ scope: "postgres-query-shared", desiredSchemaByUnit: { [unitId]: "CREATE TABLE tck_reconciled(id integer);" } });
          await c.execute(`DROP TABLE IF EXISTS public.tck_reconciled`);
          await c.execute(`DELETE FROM tenantdb_control.tenant_schema_state WHERE schema_unit_id=$1`, [unitId]);
          return ok({ reconciled: results.length, outcome: results[0]?.outcome ?? null, changed: results[0]?.changed ?? false });
        });
      }
      case "role-matrix": {
        const report = await context.control.withConnection(async (c) => verifyPostgresRoleMatrix(c));
        return ok({ valid: report.valid, findings: [...report.findings], migratorInheritsOwner: report.migratorInheritsOwner, runtimeLifecycleSelect: report.runtimeLifecyclePrivileges.SELECT, runtimeLifecycleUpdate: report.runtimeLifecyclePrivileges.UPDATE });
      }
      case "interleaved-contexts": {
        const first = tenantContext(context);
        const provisionSecond = await context.control.withConnection(async (c) => provisionPostgresTenant(c, { tenantId: `${context.tenantId}-other` as TenantId, isolation: "postgres-query", activate: true }));
        context.provisionedKeys.push(provisionSecond.tenantKey);
        await context.control.withConnection(async (c) => c.execute(`DELETE FROM tenantdb_control.tenant_identity WHERE tenant_id=$1`, [`${context.tenantId}-other`]));
        const second = { tenantId: `${context.tenantId}-other` as TenantId, tenantKey: provisionSecond.tenantKey, authenticatedPrincipalRef: "pg-tck-principal" } as never;
        await context.runtime.withTenant(first, async (db) => db.execute(`INSERT INTO tck_items(id,tenant_id,payload) VALUES(40,$1,'first')`, [(first as never as {tenantKey:string}).tenantKey as never]));
        await context.runtime.withTenant(second, async (db) => db.execute(`INSERT INTO tck_items(id,tenant_id,payload) VALUES(41,$1,'second')`, [(second as never as {tenantKey:string}).tenantKey as never]));
        const rows = await context.runtime.withTenant(first, async (db) => db.query(`SELECT id FROM tck_items WHERE id IN (40,41) ORDER BY id`));
        await context.control.withConnection(async (c) => c.execute(`DELETE FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid`, [provisionSecond.tenantKey]));
        return ok({ visibleIds: (rows as never as readonly Record<string,unknown>[]).map((row) => Number(row.id)), isolated: (rows as never as readonly unknown[]).length === 1 && Number((rows as never as readonly Record<string,unknown>[])[0]?.id) === 40 });
      }
      case "xact-lock-rollback": {
        const probe = await context.control.withConnection(async (c) => {
          await c.execute("BEGIN");
          await c.query(`SELECT pg_advisory_xact_lock_shared(hashtextextended($1,0))`, [context.tenantKey as never]);
          await c.execute("ROLLBACK");
          const rows = await c.query(`SELECT count(*)::bigint AS n FROM pg_locks WHERE locktype='advisory' AND pid=pg_backend_pid()`);
          return rows[0]?.n?.toString?.() ?? "0";
        });
        return ok({ advisoryLocksAfterRollback: probe });
      }
      default:
        return err(new Error(`unknown operation ${name}`));
    }
  } catch (error) {
    return err(error);
  }
}

export async function runPostgresVector(vector: ConformanceVector, databaseUrl: string): Promise<VectorOutcome> {
  const context = await createContext(vector, databaseUrl);
  const operations: OperationOutcome[] = [];
  try {
    const expectedResults = Array.isArray(vector.expected.results) ? vector.expected.results : [];
    const count = Math.max(vector.operations.length, expectedResults.length);
    for (let index = 0; index < count; index += 1) {
      const op = vector.operations[index];
      const expected = (expectedResults[index] ?? { status: "error", error: { kind: "missing-expected-result" } }) as TckResult;
      const actual = op === undefined ? err(new Error("missing operation")) : await operation(String(op.op), vector, context);
      operations.push({ index, operation: typeof op?.op === "string" ? op.op : "<missing>", status: same(actual, expected) ? "pass" : "fail", actual, expected });
    }
  } finally { await closeContext(context); }
  return { vectorId: vector.id, status: operations.every((outcome) => outcome.status === "pass") ? "pass" : "fail", operations };
}

export async function loadPostgresVectorDirectory(path: string): Promise<readonly ConformanceVector[]> {
  const files = (await readdir(path)).filter((name) => name.endsWith(".json")).sort();
  const vectors: ConformanceVector[] = [];
  for (const file of files) {
    const parsed = parseJsonWithDuplicateDetection(await readFile(join(path, file), "utf8"));
    const list = Array.isArray(parsed) ? parsed : [parsed];
    vectors.push(...list as unknown as ConformanceVector[]);
  }
  return vectors;
}

export async function runPostgresVectorDirectory(path: string, databaseUrl: string): Promise<MachineReadableTckReport> {
  const vectors = (await loadPostgresVectorDirectory(path)).filter((vector) => vector.phase.startsWith("postgres-") && vector.backend === "postgres" && vector.languages.includes("typescript"));
  const outcomes: VectorOutcome[] = [];
  for (const vector of [...vectors].sort((a, b) => a.id.localeCompare(b.id))) outcomes.push(await runPostgresVector(vector, databaseUrl));
  const passed = outcomes.filter((outcome) => outcome.status === "pass").length;
  return { reportVersion: 1, phase: "postgres-3", status: passed === outcomes.length ? "pass" : "fail", vectorCount: outcomes.length, passed, failed: outcomes.length - passed, skipped: 0, outcomes };
}

export function postgresMachineReadableReportJson(report: MachineReadableTckReport): string {
  return machineReadableReportJson(report);
}
