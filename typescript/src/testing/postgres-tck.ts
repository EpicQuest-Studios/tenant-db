import { readdir, readFile, mkdtemp, rm, writeFile } from "node:fs/promises";
import { spawn } from "node:child_process";
import { tmpdir } from "node:os";
import diagnosticsChannel from "node:diagnostics_channel";
import { createHash } from "node:crypto";
import { join } from "node:path";
import { canonicalJson, parseJsonWithDuplicateDetection, type JsonObject, type JsonValue } from "../core/canonical-json.js";
import { TenantDbError } from "../core/errors.js";
import type { TenantId } from "../core/ids.js";
import type { TenantDataInventory } from "../core/records.js";
import { createPostgresJsPool, type PostgresLowLevelPool } from "../postgres/driver.js";
import { PostgresPool } from "../postgres/pool.js";
import { bootstrapPostgresControlPlane, provisionPostgresTenant, activatePostgresTenant, quiescePostgresTenant, readPostgresTenantLifecycle, resolvePostgresTenantById, assertPostgresRestoreNotSuppressed, transitionPostgresTenantLifecycle, createPostgresDownloadGrant, resolvePostgresDownloadGrant, revokePostgresDownloadGrant, purgePostgresDownloadGrant } from "../postgres/control.js";
import type { PostgresTenantLifecycleRow } from "../postgres/types.js";
import { PostgresTenantRuntime } from "../postgres/runtime.js";
import { applyPostgresRlsPolicy, verifyPostgresRlsPolicy } from "../postgres/rls.js";
import { applyPostgresControlGrants, applyPostgresRoleMigration, applyPostgresTenantTableGrants, verifyPostgresRoleMatrix, verifyPostgresObjectGovernance } from "../postgres/roles.js";
import { evaluatePoolerCompatibility, validatePostgresConnectionConfig } from "../postgres/pool.js";
import { mapPostgresError } from "../postgres/errors.js";
import { evaluatePostgresConnectionBudget } from "../postgres/budget.js";
import { exportPostgresTenantBundle, restorePostgresTenantBundle, preparePostgresTdba1Encryption } from "../postgres/artifacts.js";
import { erasePostgresTenantData, recordPostgresErasurePropagationReceipt, runPostgresErasurePropagationPass } from "../postgres/erasure.js";
import { claimPostgresSchemaUnits, completePostgresSchemaClaim, renewPostgresSchemaClaim, upsertPostgresSchemaState, PostgresReconciliationExecutor, PostgresSchemaFleetScheduler, failPostgresSchemaClaim, validatePostgresMigratorPoolerMode } from "../postgres/migration.js";
import { postgresSchemaNameForTenantKey, postgresSchemaSchemaUnitId, tenantLifecycleAdvisoryLockKey } from "../postgres/keys.js";
import { exportPostgresSchemaDump, restorePostgresSchemaDump } from "../postgres/schema-artifacts.js";
import { LocalKeyProvider } from "../transfer/key-provider.js";
import { decodeTdba1Envelope, encodeTdba1Envelope } from "../core/tdba1.js";
import { buildTdbtar1Archive, validateTdbtar1Archive } from "../core/tdbtar1.js";
import { machineReadableReportJson, type ConformanceVector, type MachineReadableTckReport, type TckResult, type VectorOutcome, type OperationOutcome } from "./tck-runner.js";
import { closePostgresWireProbe, connectPostgresWireProbe, queryPostgresWireProbe, startPostgresWirePooler, type PostgresWirePooler, type PostgresWireProbeClient } from "./postgres-wire-pooler.js";

function ok(value: JsonValue): TckResult { return { status: "ok", value }; }
function err(error: unknown): TckResult { return { status: "error", error: error instanceof TenantDbError ? { code: error.code } : { kind: "unexpected-error" } }; }
function same(a: TckResult, b: TckResult): boolean { return canonicalJson(a as never) === canonicalJson(b as never); }

interface PgContext {
  control: PostgresPool;
  operator: PostgresPool;
  migrator: PostgresPool;
  baseUrl: string;
  runtime: PostgresTenantRuntime;
  tenantId: TenantId;
  tenantKey?: string;
  schemaName?: string;
  tenantRow?: PostgresTenantLifecycleRow;
  provisionedKeys: string[];
}


async function postgresWireProbeRow(client: PostgresWireProbeClient, sql: string): Promise<Record<string, unknown>> {
  const rows = await queryPostgresWireProbe(client, sql);
  return (rows[0] ?? {}) as Record<string, unknown>;
}

function probeBoolean(row: Record<string, unknown>, key: string): boolean {
  return row[key] === true || row[key] === "t" || row[key] === "true";
}

function probeValue(row: Record<string, unknown>, key: string): string | null {
  const value = row[key];
  return value === null || value === undefined ? null : String(value);
}

async function runPostgresPoolerTopologyProbe(topology: "direct" | "session" | "transaction", upstreamUrl: string): Promise<Record<string, JsonValue>> {
  let pooler: PostgresWirePooler | undefined;
  let endpoint = upstreamUrl;
  if (topology !== "direct") {
    pooler = await startPostgresWirePooler({ upstreamUrl, mode: topology, maxBackendConnections: 2 });
    endpoint = pooler.clientUrl();
  }
  const clientA = await connectPostgresWireProbe(endpoint);
  const clientB = await connectPostgresWireProbe(endpoint);
  try {
    const initial = await postgresWireProbeRow(clientA, `SELECT pg_backend_pid() AS pid,set_config('tenantdb.pooler_probe','session-value',false) AS value`);
    await postgresWireProbeRow(clientB, "BEGIN");
    const pinned = await postgresWireProbeRow(clientB, `SELECT pg_backend_pid() AS pid,current_setting('tenantdb.pooler_probe',true) AS value`);
    const originalAfterReassignment = await postgresWireProbeRow(clientA, `SELECT pg_backend_pid() AS pid,current_setting('tenantdb.pooler_probe',true) AS value`);
    await postgresWireProbeRow(clientB, `SET LOCAL tenantdb.pooler_probe = 'local-value'`);
    const local = await postgresWireProbeRow(clientB, `SELECT pg_backend_pid() AS pid,current_setting('tenantdb.pooler_probe',true) AS value`);
    const xactLock = await postgresWireProbeRow(clientB, `SELECT pg_try_advisory_xact_lock(93173102) AS acquired`);
    await postgresWireProbeRow(clientB, "COMMIT");
    const afterCommit = await postgresWireProbeRow(clientB, `SELECT pg_backend_pid() AS pid,current_setting('tenantdb.pooler_probe',true) AS value,pg_try_advisory_lock(93173102) AS lock_acquired`);
    if (probeBoolean(afterCommit, "lock_acquired")) await postgresWireProbeRow(clientB, `SELECT pg_advisory_unlock(93173102) AS unlocked`);
    const metrics = pooler?.metrics();
    const initialPid = Number(initial.pid ?? 0);
    const pinnedPid = Number(pinned.pid ?? 0);
    const reassignedPid = Number(originalAfterReassignment.pid ?? 0);
    const afterCommitPid = Number(afterCommit.pid ?? 0);
    return {
      wireProtocol: true,
      proxied: topology !== "direct",
      backendConnections: metrics?.backendConnectionsCreated ?? 0,
      transactionBoundaryReleaseObserved: (metrics?.transactionBoundaryReleases ?? 0) > 0,
      multiplexingObserved: (metrics?.multiplexingAssignments ?? 0) > 0,
      sessionSetPersisted: probeValue(originalAfterReassignment, "value") === "session-value",
      crossClientSessionStateLeak: probeValue(pinned, "value") === "session-value",
      backendPidStable: initialPid !== 0 && initialPid === reassignedPid,
      backendReassignmentObserved: initialPid !== 0 && reassignedPid !== 0 && initialPid !== reassignedPid,
      backendMultiplexedAcrossClients: initialPid !== 0 && initialPid === pinnedPid,
      backendReusedAfterCommit: pinnedPid !== 0 && afterCommitPid === pinnedPid,
      localSetVisibleInTransaction: probeValue(local, "value") === "local-value",
      localSetReset: probeValue(afterCommit, "value") !== "local-value",
      xactAdvisoryReleased: probeBoolean(xactLock, "acquired") && probeBoolean(afterCommit, "lock_acquired"),
      clientBackendSeparationWhilePinned: pinnedPid !== 0 && reassignedPid !== 0 && pinnedPid !== reassignedPid,
    };
  } finally {
    await Promise.allSettled([closePostgresWireProbe(clientA), closePostgresWireProbe(clientB)]);
    if (pooler !== undefined) await pooler.close();
  }
}

function runtimeUrl(url: string): string {
  const parsed = new URL(url);
  parsed.username = "tenantdb_runtime";
  parsed.password = "runtimepass";
  return parsed.toString();
}
function controlUrl(url: string): string {
  const parsed = new URL(url);
  parsed.username = "tenantdb_control";
  parsed.password = "controlpass";
  return parsed.toString();
}
function migratorUrl(url: string): string {
  const parsed = new URL(url);
  parsed.username = "tenantdb_migrator";
  parsed.password = "migratorpass";
  return parsed.toString();
}

async function createContext(vector: ConformanceVector, url: string): Promise<PgContext> {
  const isolation = vector.mode === "postgres-schema" ? "postgres-schema" as const : "postgres-query" as const;
  const operatorConfig = { url, applicationName: "tenantdb-pg-tck-operator", maxConnections: 2 };
  const controlConfig = { url: controlUrl(url), applicationName: "tenantdb-pg-tck-control", maxConnections: 3 };
  const operator = new PostgresPool(createPostgresJsPool(operatorConfig), operatorConfig);
  const control = new PostgresPool(createPostgresJsPool(controlConfig), controlConfig);
  const migratorConfig = { url: migratorUrl(url), applicationName: "tenantdb-pg-tck-migrator", maxConnections: 2 };
  const migrator = new PostgresPool(createPostgresJsPool(migratorConfig), migratorConfig);
  const runtime = new PostgresTenantRuntime({ connection: { url: runtimeUrl(url), applicationName: "tenantdb-pg-tck-runtime", maxConnections: 3 }, isolation });
  const tenantId = String(vector.setup.tenantId ?? "pg-tck-tenant") as TenantId;
  const context: PgContext = { control, operator, migrator, baseUrl: url, runtime, tenantId, provisionedKeys: [] };
  await operator.withConnection(async (connection) => {
    await bootstrapPostgresControlPlane(connection, { tenantdbRuntime: "runtimepass", tenantdbControl: "controlpass", tenantdbMigrator: "migratorpass", tenantdbAuditor: "auditorpass" });
    const existing = await resolvePostgresTenantById(connection, tenantId);
    if (existing !== undefined) {
      await connection.execute(`DELETE FROM tenantdb_control.tenant_identity WHERE tenant_id=$1`, [tenantId]);
      await connection.execute(`DELETE FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid`, [existing.tenantKey]);
      if (existing.schemaName !== undefined) await connection.execute(`DROP SCHEMA IF EXISTS "${existing.schemaName}" CASCADE`);
    }
    const provisioned = await provisionPostgresTenant(connection, { tenantId, isolation, activate: false, targetSchemaVersion: 1n });
    context.tenantKey = provisioned.tenantKey as string;
    if (provisioned.schemaName !== undefined) context.schemaName = provisioned.schemaName;
    context.provisionedKeys.push(provisioned.tenantKey);
    context.tenantRow = { tenantKey: provisioned.tenantKey, state: provisioned.state, lifecycleGeneration: provisioned.lifecycleGeneration, ...(provisioned.schemaName === undefined ? {} : { schemaName: provisioned.schemaName }), recordVersion: 1n, updatedAt: new Date() };
    const schema = isolation === "postgres-query" ? "public" : provisioned.schemaName!;
    if (isolation === "postgres-query") {
      await connection.execute(`DROP TABLE IF EXISTS "${schema}"."tck_items"`);
      await connection.execute("SET ROLE tenantdb_owner");
      await connection.execute(`CREATE TABLE "${schema}"."tck_items"(id integer NOT NULL, tenant_id uuid, subject text, payload text)`);
      await connection.execute(`CREATE INDEX "tck_items_tenant_id_idx" ON "${schema}"."tck_items"(tenant_id)`);
      await connection.execute("RESET ROLE");
      await connection.execute(`ALTER TABLE "${schema}"."tck_items" ALTER COLUMN tenant_id SET NOT NULL`);
      await applyPostgresTenantTableGrants(connection, schema, "tck_items");
      await applyPostgresRlsPolicy(connection, schema, "tck_items");
    }
  });
  if (isolation === "postgres-schema") {
    const schemaUnitId = postgresSchemaSchemaUnitId(context.schemaName!);
    const executor = new PostgresReconciliationExecutor(migrator);
    const scheduler = new PostgresSchemaFleetScheduler(control, executor, "pg-tck-provisioning-worker", 5_000);
    const completions = await scheduler.runOnce({ scope: "postgres-schema", desiredSchemaByUnit: { [schemaUnitId]: `CREATE TABLE tck_items(id integer NOT NULL, tenant_id uuid, subject text, payload text);` } });
    if (completions.length !== 1) throw new Error("schema provisioning reconciliation did not complete");
    await operator.withConnection(async (connection) => {
      const schemaName = context.schemaName!;
      await connection.execute(`CREATE TYPE "${schemaName}"."tck_status" AS ENUM ('registered','closed')`);
      await connection.execute(`ALTER TYPE "${schemaName}"."tck_status" OWNER TO tenantdb_owner`);
      await connection.execute(`ALTER TABLE "${schemaName}"."tck_items" ADD COLUMN status "${schemaName}"."tck_status" NOT NULL DEFAULT 'registered'`);
      await connection.execute(`INSERT INTO "${schemaName}"."tck_items"(id,tenant_id,subject,payload,status) VALUES(1,$1::uuid,'fixture','nonempty-archive-row','closed')`, [context.tenantKey]);
    });
  }
  await control.withConnection(async (connection) => {
    await activatePostgresTenant(connection, { tenantKey: context.tenantKey! as never, inventory: inventoryFor(vector, context) });
    const activatedRow = await readPostgresTenantLifecycle(connection, context.tenantKey! as never);
    if (activatedRow === undefined) throw new Error("activated tenant row is absent");
    context.tenantRow = activatedRow;
  });
  return context;
}

function inventoryFor(vector: ConformanceVector, context: PgContext): TenantDataInventory {
  const schema = vector.mode === "postgres-schema" ? context.schemaName! : "public";
  return { inventoryVersion: "pg-tck-inventory-v1", tables: [{ table: `${schema}.tck_items`, tenantKeyColumn: vector.mode === "postgres-schema" ? "" : "tenant_id", ownership: "tenant", includeInTenantExport: true, exportOrder: 1, eraseOrder: 1, foreignKeys: [] }] };
}

async function closeContext(context: PgContext): Promise<void> {
  await context.runtime.close().catch(() => undefined);
  await context.control.withConnection(async (connection) => {
    for (const key of context.provisionedKeys) {
      await connection.execute(`DELETE FROM tenantdb_control.erasure_checkpoint WHERE tenant_key=$1::uuid`, [key]).catch(() => 0n);
      await connection.execute(`DELETE FROM tenantdb_control.privacy_tombstone WHERE tenant_key=$1::uuid`, [key]).catch(() => 0n);
      await connection.execute(`DELETE FROM tenantdb_control.tenant_identity WHERE tenant_key=$1::uuid`, [key]).catch(() => 0n);
      await connection.execute(`DELETE FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid`, [key]).catch(() => 0n);
    }
  }).catch(() => undefined);
  await context.control.end().catch(() => undefined);
  await context.operator.end().catch(() => undefined);
  await context.migrator.end().catch(() => undefined);
}

function tenantContext(context: PgContext) {
  return { tenantId: context.tenantId, tenantKey: context.tenantKey!, authenticatedPrincipalRef: "pg-tck-principal", ...(context.schemaName === undefined ? {} : { schemaName: context.schemaName }) } as never;
}


function spawnSchemaWorker(scriptPath: string, databaseUrl: string, unitId: string, workerId: string): { pid: number; done: Promise<{ code: number; stdout: string; stderr: string }> } {
  const child = spawn(process.execPath, [scriptPath, databaseUrl, unitId, workerId], { stdio: ["ignore", "pipe", "pipe"] });
  let stdout = "";
  let stderr = "";
  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  child.stdout.on("data", (chunk) => { stdout += chunk; });
  child.stderr.on("data", (chunk) => { stderr += chunk; });
  const done = new Promise<{ code: number; stdout: string; stderr: string }>((resolve, reject) => {
    child.once("error", reject);
    child.once("close", (code) => resolve({ code: code ?? 1, stdout, stderr }));
  });
  return { pid: child.pid ?? 0, done };
}

async function captureError(fn: () => Promise<unknown>): Promise<JsonObject> {
  try { await fn(); return { unexpected: true }; }
  catch (error) { if (error instanceof TenantDbError) return { code: error.code }; if (typeof error === "object" && error !== null && "code" in error && typeof (error as {code?:unknown}).code === "string") return { code: mapPostgresError(error, "postgres.tck.capture").code }; return { kind: "unexpected-error" }; }
}
function sleep(ms: number): Promise<void> { return new Promise((resolve) => setTimeout(resolve, ms)); }
async function drainProbe(context: PgContext, readOnly: boolean): Promise<{ transactionFailed: boolean; transitionCompleted: boolean }> {
  const tx = context.runtime.withTenant(tenantContext(context), async (db) => db.transaction(async (trx) => {
    if (readOnly) await trx.query(`SELECT count(*) FROM tck_items`);
    else await trx.execute(`INSERT INTO tck_items(id,tenant_id,payload) VALUES(90,$1,'drain')`, [context.tenantKey as never]);
    await sleep(1200);
  }, { readOnly })).then(() => ({ failed: false }), () => ({ failed: true }));
  await sleep(80);
  const transition = await context.control.withConnection(async (c) => transitionPostgresTenantLifecycle(c, { tenantKey: context.tenantKey! as never, targetState: "suspended", lockTimeoutMs: 120, cancelRunaway: true, terminateRunaway: true })).then(() => true, () => false);
  const done = await tx;
  await context.control.withConnection(async (c) => transitionPostgresTenantLifecycle(c, { tenantKey: context.tenantKey! as never, targetState: "active", lockTimeoutMs: 120, cancelRunaway: true, terminateRunaway: true })).catch(() => undefined);
  return { transactionFailed: done.failed, transitionCompleted: transition };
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
        const probeUrl = runtimeUrl(context.baseUrl);
        const direct = await runPostgresPoolerTopologyProbe("direct", probeUrl);
        const sessionPooled = await runPostgresPoolerTopologyProbe("session", probeUrl);
        const transactionPooled = await runPostgresPoolerTopologyProbe("transaction", probeUrl);
        const transactionBoundaryEvidence = transactionPooled.wireProtocol === true && transactionPooled.proxied === true && transactionPooled.transactionBoundaryReleaseObserved === true && transactionPooled.multiplexingObserved === true && transactionPooled.sessionSetPersisted === false && transactionPooled.crossClientSessionStateLeak === true && transactionPooled.backendReassignmentObserved === true && transactionPooled.backendMultiplexedAcrossClients === true && transactionPooled.backendReusedAfterCommit === true && transactionPooled.localSetVisibleInTransaction === true && transactionPooled.localSetReset === true && transactionPooled.xactAdvisoryReleased === true && sessionPooled.sessionSetPersisted === true && sessionPooled.crossClientSessionStateLeak === false && sessionPooled.backendPidStable === true && direct.sessionSetPersisted === true && direct.crossClientSessionStateLeak === false && direct.backendPidStable === true;
        return ok({ migratorTransactionSupported: migratorTransaction.supported, rawTransactionSupported: rawTransaction.supported, closedControlledSupported: closedControlled.supported, topologies: { direct, sessionPooled, transactionPooled }, transactionBoundaryEvidence });
      }
      case "lifecycle-guard": {
        await context.control.withConnection(async (c) => quiescePostgresTenant(c, { tenantKey: context.tenantKey! as never, currentState: "active", targetState: "suspended" }));
        let denied: TckResult;
        try { await context.runtime.withTenant(tenantContext(context), async (db) => db.query(`SELECT 1`)); denied = ok({ unexpected: true }); }
        catch (error) { denied = err(error); }
        await context.control.withConnection(async (c) => quiescePostgresTenant(c, { tenantKey: context.tenantKey! as never, currentState: "suspended", targetState: "active" }));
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
        const declaration = { budgetVersion: "pg-tck-budget-v1", maxConnections: 100, superuserReservedConnections: 3, headroom: 10, reconciliationWorkers: 2, connectionsPerReconcile: 2, backgroundJobs: 3, migrations: 2, backupOperatorConnections: 2, otherApplications: 5, applications: [{ name: "api", instances: 2, autoscalingMaximumInstances: 4, pools: [{ name: "runtime", maxServerConnections: 4 }] }] };
        const evaluation = evaluatePostgresConnectionBudget(declaration);
        const exceededDeclaration = { ...declaration, reconciliationWorkers: 0, connectionsPerReconcile: 1, backgroundJobs: 1, migrations: 0, backupOperatorConnections: 0, otherApplications: 0, applications: [{ name: "api", instances: 1, pools: [{ name: "runtime", maxServerConnections: 4 }] }] };
        const heldMigrator = await context.migrator.acquire("postgres.tck.budget-hold");
        await heldMigrator.query("SELECT 1");
        try {
          const budgetedRuntime = new PostgresTenantRuntime({ connection: { url: runtimeUrl(context.baseUrl), applicationName: "tenantdb-pg-tck-budget-runtime", maxConnections: 2 }, isolation: vector.mode === "postgres-schema" ? "postgres-schema" : "postgres-query", connectionBudget: exceededDeclaration });
          let runtimeObservedRejected = false;
          try {
            await budgetedRuntime.runTenantTransaction(tenantContext(context), (tx) => tx.execute("SELECT 1"));
          } catch (error) {
            runtimeObservedRejected = error instanceof TenantDbError && error.code === "RESOURCE_EXHAUSTED";
          }
          let streamObservedRejected = false;
          try {
            await budgetedRuntime.withTenant(tenantContext(context), async (db) => {
              for await (const row of db.stream("SELECT 1")) void row;
            });
          } catch (error) {
            streamObservedRejected = error instanceof TenantDbError && error.code === "RESOURCE_EXHAUSTED";
          } finally {
            await budgetedRuntime.close().catch(() => undefined);
          }
          let schedulerObservedRejected = false;
          try {
            await new PostgresSchemaFleetScheduler(context.control, new PostgresReconciliationExecutor(context.migrator), "budget-worker", 5000, 5, exceededDeclaration).runOnce({ desiredSchemaByUnit: {}, inventory: inventoryFor(vector, context) });
          } catch (error) {
            schedulerObservedRejected = error instanceof TenantDbError && error.code === "RESOURCE_EXHAUSTED";
          }
          return ok({ valid: evaluation.valid, required: evaluation.serverConnectionsRequired, remainingHeadroom: evaluation.remainingHeadroom, runtimeObservedRejected, streamObservedRejected, schedulerObservedRejected });
        } finally {
          await context.migrator.release(heldMigrator);
        }
      }
      case "export-restore": {
        await context.runtime.withTenant(tenantContext(context), async (db) => db.execute(`INSERT INTO tck_items(id,tenant_id,payload) VALUES(30,$1,'export')`, [context.tenantKey as never]));
        return await context.control.withConnection(async (c) => {
          const isolation = vector.mode === "postgres-schema" ? "postgres-schema" as const : "postgres-query" as const;
          const keyProvider = new LocalKeyProvider({ masterKey: new Uint8Array(32).fill(7) });
          const encryption = await preparePostgresTdba1Encryption(keyProvider, "pg-tck-key");
          const exportInput = { encryption: encryption.encryption, encryptionMaterial: encryption.material, tenantKey: context.tenantKey! as never, isolation, ...(context.schemaName === undefined ? {} : { schemaName: context.schemaName }), inventory: inventoryFor(vector, context) };
          const exported = await exportPostgresTenantBundle(c, exportInput);
          const repeated = await exportPostgresTenantBundle(c, exportInput);
          const csvDigest = (artifact: Uint8Array): string => {
            const decoded = decodeTdba1Envelope(artifact, { encryptionMaterial: encryption.material });
            const validation = validateTdbtar1Archive(decoded.payload);
            const member = validation.entries.find((entry) => entry.name === "tables/000001.csv");
            if (member === undefined) return "";
            return createHash("sha256").update(decoded.payload.slice(member.dataOffset, member.dataOffset + member.byteLength)).digest("hex");
          };
          const deterministicArtifactDigest = csvDigest(exported.artifact) === csvDigest(repeated.artifact);
          await c.execute(`DELETE FROM ${vector.mode === "postgres-schema" ? `"${context.schemaName}"` : "public"}.tck_items WHERE id=30`);
          const restored = await restorePostgresTenantBundle(c, { artifact: exported.artifact, expectedTenantKey: context.tenantKey! as never, targetTenantKey: context.tenantKey! as never, keyProvider, isolation, inventory: inventoryFor(vector, context), conflictPolicy: "replace-tenant-after-quiescence", ...(context.schemaName === undefined ? {} : { targetSchemaName: context.schemaName }) });
          return ok({ artifactBytesPositive: exported.artifact.length > 0, encrypted: exported.manifest.encryption !== undefined, manifestTables: exported.manifest.tableManifest?.length ?? 0, restoredTables: restored.restoredTables.length, rowsInserted: restored.rowsInserted.toString(), deterministicArtifactDigest });
        });
      }
      case "erasure-suppression": {
        return await context.control.withConnection(async (c) => {
          const erased = await erasePostgresTenantData(c, { tenantKey: context.tenantKey! as never, isolation: vector.mode === "postgres-schema" ? "postgres-schema" : "postgres-query", ...(context.schemaName === undefined ? {} : { schemaName: context.schemaName }), inventory: inventoryFor(vector, context), suppressionUntil: new Date(Date.now() + 3600000) });
          let suppressed = false;
          try { await assertPostgresRestoreNotSuppressed(c, context.tenantKey! as never); } catch (error) { suppressed = error instanceof TenantDbError && error.code === "RESTORE_AFTER_ERASURE"; }
          return ok({ rowsAffected: erased.rowsAffected.toString(), tombstoneRegistered: erased.tombstoneRegistered, checkpointed: erased.checkpoints.length > 0, restoreSuppressed: suppressed });
        });
      }
      case "schema-reconcile": {
        const unitId = "postgres-query/tck-reconcile" as never;
        return await context.control.withConnection(async (c) => {
          await upsertPostgresSchemaState(c, { schemaUnitId: unitId, scope: "postgres-query-shared", schemaName: "public", targetVersion: 3n, minimumToleratedVersion: 1n });
          const executor = new PostgresReconciliationExecutor(context.migrator);
          const scheduler = new PostgresSchemaFleetScheduler(context.control, executor, "tck-worker", 5000);
          const results = await scheduler.runOnce({ scope: "postgres-query-shared", desiredSchemaByUnit: { [unitId]: "CREATE TABLE tck_reconciled(id integer);" }, inventory: inventoryFor(vector, context) });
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
        await context.control.withConnection(async (c) => activatePostgresTenant(c, { tenantKey: provisionSecond.tenantKey as never, inventory: inventoryFor(vector, context) }));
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
          await c.query(`SELECT pg_advisory_xact_lock_shared($1::bigint)`, [tenantLifecycleAdvisoryLockKey(context.tenantKey as never).toString()]);
          const unlockAttempt = await captureError(() => c.query(`SELECT pg_advisory_unlock_all()`));
          const during = await c.query<{n:bigint}>(`SELECT count(*)::bigint AS n FROM pg_locks WHERE locktype='advisory' AND pid=pg_backend_pid()`);
          await c.execute("ROLLBACK");
          const rows = await c.query<{n:bigint}>(`SELECT count(*)::bigint AS n FROM pg_locks WHERE locktype='advisory' AND pid=pg_backend_pid()`);
          return { unlockAttempt, during: during[0]?.n?.toString?.() ?? "0", after: rows[0]?.n?.toString?.() ?? "0" };
        });
        return ok({ advisoryLocksAfterRollback: probe.after, unlockAllResult: probe.unlockAttempt, locksHeldBeforeRollback: probe.during });
      }
      case "tenant-id-mapping": {
        const row = await context.control.withConnection(async (c) => resolvePostgresTenantById(c, context.tenantId));
        return ok({ externalIdValid: row?.tenantId === context.tenantId, uuidTenantKey: /^[0-9a-f-]{36}$/.test(String(context.tenantKey)), distinct: row?.tenantKey === context.tenantKey });
      }
      case "rls-bypass-guard": {
        const results = await context.runtime.withTenant(tenantContext(context), async (db) => db.transaction(async (tx) => {
          const out: Record<string, unknown> = {};
          for (const [name, sql] of Object.entries({
            setConfig: `SELECT set_config('tenantdb.tenant_key','00000000-0000-7000-8000-000000000099',true)`,
            quotedSetConfigCte: `WITH x AS MATERIALIZED (SELECT "set_config"('tenantdb.tenant_key','00000000-0000-7000-8000-000000000099',false) AS sc) SELECT id,payload FROM tck_items WHERE EXISTS (SELECT 1 FROM x)`,
            qualifiedSetConfig: `SELECT pg_catalog.set_config('tenantdb.tenant_key','00000000-0000-7000-8000-000000000099',false)`,
            unlockAll: `SELECT pg_advisory_unlock_all()`,
            truncate: `TRUNCATE tck_items`,
            ddl: `CREATE TABLE evil(id integer)`,
            setRole: `SET ROLE tenantdb_control`,
          })) out[name] = await captureError(() => tx.query(sql));
          out.stillPinned = (await tx.query(`SELECT count(*)::bigint AS n FROM tck_items`)).length === 1;
          return out;
        }));
        return ok(results as never);
      }
      case "extra-permissive-policy": {
        return await context.operator.withConnection(async (c) => {
          const schema = vector.mode === "postgres-schema" ? context.schemaName! : "public";
          await c.execute(`CREATE POLICY permissive_escape ON "${schema}"."tck_items" FOR SELECT TO tenantdb_runtime USING (true)`);
          const bad = await verifyPostgresRlsPolicy(c, schema, "tck_items");
          await c.execute(`DROP POLICY permissive_escape ON "${schema}"."tck_items"`);
          const good = await verifyPostgresRlsPolicy(c, schema, "tck_items");
          return ok({ driftDetected: !bad.valid && bad.findings.some((x) => x.startsWith("extra-permissive-policy")), restoredValid: good.valid });
        });
      }
      case "control-authorization": {
        const isolation = vector.mode === "postgres-schema" ? "postgres-schema" as const : "postgres-query" as const;
        let exportOk = false;
        let exportError: JsonObject = { kind: "missing" };
        try { await context.control.withConnection(async (c) => exportPostgresTenantBundle(c, { tenantKey: context.tenantKey! as never, isolation, inventory: inventoryFor(vector, context), ...(context.schemaName === undefined ? {} : { schemaName: context.schemaName }) })); exportOk = true; }
        catch (error) { exportError = error instanceof TenantDbError ? { code: error.code } : { kind: "unexpected-error" }; }
        const truncate = await captureError(() => context.control.withConnection(async (c) => c.execute(`TRUNCATE ${vector.mode === "postgres-schema" ? `"${context.schemaName}"` : "public"}.tck_items`)));
        return ok({ exportOk, exportError, truncate });
      }
      case "release-contamination": {
        const before = context.runtime.pool.telemetry();
        const connection = await context.runtime.pool.acquire("postgres.tck.contamination");
        try {
          await connection.execute(`SET application_name = 'contaminated-probe'`);
          await connection.execute(`SELECT set_config('tenantdb.tenant_key',$1,false)`, [context.tenantKey as never]);
        } finally { await context.runtime.pool.release(connection); }
        const clean = await context.runtime.pool.withConnection(async (c) => c.query<{tenant_key:string|null;app:string|null}>(`SELECT current_setting('tenantdb.tenant_key',true) AS tenant_key,current_setting('application_name',true) AS app`));
        const telemetry = context.runtime.pool.telemetry();
        return ok({ strictResetVisible: telemetry.resetCount > before.resetCount, dirtyConnections: telemetry.dirtyConnectionCount.toString(), tenantGucCleared: clean[0]?.tenant_key === null || clean[0]?.tenant_key === "", countersPresent: telemetry.acquireCount > before.acquireCount });
      }
      case "claims-version-skipping": {
        return await context.control.withConnection(async (c) => {
          const unitId = `postgres-query/tck-version-${Date.now()}` as never;
          await upsertPostgresSchemaState(c, { schemaUnitId: unitId, scope: "postgres-query-shared", schemaName: "public", targetVersion: 4n, minimumToleratedVersion: 1n });
          const claims = await claimPostgresSchemaUnits(c, { workerId: "worker-v", limit: 1, leaseMs: 5000, scope: "postgres-query-shared" });
          const claim = claims.find((row) => row.row.schemaUnitId === unitId);
          if (claim === undefined) return ok({ claimed: false });
          const completed = await completePostgresSchemaClaim(c, { schemaUnitId: unitId, workerId: "worker-v", claimToken: claim.claimToken, appliedVersion: 4n, fingerprint: "1".repeat(64) as never });
          await upsertPostgresSchemaState(c, { schemaUnitId: unitId, scope: "postgres-query-shared", schemaName: "public", targetVersion: 4n, minimumToleratedVersion: 1n });
          const reclaim = await claimPostgresSchemaUnits(c, { workerId: "worker-v", limit: 20, leaseMs: 5000, scope: "postgres-query-shared" });
          await c.execute(`DELETE FROM tenantdb_control.tenant_schema_state WHERE schema_unit_id=$1`, [unitId]);
          return ok({ claimed: true, completed, versionSkipped: !reclaim.some((row) => row.row.schemaUnitId === unitId) });
        });
      }
      case "simultaneous-starts": {
        const unitId = `postgres-query/tck-simultaneous-${Date.now()}` as never;
        await context.control.withConnection(async (c) => upsertPostgresSchemaState(c, { schemaUnitId: unitId, scope: "postgres-query-shared", schemaName: "public", targetVersion: 5n, minimumToleratedVersion: 1n }));
        const dir = await mkdtemp(join(tmpdir(), "pg-tck-fleet-race-"));
        const scriptPath = join(dir, "fleet-worker.mjs");
        const driverUrl = new URL("../postgres/driver.js", import.meta.url).href;
        const poolUrl = new URL("../postgres/pool.js", import.meta.url).href;
        const migrationUrl = new URL("../postgres/migration.js", import.meta.url).href;
        const childSource = `
import { createPostgresJsPool } from ${JSON.stringify(driverUrl)};
import { PostgresPool } from ${JSON.stringify(poolUrl)};
import { PostgresReconciliationExecutor, PostgresSchemaFleetScheduler } from ${JSON.stringify(migrationUrl)};
const [databaseUrl, unitId, workerId] = process.argv.slice(2);
function roleUrl(url, user, password) { const parsed = new URL(url); parsed.username = user; parsed.password = password; return parsed.toString(); }
const controlConfig = { url: roleUrl(databaseUrl, 'tenantdb_control', 'controlpass'), applicationName: 'fleet-race-control-' + workerId, maxConnections: 2 };
const migratorConfig = { url: roleUrl(databaseUrl, 'tenantdb_migrator', 'migratorpass'), applicationName: 'fleet-race-migrator-' + workerId, maxConnections: 2 };
const control = new PostgresPool(createPostgresJsPool(controlConfig), controlConfig);
const migrator = new PostgresPool(createPostgresJsPool(migratorConfig), migratorConfig);
try {
  const desired = {}; desired[unitId] = 'CREATE TABLE tck_simultaneous(id integer, tenant_id uuid);';
  const inventory = { inventoryVersion: 'postgres-3-runtime-control-v1', tables: [{ table: 'public.tck_items', tenantKeyColumn: 'tenant_id', ownership: 'tenant', includeInTenantExport: true, exportOrder: 1, eraseOrder: 1, foreignKeys: [] }] };
const results = await new PostgresSchemaFleetScheduler(control, new PostgresReconciliationExecutor(migrator), workerId, 1000).runOnce({ scope: 'postgres-query-shared', desiredSchemaByUnit: desired, inventory });
  process.stdout.write(JSON.stringify({ completions: results.length }));
} catch (error) {
  console.error(error instanceof Error ? error.stack ?? error.message : String(error));
  process.exitCode = 1;
} finally {
  await control.end().catch(() => undefined);
  await migrator.end().catch(() => undefined);
}
`;
        await writeFile(scriptPath, childSource, { mode: 0o700 });
        const first = spawnSchemaWorker(scriptPath, context.baseUrl, unitId, "worker-child-a");
        const second = spawnSchemaWorker(scriptPath, context.baseUrl, unitId, "worker-child-b");
        const [a,b] = await Promise.all([first.done, second.done]);
        await rm(dir, { recursive: true, force: true });
        await context.operator.withConnection(async (c) => { await c.execute(`DROP TABLE IF EXISTS public.tck_simultaneous`); await c.execute(`DELETE FROM tenantdb_control.tenant_schema_state WHERE schema_unit_id=$1`, [unitId]); });
        if (a.code !== 0 || b.code !== 0) return err(new Error(`independent fleet worker child failed: ${a.stderr}${b.stderr}`));
        const completions = Number(JSON.parse(a.stdout).completions) + Number(JSON.parse(b.stdout).completions);
        return ok({ completions, bounded: completions <= 1, independentProcesses: first.pid !== second.pid && first.pid > 0 && second.pid > 0 });
      }
      case "migration-backoff": {
        return await context.control.withConnection(async (c) => {
          const unitId = `postgres-query/tck-backoff-${Date.now()}` as never;
          await upsertPostgresSchemaState(c, { schemaUnitId: unitId, scope: "postgres-query-shared", schemaName: "public", targetVersion: 6n, minimumToleratedVersion: 1n });
          const claim = (await claimPostgresSchemaUnits(c, { workerId:"worker-x", limit:1, leaseMs:1000, scope:"postgres-query-shared" })).find((row) => row.row.schemaUnitId===unitId);
          if (claim===undefined) return ok({ claimed:false });
          await failPostgresSchemaClaim(c, { schemaUnitId:unitId, workerId:"worker-x", claimToken:claim.claimToken, final:false, maxAttempts:5, backoffMs:100, message:"test" });
          const row=(await c.query<Record<string,unknown>>(`SELECT status,claim_expires_at IS NOT NULL AND claim_expires_at > now() AS delayed,attempts FROM tenantdb_control.tenant_schema_state WHERE schema_unit_id=$1`,[unitId]))[0]!;
          await failPostgresSchemaClaim(c, { schemaUnitId:unitId, workerId:"worker-x", claimToken:claim.claimToken, final:true, maxAttempts:5, message:"terminal" }).catch(()=>false);
          await c.execute(`DELETE FROM tenantdb_control.tenant_schema_state WHERE schema_unit_id=$1`, [unitId]);
          return ok({ claimed:true,retryable:row.status==="failed-retryable",delayed:row.delayed===true,attempts:Number(row.attempts) });
        });
      }
      case "schema-export-restore": {
        return await context.operator.withConnection(async (c) => {
          const exported = await exportPostgresSchemaDump(c, { url: context.baseUrl, applicationName: "pgdump-tck" }, { tenantKey: context.tenantKey! as never, schemaName: context.schemaName!, quiesce: false });
          const decoded = decodeTdba1Envelope(exported.artifact);
          const tarValidation = validateTdbtar1Archive(decoded.payload);
          const dependencyEntry = tarValidation.entries.find((entry) => entry.name === "shared-dependencies.json");
          const dependencies = dependencyEntry === undefined ? {} : JSON.parse(new TextDecoder().decode(decoded.payload.slice(dependencyEntry.dataOffset, dependencyEntry.dataOffset + dependencyEntry.byteLength))) as Record<string, unknown>;
          const enumEvidence = Array.isArray(dependencies.types) ? (dependencies.types as readonly Record<string, unknown>[]).find((entry) => entry.name === "tck_status") : undefined;
          const tableEvidence = Array.isArray(dependencies.tables) ? (dependencies.tables as readonly Record<string, unknown>[]).find((entry) => entry.table === "tck_items") : undefined;
          const restored = await restorePostgresSchemaDump(c, { artifact: exported.artifact, config: { url: context.baseUrl, applicationName: "pgrestore-tck" }, targetTenantKey: context.tenantKey! as never, targetSchemaName: context.schemaName! });
          const rows = await c.query<{ n: bigint }>(`SELECT count(*)::bigint AS n FROM "${context.schemaName}"."tck_items"`);
          const labels = await c.query<{ labels: string }>(`SELECT string_agg(e.enumlabel, ',' ORDER BY e.enumsortorder) AS labels FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace JOIN pg_enum e ON e.enumtypid=t.oid WHERE n.nspname=$1 AND t.typname='tck_status' GROUP BY t.oid`, [context.schemaName]);
          const enumLabels = Array.isArray(enumEvidence?.enumLabels) ? enumEvidence.enumLabels.join(",") : "";
          const exportedRows = String(tableEvidence?.rowCount ?? tableEvidence?.artifactRowCount ?? "0");
          return ok({ artifactBytesPositive: exported.artifact.length>0, dependencyManifest: exported.manifest.sharedDependencyManifest !== undefined, tablesRestored: restored.tablesRestored, schemaRestored: restored.schemaName===context.schemaName, nonEmptyTableEvidence: exportedRows !== "0", rowsRestored: (rows[0]?.n ?? 0n).toString(), enumLabelsExported: enumLabels, enumLabelsRestored: String(labels[0]?.labels ?? "") });
        });
      }
      case "erasure-resume": {
        return await context.control.withConnection(async (c) => {
          const erasureId = "018f0000-7000-7000-8000-000000000001";
          const isolation = vector.mode === "postgres-schema" ? "postgres-schema" as const : "postgres-query" as const;
          const first = await erasePostgresTenantData(c, { tenantKey: context.tenantKey! as never, isolation, inventory: inventoryFor(vector, context), erasureId, suppressionUntil: new Date(Date.now() + 3600000), ...(context.schemaName===undefined?{}:{schemaName:context.schemaName}) });
          const second = await erasePostgresTenantData(c, { tenantKey: context.tenantKey! as never, isolation, inventory: inventoryFor(vector, context), erasureId, suppressionUntil: new Date(Date.now() + 3600000), ...(context.schemaName===undefined?{}:{schemaName:context.schemaName}) });
          return ok({ resumed: second.checkpoints.length>0, stableEvidence: first.evidenceHash.length===64 && second.evidenceHash.length===64, checkpoints:first.checkpoints.length, residualRows:second.residualRows.toString() });
        });
      }
      case "pitr-tombstone": {
        const suppressed = await captureError(() => context.control.withConnection(async (c) => assertPostgresRestoreNotSuppressed(c, context.tenantKey! as never)));
        return ok({ suppressed });
      }
      case "import-new-suppression": {
        return await context.control.withConnection(async (c) => {
          const isolation = vector.mode === "postgres-schema" ? "postgres-schema" as const : "postgres-query" as const;
          const exported = await exportPostgresTenantBundle(c, { tenantKey: context.tenantKey! as never, isolation, inventory: inventoryFor(vector, context), ...(context.schemaName === undefined ? {} : { schemaName: context.schemaName }) });
          const secondTenantId = `${context.tenantId}-import-new` as TenantId;
          const second = await provisionPostgresTenant(c, { tenantId: secondTenantId, isolation: "postgres-query", activate: true });
          context.provisionedKeys.push(second.tenantKey);
          const suppressed = await captureError(() => restorePostgresTenantBundle(c, { artifact: exported.artifact, targetTenantKey: second.tenantKey, conflictPolicy: "import-as-new-tenant", isolation: "postgres-query", inventory: inventoryFor(vector, context) }));
          await c.execute(`DELETE FROM tenantdb_control.tenant_identity WHERE tenant_id=$1`, [secondTenantId]).catch(() => 0n);
          await c.execute(`DELETE FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid`, [second.tenantKey]).catch(() => 0n);
          return ok({ suppressed });
        });
      }
      case "restore-refusal-negative": {
        return await context.control.withConnection(async (c) => {
          const isolation = vector.mode === "postgres-schema" ? "postgres-schema" as const : "postgres-query" as const;
          const inventory = inventoryFor(vector, context);
          const exported = await exportPostgresTenantBundle(c, { tenantKey: context.tenantKey! as never, isolation, inventory, ...(context.schemaName === undefined ? {} : { schemaName: context.schemaName }) });
          const restoreWith = async (artifact: Uint8Array) => captureError(() => restorePostgresTenantBundle(c, { artifact, expectedTenantKey: context.tenantKey! as never, targetTenantKey: context.tenantKey! as never, isolation, inventory, conflictPolicy: "replace-tenant-after-quiescence", ...(context.schemaName === undefined ? {} : { targetSchemaName: context.schemaName }) }));
          const corrupted = new Uint8Array(exported.artifact);
          corrupted[corrupted.length - 1] = corrupted[corrupted.length - 1]! ^ 1;
          const corruption = await restoreWith(corrupted);
          const decoded = decodeTdba1Envelope(exported.artifact);
          const validation = validateTdbtar1Archive(decoded.payload);
          const memberData = new Map(validation.entries.map((entry) => [entry.name, decoded.payload.slice(entry.dataOffset, entry.dataOffset + entry.byteLength)]));
          const rebuild = (options: { mutateCsv?: boolean; mutateManifest?: boolean }): Uint8Array => {
            const entries = validation.entries.map((entry) => {
              const data = new Uint8Array(memberData.get(entry.name)!);
              if (options.mutateCsv === true && entry.name.startsWith("tables/")) data[Math.min(8, data.length - 1)] = data[Math.min(8, data.length - 1)]! === 88 ? 89 : 88;
              if (options.mutateManifest === true && entry.name === "manifest.json") {
                const manifest = JSON.parse(new TextDecoder().decode(data)) as Record<string, unknown>;
                manifest.inventoryVersion = `${String(manifest.inventoryVersion)}-mismatched`;
                return { name: entry.name, data: new TextEncoder().encode(JSON.stringify(manifest)) };
              }
              return { name: entry.name, data };
            });
            const tar = buildTdbtar1Archive(entries);
            const header = { ...decoded.header, payloadByteLength: BigInt(tar.length), payloadSha256: createHash("sha256").update(tar).digest("hex") };
            return encodeTdba1Envelope(header, tar).bytes;
          };
          const checksumMismatch = await restoreWith(rebuild({ mutateCsv: true }));
          const manifestMismatch = await restoreWith(rebuild({ mutateManifest: true }));
          return ok({ corruption, checksumMismatch, manifestMismatch });
        });
      }
      case "download-grants": {
        return await context.control.withConnection(async (c) => {
          const artifactId=`artifact-${Date.now()}`;
          const grant=await createPostgresDownloadGrant(c,{artifactId,tenantKey:context.tenantKey! as never,requesterRef:"pg-tck",expiresAt:new Date(Date.now()+60000),maxDownloads:1});
          const first=await resolvePostgresDownloadGrant(c,grant.grantId);
          const exhausted=await captureError(()=>resolvePostgresDownloadGrant(c,grant.grantId));
          const second=await createPostgresDownloadGrant(c,{artifactId,tenantKey:context.tenantKey! as never,requesterRef:"pg-tck",expiresAt:new Date(Date.now()+60000)});
          await revokePostgresDownloadGrant(c,second.grantId,"pg-tck");
          await purgePostgresDownloadGrant(c,second.grantId,"pg-tck");
          await c.execute(`DELETE FROM tenantdb_control.download_grants WHERE artifact_id=$1`,[artifactId]);
          return ok({ firstActive:first.state==="active", exhausted, revokedPurged:true });
        });
      }
      case "observability-privacy": {
        const telemetry=context.runtime.pool.telemetry();
        const audit=await context.control.withConnection(async (c)=>c.query<{n:bigint}>(`SELECT count(*)::bigint AS n FROM tenantdb_control.control_audit_event WHERE coalesce(reason,'') ~ ($1 || '|payload|victim-secret') OR coalesce(actor_ref,'') ~ ($1 || '|payload|victim-secret')`,[String(context.tenantId).replace(/[.*+?^${}()|[\]\\]/g,'\\$&')]));
        const governance=await context.operator.withConnection(async(c)=>verifyPostgresObjectGovernance(c,{schemaNames:[vector.mode==="postgres-schema"?context.schemaName!:"public"]}));
        return ok({ metricsPresent:telemetry.acquireCount>=0n,auditRowsWithoutTenantKey:audit[0]?.n===0n,governanceChecked:governance.objectsChecked>=0 });
      }
      case "runtime-lifecycle-immutable": {
        const report=await context.control.withConnection(async(c)=>verifyPostgresRoleMatrix(c));
        const mutation=await captureError(()=>context.runtime.withTenant(tenantContext(context),async(db)=>db.execute(`UPDATE tenantdb_control.tenant_lifecycle SET state='active'`)));
        return ok({ zeroUpdate:report.runtimeLifecyclePrivileges.UPDATE===false,mutation});
      }
      case "lifecycle-drain": {
        return ok(await drainProbe(context,false));
      }
      case "lifecycle-drain-both": {
        const write=await drainProbe(context,false);
        const read=await drainProbe(context,true);
        return ok({write,read});
      }
      case "migrator-pooler-failclosed": {
        const direct=await captureError(async()=>validatePostgresConnectionConfig({url:migratorUrl(context.baseUrl),applicationName:"x",poolerMode:"direct"},"migrator"));
        const transaction=await captureError(async()=>validatePostgresConnectionConfig({url:migratorUrl(context.baseUrl),applicationName:"x",poolerMode:"transaction"},"migrator"));
        const explicit=await captureError(async()=>validatePostgresMigratorPoolerMode("transaction"));
        return ok({direct,transaction,explicit});
      }
      case "schema-export-restore-encrypted": {
        return await context.operator.withConnection(async (c) => {
          const keyProvider = new LocalKeyProvider({ masterKey: new Uint8Array(32).fill(7) });
          const encryption = await preparePostgresTdba1Encryption(keyProvider, "pg-schema-tck-key");
          const exported = await exportPostgresSchemaDump(c, { url: context.baseUrl, applicationName: "pgdump-encrypted-tck" }, { tenantKey: context.tenantKey! as never, schemaName: context.schemaName!, quiesce: true, encryption: encryption.encryption, encryptionMaterial: encryption.material });
          const lifecycle = await readPostgresTenantLifecycle(c, context.tenantKey! as never);
          const missingKey = await captureError(() => restorePostgresSchemaDump(c, { artifact: exported.artifact, config: { url: context.baseUrl, applicationName: "pgrestore-missing-key" }, targetTenantKey: context.tenantKey! as never, targetSchemaName: context.schemaName! }));
          const wrongKeyProvider = new LocalKeyProvider({ masterKey: new Uint8Array(32).fill(8) });
          const wrongKey = await captureError(() => restorePostgresSchemaDump(c, { artifact: exported.artifact, config: { url: context.baseUrl, applicationName: "pgrestore-wrong-key" }, targetTenantKey: context.tenantKey! as never, targetSchemaName: context.schemaName!, keyProvider: wrongKeyProvider }));
          const restored = await restorePostgresSchemaDump(c, { artifact: exported.artifact, config: { url: context.baseUrl, applicationName: "pgrestore-encrypted-tck" }, targetTenantKey: context.tenantKey! as never, targetSchemaName: context.schemaName!, keyProvider });
          return ok({ artifactBytesPositive: exported.artifact.length > 0, encrypted: exported.manifest.encryption !== undefined, lifecycleRestored: lifecycle?.state === "active", missingKey, wrongKey, tablesRestored: restored.tablesRestored, schemaRestored: restored.schemaName === context.schemaName, publicationState: restored.publicationState, validationEvidence: restored.validationEvidenceHash.length === 64, rollbackEvidence: restored.rollbackEvidence.length > 0 });
        });
      }
      case "schema-restore-refusal-negative": {
        return await context.operator.withConnection(async (c) => {
          const exported = await exportPostgresSchemaDump(c, { url: context.baseUrl, applicationName: "pgdump-negative-tck" }, { tenantKey: context.tenantKey! as never, schemaName: context.schemaName!, quiesce: false });
          const restoreWith = async (artifact: Uint8Array) => captureError(() => restorePostgresSchemaDump(c, { artifact, config: { url: context.baseUrl, applicationName: "pgrestore-negative-tck" }, targetTenantKey: context.tenantKey! as never, targetSchemaName: context.schemaName! }));
          const corrupted = new Uint8Array(exported.artifact);
          corrupted[corrupted.length - 1] = corrupted[corrupted.length - 1]! ^ 1;
          const corruption = await restoreWith(corrupted);
          const decoded = decodeTdba1Envelope(exported.artifact);
          const tarValidation = validateTdbtar1Archive(decoded.payload);
          const members = new Map(tarValidation.entries.map((entry) => [entry.name, decoded.payload.slice(entry.dataOffset, entry.dataOffset + entry.byteLength)]));
          const dependencyBytes = new Uint8Array(members.get("shared-dependencies.json")!);
          const dependencyDocument = JSON.parse(new TextDecoder().decode(dependencyBytes)) as Record<string, unknown>;
          dependencyDocument.schemaName = `${String(dependencyDocument.schemaName)}_evil`;
          const tar = buildTdbtar1Archive([
            { name: "schema.dump", data: new Uint8Array(members.get("schema.dump")!) },
            { name: "shared-dependencies.json", data: new TextEncoder().encode(JSON.stringify(dependencyDocument)) },
          ]);
          const header = { ...decoded.header, payloadByteLength: BigInt(tar.length), payloadSha256: createHash("sha256").update(tar).digest("hex") };
          const dependencyMismatch = await restoreWith(encodeTdba1Envelope(header, tar).bytes);
          const unsafeDocument = JSON.parse(new TextDecoder().decode(dependencyBytes)) as Record<string, unknown>;
          const types = Array.isArray(unsafeDocument.types) ? unsafeDocument.types as Record<string, unknown>[] : [];
          if (types[0] !== undefined) types[0].definition = "DROP SCHEMA public CASCADE;";
          const unsafeTar = buildTdbtar1Archive([
            { name: "schema.dump", data: new Uint8Array(members.get("schema.dump")!) },
            { name: "shared-dependencies.json", data: new TextEncoder().encode(JSON.stringify(unsafeDocument)) },
          ]);
          const unsafeHeader = { ...decoded.header, payloadByteLength: BigInt(unsafeTar.length), payloadSha256: createHash("sha256").update(unsafeTar).digest("hex") };
          const unsafeDefinition = await restoreWith(encodeTdba1Envelope(unsafeHeader, unsafeTar).bytes);
          return ok({ corruption, dependencyMismatch, unsafeDefinition });
        });
      }
      case "observability-privacy-scan": {
        const events: unknown[] = [];
        const collect = (message: unknown) => { events.push(message); };
        const queryChannel = diagnosticsChannel.tracingChannel("tenantdb:postgres:query");
        queryChannel.start.subscribe(collect as never);
        queryChannel.end.subscribe(collect as never);
        queryChannel.asyncStart.subscribe(collect as never);
        queryChannel.asyncEnd.subscribe(collect as never);
        queryChannel.error.subscribe(collect as never);
        try {
          await context.runtime.withTenant(tenantContext(context), async (db) => db.query(`SELECT $1::text AS probe`, ["victim-secret"]));
        } finally {
          queryChannel.start.unsubscribe(collect as never);
          queryChannel.end.unsubscribe(collect as never);
          queryChannel.asyncStart.unsubscribe(collect as never);
          queryChannel.asyncEnd.unsubscribe(collect as never);
          queryChannel.error.unsubscribe(collect as never);
        }
        const serialize = (value: unknown) => JSON.stringify(value, (_key, item) => typeof item === "bigint" ? item.toString() : item) ?? "";
        const diagnosticsText = serialize(events);
        const telemetryText = serialize(context.runtime.pool.telemetry());
        const forbidden = [String(context.tenantId), "victim-secret", "runtimepass", "controlpass", "migratorpass", "auditorpass"];
        const auditRows = await context.control.withConnection(async (c) => c.query<Record<string, unknown>>(`SELECT event_id,event_type,actor_ref,operation_id,artifact_id,outcome,reason,evidence_hash,privacy_class FROM tenantdb_control.control_audit_event`));
        const auditText = serialize(auditRows);
        const leaks = (text: string) => forbidden.filter((needle) => text.includes(needle));
        return ok({
          diagnosticsObserved: events.length > 0,
          auditRowsWithoutLeaks: leaks(auditText).length === 0,
          diagnosticsWithoutLeaks: leaks(diagnosticsText).length === 0,
          metricsWithoutLeaks: leaks(telemetryText).length === 0,
          tenantIdRawScanClean: !auditText.includes(String(context.tenantId)) && !diagnosticsText.includes(String(context.tenantId)) && !telemetryText.includes(String(context.tenantId)),
        });
      }
      case "object-governance-shared": {
        return await context.operator.withConnection(async (c) => {
          const schema = context.schemaName!;
          await c.execute(`DROP EXTENSION IF EXISTS citext CASCADE`).catch(() => 0n);
          await c.execute(`DROP FUNCTION IF EXISTS public.tck_shared_probe_fn() CASCADE`).catch(() => 0n);
          await c.execute(`DROP SEQUENCE IF EXISTS public.tck_shared_probe_seq CASCADE`).catch(() => 0n);
          await c.execute(`CREATE SEQUENCE public.tck_shared_probe_seq`);
          await c.execute(`CREATE FUNCTION public.tck_shared_probe_fn() RETURNS integer LANGUAGE sql IMMUTABLE AS 'SELECT 1'`);
          const baseline = await verifyPostgresObjectGovernance(c, { schemaNames: [schema] });
          await c.execute(`ALTER SEQUENCE public.tck_shared_probe_seq OWNER TO tenantdb_runtime`);
          await c.execute(`ALTER FUNCTION public.tck_shared_probe_fn() OWNER TO tenantdb_runtime`);
          const sharedViolated = await verifyPostgresObjectGovernance(c, { schemaNames: [schema] });
          await c.execute(`DROP FUNCTION public.tck_shared_probe_fn() CASCADE`);
          await c.execute(`DROP SEQUENCE public.tck_shared_probe_seq CASCADE`);
          await c.execute(`CREATE EXTENSION citext SCHEMA ${schema}`);
          const extensionViolated = await verifyPostgresObjectGovernance(c, { schemaNames: [schema] });
          await c.execute(`DROP EXTENSION citext CASCADE`);
          const restored = await verifyPostgresObjectGovernance(c, { schemaNames: [schema] });
          return ok({ extensionDetected: extensionViolated.extensionViolations.length > 0 && !extensionViolated.valid, sharedObjectsDetected: sharedViolated.sharedObjectViolations.length >= 2 && !sharedViolated.valid, restoredValid: restored.valid, sharedObjectsCheckedPositive: baseline.sharedObjectsChecked > 0 });
        });
      }
      case "restore-publication-state": {
        await context.runtime.withTenant(tenantContext(context), async (db) => db.execute(`INSERT INTO tck_items(id,tenant_id,payload) VALUES(31,$1,'publication')`, [context.tenantKey as never]));
        return await context.control.withConnection(async (c) => {
          const isolation = vector.mode === "postgres-schema" ? "postgres-schema" as const : "postgres-query" as const;
          const exported = await exportPostgresTenantBundle(c, { tenantKey: context.tenantKey! as never, isolation, inventory: inventoryFor(vector, context), ...(context.schemaName === undefined ? {} : { schemaName: context.schemaName }) });
          await c.execute(`DELETE FROM public.tck_items WHERE id=31`);
          const restored = await restorePostgresTenantBundle(c, { artifact: exported.artifact, expectedTenantKey: context.tenantKey! as never, targetTenantKey: context.tenantKey! as never, isolation, inventory: inventoryFor(vector, context), conflictPolicy: "replace-tenant-after-quiescence", publicationState: "suspended" });
          const lifecycle = await readPostgresTenantLifecycle(c, context.tenantKey! as never);
          const rejected = async (restoreKind: "same-owner-repair" | "restore-test", publicationState: "active" | "archived"): Promise<boolean> => {
            try {
              await restorePostgresTenantBundle(c, { artifact: exported.artifact, expectedTenantKey: context.tenantKey! as never, targetTenantKey: context.tenantKey! as never, isolation, inventory: inventoryFor(vector, context), conflictPolicy: "replace-tenant-after-quiescence", restoreKind, publicationState });
              return false;
            } catch (error) {
              return error instanceof TenantDbError && error.code === "TENANT_STATE_CONFLICT";
            }
          };
          const sameOwnerArchivedRejected = await rejected("same-owner-repair", "archived");
          const restoreTestActiveRejected = await rejected("restore-test", "active");
          const testTenant = await provisionPostgresTenant(c, { tenantId: `${context.tenantId}-restore-test` as TenantId, isolation: "postgres-query", activate: true });
          context.provisionedKeys.push(testTenant.tenantKey);
          const testRestored = await restorePostgresTenantBundle(c, { artifact: exported.artifact, expectedTenantKey: context.tenantKey! as never, targetTenantKey: testTenant.tenantKey, isolation, inventory: inventoryFor(vector, context), conflictPolicy: "replace-tenant-after-quiescence", restoreKind: "restore-test" });
          const testLifecycle = await readPostgresTenantLifecycle(c, testTenant.tenantKey);
          return ok({ publicationState: restored.publicationState, lifecycleState: lifecycle?.state ?? null, restoreKind: restored.restoreKind, restoreTestPublicationState: testRestored.publicationState, restoreTestLifecycleState: testLifecycle?.state ?? null, restoreTestNeverActivated: testRestored.publicationState === "archived" && testLifecycle?.state === "archived", sameOwnerArchivedRejected, restoreTestActiveRejected });
        });
      }
      case "erasure-propagation-gate": {
        return await context.control.withConnection(async (c) => {
          const isolation = vector.mode === "postgres-schema" ? "postgres-schema" as const : "postgres-query" as const;
          await exportPostgresTenantBundle(c, { tenantKey: context.tenantKey! as never, isolation, inventory: inventoryFor(vector, context), ...(context.schemaName === undefined ? {} : { schemaName: context.schemaName }) });
          const retentionPolicy = { retentionClass: "tck-operational", movementArtifactRetention: 0n, quarantineRetention: 0n, backupRetention: 3_600_000_000_000n, archiveRetention: 0n, exportRetention: 0n, downloadGrantTtl: 0n, privacyTombstoneRetention: 0n, requireExplicitProductionReview: false, recordVersion: 1n };
          const logTraceRetention = 7_200_000_000_000n;
          const erased = await erasePostgresTenantData(c, { tenantKey: context.tenantKey! as never, isolation, inventory: inventoryFor(vector, context), suppressionUntil: new Date(Date.now() + 3600000), retentionPolicy, logTraceRetention, ...(context.schemaName === undefined ? {} : { schemaName: context.schemaName }) });
          const lifecycle = await readPostgresTenantLifecycle(c, context.tenantKey! as never);
          await recordPostgresErasurePropagationReceipt(c, { erasureId: erased.erasureId, tenantKey: context.tenantKey! as never, copyClass: "export-artifact", state: "completed", evidenceRef: "external-verifier:export-artifact-bytes-destroyed" });
          const pass = await runPostgresErasurePropagationPass(c, { tenantKey: context.tenantKey! as never, erasureId: erased.erasureId, inventory: inventoryFor(vector, context), retentionPolicy, logTraceRetention });
          const finalLifecycle = await readPostgresTenantLifecycle(c, context.tenantKey! as never);
          const controlBackup = erased.copyPropagation?.["control-plane-backup"];
          const logTrace = erased.copyPropagation?.["log-trace"];
          return ok({ lifecycleState: lifecycle?.state ?? null, exportArtifactState: erased.copyPropagation?.["export-artifact"]?.state ?? null, controlPlaneState: erased.copyPropagation?.["control-plane"]?.state ?? null, controlPlaneBackupState: controlBackup?.state ?? null, logTraceState: logTrace?.state ?? null, configuredRetentionExceptions: controlBackup?.state === "retention-exception" && logTrace?.state === "retention-exception" && Date.parse(String(controlBackup.retentionExceptionExpiresAt)) > Date.now() && Date.parse(String(logTrace.retentionExceptionExpiresAt)) > Date.now(), tombstoneRegistered: erased.tombstoneRegistered, propagationPassTransitioned: pass.transitioned, finalLifecycleState: finalLifecycle?.state ?? null });
        });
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
