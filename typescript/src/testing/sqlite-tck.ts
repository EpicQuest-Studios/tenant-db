import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { readdir, readFile } from "node:fs/promises";
import { canonicalJson, parseJsonWithDuplicateDetection, type JsonObject, type JsonValue } from "../core/canonical-json.js";
import { TenantDbError } from "../core/errors.js";
import type { InstanceId, TenantId } from "../core/ids.js";
import { createStandaloneSqliteRuntime } from "../controlplane/standalone-sqlite.js";
import { machineReadableReportJson, type ConformanceVector, type MachineReadableTckReport, type TckResult, type VectorOutcome } from "./tck-runner.js";

function ok(value: JsonValue): TckResult { return { status: "ok", value }; }
function err(error: unknown): TckResult {
  if (error instanceof TenantDbError) return { status: "error", error: { code: error.code } };
  return { status: "error", error: { kind: "unexpected-error" } };
}
function eq(a: TckResult, b: TckResult): boolean { return canonicalJson(a as unknown as JsonValue) === canonicalJson(b as unknown as JsonValue); }

interface Context {
  standalone: ReturnType<typeof createStandaloneSqliteRuntime>;
  tenantId: TenantId;
  idempotencyKey: string;
  provisioned?: Awaited<ReturnType<ReturnType<typeof createStandaloneSqliteRuntime>["runtime"]["provisionTenant"]>>;
}

async function execute(operation: JsonObject, context: Context): Promise<TckResult> {
  const rt = context.standalone.runtime;
  try {
    switch (operation.op) {
      case "provision-and-inspect": {
        context.provisioned = await rt.provisionTenant({ tenantId: context.tenantId, actorRef: "sqlite-tck", reason: "conformance", targetSchemaVersion: 1n, desiredSchemaSql: "CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT, payload BLOB);" }, context.idempotencyKey);
        const inspection = await rt.withTenant(context.tenantId, async (db) => {
          const app = await db.query("PRAGMA application_id");
          const uv = await db.query("PRAGMA user_version");
          const tables = await db.query<{ name: string }>("SELECT name FROM sqlite_master WHERE type='table' AND name IN ('_tenant_db_identity','_tenant_db_schema_state') ORDER BY name");
          return { applicationId: String(Object.values(app[0] as object)[0]), userVersion: String(Object.values(uv[0] as object)[0]), tables: tables.map((r) => r.name) };
        });
        return ok({ tenantState: context.provisioned.tenant.state, placementState: context.provisioned.placement.state, ...inspection });
      }
      case "duplicate-provision": {
        const again = await rt.provisionTenant({ tenantId: context.tenantId, actorRef: "sqlite-tck", reason: "conformance", targetSchemaVersion: 1n }, context.idempotencyKey);
        return ok({ idempotent: again.databaseId === context.provisioned?.databaseId && again.operation.operationId === context.provisioned.operation.operationId, tenantState: again.tenant.state });
      }
      case "lifecycle-admission": {
        const provisioned = context.provisioned ?? await rt.provisionTenant({ tenantId: context.tenantId, actorRef: "sqlite-tck", reason: "conformance", targetSchemaVersion: 1n }, context.idempotencyKey);
        context.provisioned = provisioned;
        const suspended = await context.standalone.tenantDirectory.compareAndSwapTenant(provisioned.tenant.tenantKey, provisioned.tenant.recordVersion, { kind: "state-transition", targetState: "suspended", actorRef: "sqlite-tck", reason: "vector" });
        let suspendedCode = "";
        try { await rt.withTenant(context.tenantId, async () => undefined); } catch (error) { suspendedCode = error instanceof TenantDbError ? error.code : "unexpected"; }
        await context.standalone.tenantDirectory.compareAndSwapTenant(provisioned.tenant.tenantKey, suspended.recordVersion, { kind: "state-transition", targetState: "active", actorRef: "sqlite-tck", reason: "vector" });
        await rt.deleteTenant(context.tenantId, "vector", `delete-${context.idempotencyKey}`);
        let deletedCode = "";
        try { await rt.withTenant(context.tenantId, async () => undefined); } catch (error) { deletedCode = error instanceof TenantDbError ? error.code : "unexpected"; }
        return ok({ suspendedCode, deletedCode });
      }
      case "transactions-and-values": {
        context.provisioned = context.provisioned ?? await rt.provisionTenant({ tenantId: context.tenantId, actorRef: "sqlite-tck", reason: "conformance", targetSchemaVersion: 1n, desiredSchemaSql: "CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT, payload BLOB);" }, context.idempotencyKey);
        return ok(await rt.withTenant(context.tenantId, async (db) => {
          await db.execute("INSERT INTO items(id,name,payload) VALUES(?,?,?)", [9007199254740991n, "café", new Uint8Array([0,255])]);
          const rows = await db.query<{id:bigint;name:string;payload:Uint8Array}>("SELECT id,name,payload FROM items");
          let rollback = false;
          try { await db.transaction(async (tx) => { await tx.execute("INSERT INTO items(name) VALUES('rollback')"); throw new Error("rollback"); }); } catch { rollback = true; }
          const rollbackRows = await db.query("SELECT count(*) AS n FROM items WHERE name='rollback'");
          return { largeInteger: String(rows[0]!.id), unicode: rows[0]!.name, blobHex: Buffer.from(rows[0]!.payload).toString("hex"), rollback, rollbackCount: String((rollbackRows[0] as {n:bigint}).n) };
        }));
      }
      case "nested-savepoints": {
        return ok(await rt.withTenant(context.tenantId, async (db) => {
          await db.transaction(async (tx) => {
            await tx.execute("INSERT INTO items(name) VALUES('outer-sp')");
            try { await tx.transaction(async (nested) => { await nested.execute("INSERT INTO items(name) VALUES('inner-sp')"); throw new Error("nested"); }); } catch {}
          });
          const rows = await db.query<{name:string}>("SELECT name FROM items WHERE name LIKE '%-sp' ORDER BY name");
          return { names: rows.map((r) => r.name) };
        }));
      }
      case "reconcile-owned-objects": {
        context.provisioned = context.provisioned ?? await rt.provisionTenant({ tenantId: context.tenantId, actorRef: "sqlite-tck", reason: "conformance", targetSchemaVersion: 1n, desiredSchemaSql: "CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT, payload BLOB);" }, context.idempotencyKey);
        await rt.withTenant(context.tenantId, async (db) => {
          await db.execute("CREATE TABLE IF NOT EXISTS _repl_custom(id INTEGER)");
          await db.execute("CREATE TABLE IF NOT EXISTS _repl_vendor_evolved(id INTEGER)");
        });
        const result = await rt.reconcileTenantSchema(context.tenantId, { desiredSql: "CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT, payload BLOB);", targetSchemaVersion: 1n, verifyOnly: true });
        return ok({ differenceCount: result.differenceCount, outcome: result.outcome });
      }
      default: throw new TypeError(`unknown sqlite-1 operation ${String(operation.op)}`);
    }
  } catch (error) { return err(error); }
}

export async function runSqliteVector(vector: ConformanceVector): Promise<VectorOutcome> {
  const storageRoot = mkdtempSync(path.join(tmpdir(), "tenant-db-sqlite1-tck-"));
  const owned = Array.isArray(vector.setup.replicationOwnedObjects) ? vector.setup.replicationOwnedObjects as JsonObject[] : [];
  const standalone = createStandaloneSqliteRuntime({
    storageRoot, instanceId: "sqlite-tck" as InstanceId, executionMode: vector.setup.executionMode === "worker" ? "worker" : "direct",
    replicationAdapter: { ownedObjects: async () => ({ objects: owned }) },
  });
  const context: Context = { standalone, tenantId: String(vector.setup.tenantId ?? "sqlite-tck-tenant") as TenantId, idempotencyKey: `sqlite-tck-${vector.id}` };
  const operations = [];
  try {
    for (let i = 0; i < vector.operations.length; i++) {
      const actual = await execute(vector.operations[i]!, context);
      const expected = (vector.expected.results as TckResult[])[i]!;
      operations.push({ index: i, operation: String(vector.operations[i]!.op), status: eq(actual, expected) ? "pass" as const : "fail" as const, actual, expected });
    }
  } finally {
    await standalone.runtime.close().catch(() => undefined);
    rmSync(storageRoot, { recursive: true, force: true });
  }
  return { vectorId: vector.id, status: operations.every((o) => o.status === "pass") ? "pass" : "fail", operations };
}

export async function runSqliteVectorDirectory(directory: string): Promise<MachineReadableTckReport> {
  const outcomes: VectorOutcome[] = [];
  for (const name of (await readdir(directory)).filter((n) => n.endsWith(".json")).sort()) {
    const parsed = parseJsonWithDuplicateDetection(await readFile(path.join(directory, name), "utf8"));
    for (const document of Array.isArray(parsed) ? parsed : [parsed]) outcomes.push(await runSqliteVector(document as unknown as ConformanceVector));
  }
  outcomes.sort((left, right) => left.vectorId.localeCompare(right.vectorId));
  const passed = outcomes.filter((o) => o.status === "pass").length;
  return { reportVersion: 1, phase: "sqlite-1", status: passed === outcomes.length ? "pass" : "fail", vectorCount: outcomes.length, passed, failed: outcomes.length - passed, skipped: 0, outcomes };
}

export function sqlite1MachineReadableReportJson(report: MachineReadableTckReport): string {
  return machineReadableReportJson(report);
}
