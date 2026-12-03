import { createHash, randomUUID } from "node:crypto";
import { parseTenantKey, type TenantKey } from "../core/ids.js";
import type { PostgresLowLevelConnection } from "./driver.js";
import { registerPostgresErasureTombstone, quiescePostgresTenant } from "./control.js";
import { postgresError, quotePostgresIdentifier, quotePostgresQualifiedName } from "./keys.js";
import { discoverPostgresTenantTables, type PostgresTableExportSpec } from "./artifacts.js";
import type { PostgresErasureResult, PostgresIsolationMode } from "./types.js";

export async function erasePostgresTenantData(
  connection: PostgresLowLevelConnection,
  input: {
    tenantKey: TenantKey;
    isolation: PostgresIsolationMode;
    schemaName?: string;
    scope?: "tenant" | "data-subject";
    dataSubjectColumn?: string;
    dataSubjectRef?: string;
    tables?: readonly PostgresTableExportSpec[];
    suppressionUntil?: Date;
  },
): Promise<PostgresErasureResult> {
  const tenantKey = parseTenantKey(input.tenantKey);
  const scope = input.scope ?? "tenant";
  const erasureId = randomUUID();
  const tables = [...(input.tables ?? await discoverPostgresTenantTables(connection, input.isolation, input.schemaName))]
    .sort((a, b) => a.eraseOrder - b.eraseOrder || `${a.schemaName}.${a.tableName}`.localeCompare(`${b.schemaName}.${b.tableName}`));
  if (scope === "data-subject" && (input.dataSubjectColumn === undefined || input.dataSubjectRef === undefined)) {
    throw postgresError("RESTORE_FAILED", "postgres.erasure.erase", "data-subject erasure requires a pseudonymous subject reference and column", false);
  }
  if (scope === "tenant") {
    await quiescePostgresTenant(connection, { tenantKey, targetState: "erasing", op: "postgres.erasure.quiesce" });
  }
  await connection.execute("BEGIN");
  try {
    const results: { table: string; rowsAffected: bigint }[] = [];
    for (const table of tables) {
      const target = quotePostgresQualifiedName(table.schemaName, table.tableName);
      let count: bigint;
      if (scope === "tenant") {
        count = input.isolation === "postgres-query" && table.tenantKeyColumn !== undefined
          ? await connection.execute(`DELETE FROM ${target} WHERE ${quotePostgresIdentifier(table.tenantKeyColumn)}=$1::uuid`, [tenantKey])
          : await connection.execute(`DELETE FROM ${target}`);
      } else {
        count = input.isolation === "postgres-query" && table.tenantKeyColumn !== undefined
          ? await connection.execute(`DELETE FROM ${target} WHERE ${quotePostgresIdentifier(table.tenantKeyColumn)}=$1::uuid AND ${quotePostgresIdentifier(input.dataSubjectColumn!)}=$2`, [tenantKey, input.dataSubjectRef])
          : await connection.execute(`DELETE FROM ${target} WHERE ${quotePostgresIdentifier(input.dataSubjectColumn!)}=$1`, [input.dataSubjectRef]);
      }
      const qualified = `${table.schemaName}.${table.tableName}`;
      results.push({ table: qualified, rowsAffected: count });
      await connection.execute(`INSERT INTO tenantdb_control.erasure_checkpoints(erasure_id,tenant_key,schema_name,table_name,rows_affected) VALUES($1::uuid,$2::uuid,$3,$4,$5) ON CONFLICT DO NOTHING`, [erasureId, tenantKey, table.schemaName, table.tableName, count.toString()]);
    }
    const evidence = createHash("sha256").update(JSON.stringify({ erasureId, tenantKey, scope, results: results.map((row) => [row.table, row.rowsAffected.toString()]) })).digest("hex");
    await registerPostgresErasureTombstone(connection, {
      tenantKey,
      scope,
      ...(input.dataSubjectRef === undefined ? {} : { dataSubjectRef: input.dataSubjectRef }),
      suppressionRequiredUntil: input.suppressionUntil ?? new Date(Date.now() + 30 * 24 * 3600 * 1000),
      evidenceHash: evidence,
    });
    if (scope === "tenant") {
      await connection.execute(`UPDATE tenantdb_control.tenant_lifecycle SET state='erased',record_version=record_version+1,updated_at=now() WHERE tenant_key=$1::uuid`, [tenantKey]);
    }
    await connection.execute("COMMIT");
    const rowsAffected = results.reduce((sum, row) => sum + row.rowsAffected, 0n);
    return {
      erasureId,
      tenantKey,
      scope,
      rowsAffected,
      residualRows: 0n,
      checkpoints: results.map((row) => ({ erasureId, schemaName: row.table.split(".")[0] ?? "", tableName: row.table.split(".").slice(1).join("."), rowsAffected: row.rowsAffected, completedAt: new Date() })),
      tombstoneRegistered: true,
      evidenceHash: evidence,
    };
  } catch (error) {
    await connection.execute("ROLLBACK").catch(() => 0n);
    throw error;
  }
}
