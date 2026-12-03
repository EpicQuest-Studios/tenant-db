import { createHash } from "node:crypto";
import { createUuidV7, parseTenantKey, type TenantKey } from "../core/ids.js";
import { canonicalJson } from "../core/canonical-json.js";
import type { CopyPropagation, TenantDataInventory } from "../core/records.js";
import type { PostgresLowLevelConnection } from "./driver.js";
import { emitPostgresControlAuditEvent, quiescePostgresTenant, registerPostgresErasureTombstone } from "./control.js";
import { resolvePostgresInventoryTables } from "./artifacts.js";
import { postgresError, quotePostgresIdentifier, quotePostgresQualifiedName } from "./keys.js";
import type { PostgresErasureResult, PostgresIsolationMode } from "./types.js";

function propagation(now: string, catalogedArtifacts: bigint): CopyPropagation {
  // Truthfulness is mandatory: only the primary rows verified residual-free in this
  // database are completed. Cataloged artifacts have been marked purge-pending, but
  // object-store/deletion completion is external and unverified here. External copy
  // classes are never forged as completed.
  const retentionUntil = new Date(Date.now() + 30 * 24 * 3600 * 1000).toISOString();
  return {
    primary: { state: "completed", updatedAt: now as never },
    "transfer-artifact": { state: catalogedArtifacts === 0n ? "not-applicable" : "pending", updatedAt: now as never },
    "export-artifact": { state: catalogedArtifacts === 0n ? "not-applicable" : "pending", updatedAt: now as never },
    "backup-artifact": { state: "retention-exception", evidenceRef: "backup-retention-schedule", retentionExceptionExpiresAt: retentionUntil as never, updatedAt: now as never },
    "archive-artifact": { state: "retention-exception", evidenceRef: "archive-retention-schedule", retentionExceptionExpiresAt: retentionUntil as never, updatedAt: now as never },
    "control-plane": { state: "completed", updatedAt: now as never },
    "download-cache": { state: "blocked", evidenceRef: "external-cache-deletion-unverified", updatedAt: now as never },
    replica: { state: "blocked", evidenceRef: "external-replica-deletion-unverified", updatedAt: now as never },
    "delivered-copy": { state: "not-applicable", updatedAt: now as never },
  };
}


export async function propagatePostgresErasureToArtifactCatalog(connection: PostgresLowLevelConnection, tenantKey: TenantKey, erasureId: string): Promise<bigint> {
  return await connection.execute(
    `UPDATE tenantdb_control.artifact_catalog
     SET state='purge-pending',record_version=record_version+1
     WHERE tenant_key=$1::uuid AND state IN ('staging','published','available') AND purpose IN ('export','backup','archive','movement-prefetch','movement-final')`,
    [tenantKey],
  );
}

/** Inventory-driven, resumable erasure. Each table is bounded in its own transaction;
 * erasure_checkpoint rows keyed by erasureId make retry after a crash skip completed tables. */
export async function erasePostgresTenantData(
  connection: PostgresLowLevelConnection,
  input: {
    tenantKey: TenantKey;
    isolation: PostgresIsolationMode;
    schemaName?: string;
    inventory: TenantDataInventory;
    scope?: "tenant" | "data-subject";
    dataSubjectColumn?: string;
    dataSubjectRef?: string;
    suppressionUntil?: Date;
    erasureId?: string;
  },
): Promise<PostgresErasureResult> {
  const tenantKey = parseTenantKey(input.tenantKey);
  const scope = input.scope ?? "tenant";
  const erasureId = input.erasureId ?? createUuidV7();
  const op = "postgres.erasure.erase";
  if (scope === "data-subject" && (input.dataSubjectColumn === undefined || input.dataSubjectRef === undefined)) {
    throw postgresError("TENANT_UNAUTHORIZED", op, "data-subject erasure requires a pseudonymous subject reference and column");
  }
  const tables = [...resolvePostgresInventoryTables(input.inventory, input.isolation, input.schemaName)]
    .sort((a, b) => a.eraseOrder - b.eraseOrder || a.logicalName.localeCompare(b.logicalName));
  for (const table of tables) {
    if (input.isolation === "postgres-query" && table.tenantKeyColumn === undefined && table.ownership === "tenant") {
      throw postgresError("TENANT_UNAUTHORIZED", op, `inventory table ${table.logicalName} cannot be erased safely without a tenant-key filter`);
    }
  }
  if (scope === "tenant") {
    const lifecycle = await connection.query<{ state: string }>(`SELECT state FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid`, [tenantKey]);
    if (lifecycle[0]?.state !== "erased") await quiescePostgresTenant(connection, { tenantKey, currentState: (lifecycle[0]?.state ?? "active") as never, targetState: "erasing", op: "postgres.erasure.quiesce" });
  }
  const results: { schemaName: string; tableName: string; logical: string; rowsAffected: bigint }[] = [];
  for (const table of tables) {
    if (!table.include) continue;
    if (table.ownership !== "tenant") throw postgresError("TENANT_UNAUTHORIZED", op, `non-tenant inventory table ${table.logicalName} is not erasable as tenant data`);
    const qualified = `${table.schemaName}.${table.tableName}`;
    const existing = await connection.query<{ rows_affected: bigint }>(
      `SELECT rows_affected FROM tenantdb_control.erasure_checkpoint WHERE erasure_id=$1::uuid AND table_name=$2 AND scope=$3 AND state='completed'`,
      [erasureId, qualified, scope],
    );
    if (existing.length !== 0) {
      results.push({ schemaName: table.schemaName, tableName: table.tableName, logical: qualified, rowsAffected: BigInt(existing[0]!.rows_affected) });
      continue;
    }
    await connection.execute("BEGIN");
    try {
      const target = quotePostgresQualifiedName(table.schemaName, table.tableName);
      let count: bigint;
      if (scope === "tenant") {
        count = input.isolation === "postgres-query"
          ? await connection.execute(`DELETE FROM ${target} WHERE ${quotePostgresIdentifier(table.tenantKeyColumn!)}=$1::uuid`, [tenantKey])
          : await connection.execute(`DELETE FROM ${target}`);
      } else {
        count = input.isolation === "postgres-query"
          ? await connection.execute(`DELETE FROM ${target} WHERE ${quotePostgresIdentifier(table.tenantKeyColumn!)}=$1::uuid AND ${quotePostgresIdentifier(input.dataSubjectColumn!)}=$2`, [tenantKey, input.dataSubjectRef])
          : await connection.execute(`DELETE FROM ${target} WHERE ${quotePostgresIdentifier(input.dataSubjectColumn!)}=$1`, [input.dataSubjectRef]);
      }
      await connection.execute(
        `INSERT INTO tenantdb_control.erasure_checkpoint(erasure_id,tenant_key,table_name,scope,state,rows_affected)
         VALUES($1::uuid,$2::uuid,$3,$4,'completed',$5)
         ON CONFLICT(erasure_id,table_name,scope) DO UPDATE SET state='completed',rows_affected=EXCLUDED.rows_affected,updated_at=now()`,
        [erasureId, tenantKey, qualified, scope, count.toString()],
      );
      await connection.execute("COMMIT");
      results.push({ schemaName: table.schemaName, tableName: table.tableName, logical: qualified, rowsAffected: count });
    } catch (error) {
      await connection.execute("ROLLBACK").catch(() => 0n);
      throw error;
    }
  }
  let residualRows = 0n;
  for (const table of tables) {
    if (!table.include) continue;
    const target = quotePostgresQualifiedName(table.schemaName, table.tableName);
    const sql = scope === "tenant"
      ? input.isolation === "postgres-query" ? `SELECT count(*)::bigint AS n FROM ${target} WHERE ${quotePostgresIdentifier(table.tenantKeyColumn!)}=$1::uuid` : `SELECT count(*)::bigint AS n FROM ${target}`
      : input.isolation === "postgres-query" ? `SELECT count(*)::bigint AS n FROM ${target} WHERE ${quotePostgresIdentifier(table.tenantKeyColumn!)}=$1::uuid AND ${quotePostgresIdentifier(input.dataSubjectColumn!)}=$2` : `SELECT count(*)::bigint AS n FROM ${target} WHERE ${quotePostgresIdentifier(input.dataSubjectColumn!)}=$1`;
    const params = scope === "tenant" ? input.isolation === "postgres-query" ? [tenantKey] : [] : input.isolation === "postgres-query" ? [tenantKey, input.dataSubjectRef] : [input.dataSubjectRef];
    residualRows += BigInt((await connection.query<{ n: bigint }>(sql, params))[0]?.n ?? 0n);
  }
  if (residualRows !== 0n) {
    throw postgresError("TENANT_STATE_CONFLICT", op, `erasure residual verification failed with ${residualRows.toString()} scoped rows remaining`);
  }
  const evidence = createHash("sha256").update(canonicalJson({ erasureId, tenantKey, scope, residualRows: residualRows.toString(), results: results.map((row) => [row.logical, row.rowsAffected.toString()]) } as never)).digest("hex");
  let catalogedArtifacts = 0n;
  await connection.execute("BEGIN");
  try {
    await registerPostgresErasureTombstone(connection, {
      tenantKey,
      scope,
      ...(input.dataSubjectRef === undefined ? {} : { dataSubjectRef: input.dataSubjectRef }),
      suppressionRequiredUntil: input.suppressionUntil ?? new Date(Date.now() + 30 * 24 * 3600 * 1000),
      evidenceHash: evidence,
      erasureId,
    });
    catalogedArtifacts = await propagatePostgresErasureToArtifactCatalog(connection, tenantKey, erasureId);
    if (scope === "tenant") await connection.execute(`UPDATE tenantdb_control.tenant_lifecycle SET state='erased',record_version=record_version+1,updated_at=now() WHERE tenant_key=$1::uuid AND state='erasing'`, [tenantKey]);
    await emitPostgresControlAuditEvent(connection, { eventType: "postgres.erasure.complete", actorRef: "postgres-control-plane", outcome: residualRows === 0n ? "success" : "residual-rows", tenantKey, operationId: erasureId, evidenceHash: evidence });
    await connection.execute("COMMIT");
  } catch (error) {
    await connection.execute("ROLLBACK").catch(() => 0n);
    throw error;
  }
  const now = new Date().toISOString();
  return {
    erasureId,
    tenantKey,
    scope,
    rowsAffected: results.reduce((sum, row) => sum + row.rowsAffected, 0n),
    residualRows,
    checkpoints: results.map((row) => ({ erasureId, schemaName: row.schemaName, tableName: row.tableName, rowsAffected: row.rowsAffected, completedAt: new Date() })),
    tombstoneRegistered: true,
    evidenceHash: evidence,
    copyPropagation: propagation(now, catalogedArtifacts),
  };
}
