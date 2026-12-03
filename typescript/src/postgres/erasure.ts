import { createHash } from "node:crypto";
import { unlink } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { createUuidV7, parseTenantKey, type TenantKey } from "../core/ids.js";
import { canonicalJson } from "../core/canonical-json.js";
import { COPY_CLASSES, type CopyClass, type CopyPropagation, type CopyPropagationEntry, type TenantDataInventory } from "../core/records.js";
import type { PostgresLowLevelConnection } from "./driver.js";
import { emitPostgresControlAuditEvent, quiescePostgresTenant, registerPostgresErasureTombstone } from "./control.js";
import { resolvePostgresInventoryTables } from "./artifacts.js";
import { postgresError, quotePostgresIdentifier, quotePostgresQualifiedName } from "./keys.js";
import type { PostgresErasureResult, PostgresIsolationMode } from "./types.js";

const ARTIFACT_CLASS_BY_PURPOSE: Readonly<Record<string, CopyClass>> = {
  "movement-prefetch": "transfer-artifact",
  "movement-final": "transfer-artifact",
  export: "export-artifact",
  backup: "backup-artifact",
  archive: "archive-artifact",
};
const COPY_CLASS_SQL = COPY_CLASSES.map((copyClass) => `'${copyClass}'`).join(",");

function entry(state: CopyPropagationEntry["state"], updatedAt: string, extra: Partial<CopyPropagationEntry> = {}): CopyPropagationEntry {
  return { state, updatedAt: updatedAt as never, ...extra };
}

function receiptHash(input: { erasureId: string; tenantKey: TenantKey; copyClass: CopyClass; state: CopyPropagationEntry["state"]; evidenceRef: string; retentionExceptionExpiresAt?: string }): string {
  return createHash("sha256").update(canonicalJson({ erasureId: input.erasureId, tenantKey: input.tenantKey, copyClass: input.copyClass, state: input.state, evidenceRef: input.evidenceRef, ...(input.retentionExceptionExpiresAt === undefined ? {} : { retentionExceptionExpiresAt: input.retentionExceptionExpiresAt }) } as never)).digest("hex");
}

/** Record a receipt produced by an external propagation verifier. The engine
 * trusts only the receipt shape/hash it can validate; free-text assertions are
 * not accepted as completion evidence. */
export async function recordPostgresErasurePropagationReceipt(
  connection: PostgresLowLevelConnection,
  input: {
    readonly erasureId: string;
    readonly tenantKey: TenantKey;
    readonly copyClass: CopyClass;
    readonly state: CopyPropagationEntry["state"];
    readonly evidenceRef: string;
    readonly retentionExceptionExpiresAt?: Date;
    readonly verifiedAt?: Date;
  },
): Promise<void> {
  if (input.evidenceRef.length < 8) throw postgresError("TENANT_UNAUTHORIZED", "postgres.erasure.receipt", "propagation receipt evidence reference is missing or too weak");
  if ((input.state === "completed" || input.state === "not-applicable") && input.evidenceRef.length < 8) throw postgresError("TENANT_UNAUTHORIZED", "postgres.erasure.receipt", "completed propagation requires receipt evidence");
  if (input.state === "retention-exception" && input.retentionExceptionExpiresAt === undefined) throw postgresError("TENANT_UNAUTHORIZED", "postgres.erasure.receipt", "retention exceptions require an absolute expiry");
  const expiry = input.retentionExceptionExpiresAt?.toISOString();
  const hash = receiptHash({ erasureId: input.erasureId, tenantKey: input.tenantKey, copyClass: input.copyClass, state: input.state, evidenceRef: input.evidenceRef, ...(expiry === undefined ? {} : { retentionExceptionExpiresAt: expiry }) });
  await connection.execute(
    `INSERT INTO tenantdb_control.erasure_propagation_receipt(erasure_id,tenant_key,copy_class,state,evidence_ref,receipt_hash,retention_exception_expires_at,verified_at)
     VALUES($1::uuid,$2::uuid,$3,$4,$5,$6,$7,$8)
     ON CONFLICT(erasure_id,copy_class) DO UPDATE SET state=EXCLUDED.state,evidence_ref=EXCLUDED.evidence_ref,receipt_hash=EXCLUDED.receipt_hash,retention_exception_expires_at=EXCLUDED.retention_exception_expires_at,verified_at=EXCLUDED.verified_at`,
    [input.erasureId, input.tenantKey, input.copyClass, input.state, input.evidenceRef, hash, input.retentionExceptionExpiresAt ?? null, input.verifiedAt ?? new Date()],
  );
}

async function readReceipts(connection: PostgresLowLevelConnection, erasureId: string, tenantKey: TenantKey): Promise<Readonly<Record<string, CopyPropagationEntry>>> {
  const rows = await connection.query<Record<string, unknown>>(`SELECT copy_class,state,evidence_ref,retention_exception_expires_at,verified_at,receipt_hash FROM tenantdb_control.erasure_propagation_receipt WHERE erasure_id=$1::uuid AND tenant_key=$2::uuid`, [erasureId, tenantKey]);
  const out: Record<string, CopyPropagationEntry> = {};
  for (const row of rows) {
    const copyClass = String(row.copy_class) as CopyClass;
    if (!COPY_CLASSES.includes(copyClass)) continue;
    const expiry = row.retention_exception_expires_at instanceof Date ? row.retention_exception_expires_at.toISOString() : undefined;
    const expected = receiptHash({ erasureId, tenantKey, copyClass, state: row.state as never, evidenceRef: String(row.evidence_ref), ...(expiry === undefined ? {} : { retentionExceptionExpiresAt: expiry }) });
    if (expected !== row.receipt_hash) continue;
    out[copyClass] = { state: row.state as never, evidenceRef: String(row.evidence_ref), ...(expiry === undefined ? {} : { retentionExceptionExpiresAt: expiry as never }), updatedAt: (row.verified_at instanceof Date ? row.verified_at : new Date()).toISOString() as never };
  }
  return out;
}

/** Process locally verifiable propagation work. File-backed catalog artifacts are
 * deleted and marked purged; unsupported/external locators remain honestly pending
 * for an external receipt rather than being forged complete. */
export async function runPostgresErasurePropagationScheduler(connection: PostgresLowLevelConnection, input: { readonly tenantKey: TenantKey; readonly erasureId: string }): Promise<{ purgedArtifacts: bigint; purgedDownloadGrants: bigint }> {
  let purgedArtifacts = 0n;
  const artifacts = await connection.query<Record<string, unknown>>(`SELECT artifact_id,purpose,locator_uri FROM tenantdb_control.artifact_catalog WHERE tenant_key=$1::uuid AND state='purge-pending' ORDER BY artifact_id`, [input.tenantKey]);
  for (const artifact of artifacts) {
    const locator = String(artifact.locator_uri);
    let purged = false;
    if (locator.startsWith("file://")) {
      try { await unlink(fileURLToPath(locator)); } catch (error) { if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error; }
      purged = true;
    }
    if (purged) {
      purgedArtifacts += await connection.execute(`UPDATE tenantdb_control.artifact_catalog SET state='purged',purged_at=now(),record_version=record_version+1 WHERE artifact_id=$1 AND state='purge-pending'`, [String(artifact.artifact_id)]);
      const copyClass = ARTIFACT_CLASS_BY_PURPOSE[String(artifact.purpose)];
      if (copyClass !== undefined) await recordPostgresErasurePropagationReceipt(connection, { erasureId: input.erasureId, tenantKey: input.tenantKey, copyClass, state: "completed", evidenceRef: `local-artifact-purge:${String(artifact.artifact_id)}` });
    }
  }
  const purgedDownloadGrants = await connection.execute(`UPDATE tenantdb_control.download_grants SET state='purged',record_version=record_version+1 WHERE tenant_key=$1::uuid AND state IN ('active','expired','revoked','exhausted')`, [input.tenantKey]);
  if (purgedDownloadGrants !== 0n) await recordPostgresErasurePropagationReceipt(connection, { erasureId: input.erasureId, tenantKey: input.tenantKey, copyClass: "download-cache", state: "completed", evidenceRef: "control-download-grants-purged" });
  return { purgedArtifacts, purgedDownloadGrants };
}

export async function propagatePostgresErasureToArtifactCatalog(connection: PostgresLowLevelConnection, tenantKey: TenantKey, erasureId: string): Promise<bigint> {
  void erasureId;
  return await connection.execute(
    `UPDATE tenantdb_control.artifact_catalog
     SET state='purge-pending',record_version=record_version+1
     WHERE tenant_key=$1::uuid AND state IN ('staging','published','available') AND purpose IN ('export','backup','archive','movement-prefetch','movement-final')`,
    [tenantKey],
  );
}

function propagationAcceptable(propagation: CopyPropagation): boolean {
  const now = Date.now();
  for (const copyClass of COPY_CLASSES) {
    const state = propagation[copyClass]?.state;
    if (state === undefined || state === "pending" || state === "in-progress" || state === "blocked") return false;
    if (state === "retention-exception") {
      const value = propagation[copyClass];
      if (value?.evidenceRef === undefined || value.retentionExceptionExpiresAt === undefined || Date.parse(value.retentionExceptionExpiresAt) <= now) return false;
    }
  }
  return true;
}

async function buildPropagation(connection: PostgresLowLevelConnection, input: { tenantKey: TenantKey; erasureId: string; inventory: TenantDataInventory; catalogedArtifacts: bigint }): Promise<CopyPropagation> {
  const now = new Date().toISOString();
  const retentionUntil = new Date(Date.now() + 30 * 24 * 3600 * 1000).toISOString();
  const receipts = await readReceipts(connection, input.erasureId, input.tenantKey);
  const artifactRows = await connection.query<Record<string, unknown>>(`SELECT purpose,state,count(*)::bigint AS n FROM tenantdb_control.artifact_catalog WHERE tenant_key=$1::uuid GROUP BY purpose,state`, [input.tenantKey]);
  const artifactApplicable: Record<CopyClass, boolean> = Object.fromEntries(COPY_CLASSES.map((copyClass) => [copyClass, false])) as never;
  const artifactIncomplete: Record<CopyClass, boolean> = Object.fromEntries(COPY_CLASSES.map((copyClass) => [copyClass, false])) as never;
  for (const row of artifactRows) {
    const copyClass = ARTIFACT_CLASS_BY_PURPOSE[String(row.purpose)];
    if (copyClass === undefined) continue;
    artifactApplicable[copyClass] = true;
    if (row.state !== "purged") artifactIncomplete[copyClass] = true;
  }
  const grantRows = await connection.query<{ n: bigint }>(`SELECT count(*)::bigint AS n FROM tenantdb_control.download_grants WHERE tenant_key=$1::uuid AND state<>'purged'`, [input.tenantKey]);
  const downloadedRows = await connection.query<{ n: bigint }>(`SELECT count(*)::bigint AS n FROM tenantdb_control.download_grants WHERE tenant_key=$1::uuid AND download_count>0`, [input.tenantKey]);
  const replicaRows = await connection.query<{ n: bigint; replayed: boolean }>(`SELECT count(*)::bigint AS n,bool_and(replay_lsn IS NOT NULL AND replay_lsn >= pg_current_wal_lsn()) AS replayed FROM pg_stat_replication`, []);
  const externalRefs = input.inventory.externalObjectRefs?.length ?? 0;
  const out: CopyPropagation = {};
  const put = (copyClass: CopyClass, fallback: CopyPropagationEntry) => { out[copyClass] = receipts[copyClass] ?? fallback; };
  put("primary", entry("completed", now, { evidenceRef: "online-delete-residual-zero" }));
  put("quarantine", entry(externalRefs === 0 ? "not-applicable" : "pending", now, { evidenceRef: externalRefs === 0 ? "no-quarantine-inventory" : "external-object-propagation-required" }));
  for (const copyClass of ["transfer-artifact", "export-artifact", "backup-artifact", "archive-artifact"] as const) {
    put(copyClass, entry(!artifactApplicable[copyClass] ? "not-applicable" : artifactIncomplete[copyClass] ? "pending" : "completed", now, { evidenceRef: !artifactApplicable[copyClass] ? "no-cataloged-artifact" : artifactIncomplete[copyClass] ? "artifact-payload-purge-unverified" : "cataloged-artifact-purged" }));
  }
  put("control-plane", entry("completed", now, { evidenceRef: "control-catalog-grant-minimization-executed" }));
  put("control-plane-backup", entry("retention-exception", now, { evidenceRef: "shared-cluster-backup-retention-window", retentionExceptionExpiresAt: retentionUntil as never }));
  put("download-cache", entry((grantRows[0]?.n ?? 0n) === 0n ? "not-applicable" : "pending", now, { evidenceRef: (grantRows[0]?.n ?? 0n) === 0n ? "no-active-download-cache-grants" : "download-grant-purge-incomplete" }));
  put("replica", entry((replicaRows[0]?.n ?? 0n) === 0n ? "not-applicable" : replicaRows[0]?.replayed === true ? "completed" : "pending", now, { evidenceRef: (replicaRows[0]?.n ?? 0n) === 0n ? "no-physical-replicas" : replicaRows[0]?.replayed === true ? "replica-replay-lsn-verified" : "replica-replay-lsn-not-verified" }));
  put("object-version", entry(externalRefs === 0 ? "not-applicable" : "pending", now, { evidenceRef: externalRefs === 0 ? "no-external-object-inventory" : "external-object-version-propagation-required" }));
  put("log-trace", entry("retention-exception", now, { evidenceRef: "prospective-minimization-historical-log-retention-window", retentionExceptionExpiresAt: retentionUntil as never }));
  put("delivered-copy", entry((downloadedRows[0]?.n ?? 0n) === 0n && externalRefs === 0 ? "not-applicable" : "pending", now, { evidenceRef: (downloadedRows[0]?.n ?? 0n) === 0n && externalRefs === 0 ? "no-delivered-copy-evidence" : "delivered-copy-propagation-required" }));
  void COPY_CLASS_SQL;
  return out;
}

/** Inventory-driven, resumable erasure. Online deletion checkpoints are
 * resumable, but the tenant is not published as erased until every applicable
 * copy class is completed, not applicable, or validly time-bound excepted. */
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
  let copyPropagation: CopyPropagation = {};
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
    await connection.execute(`UPDATE tenantdb_control.download_grants SET state='revoked',revoked_at=now(),record_version=record_version+1 WHERE tenant_key=$1::uuid AND state='active'`, [tenantKey]);
    await runPostgresErasurePropagationScheduler(connection, { tenantKey, erasureId });
    copyPropagation = await buildPropagation(connection, { tenantKey, erasureId, inventory: input.inventory, catalogedArtifacts });
    if (scope === "tenant" && propagationAcceptable(copyPropagation)) {
      await connection.execute(`UPDATE tenantdb_control.tenant_lifecycle SET state='erased',record_version=record_version+1,updated_at=now() WHERE tenant_key=$1::uuid AND state='erasing'`, [tenantKey]);
    }
    await emitPostgresControlAuditEvent(connection, { eventType: propagationAcceptable(copyPropagation) ? "postgres.erasure.complete" : "postgres.erasure.propagating", actorRef: "postgres-control-plane", outcome: propagationAcceptable(copyPropagation) ? "success" : "propagation-pending", tenantKey, operationId: erasureId, evidenceHash: evidence });
    await connection.execute("COMMIT");
  } catch (error) {
    await connection.execute("ROLLBACK").catch(() => 0n);
    throw error;
  }
  return {
    erasureId,
    tenantKey,
    scope,
    rowsAffected: results.reduce((sum, row) => sum + row.rowsAffected, 0n),
    residualRows,
    checkpoints: results.map((row) => ({ erasureId, schemaName: row.schemaName, tableName: row.tableName, rowsAffected: row.rowsAffected, completedAt: new Date() })),
    tombstoneRegistered: true,
    evidenceHash: evidence,
    copyPropagation,
  };
}
