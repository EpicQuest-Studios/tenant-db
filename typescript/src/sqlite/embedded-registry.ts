import { chmodSync, mkdirSync } from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { canonicalJson, type JsonObject } from "../core/canonical-json.js";
import type { EmbeddedRegistryIdempotencyEntry, EmbeddedRegistryPersistence, EmbeddedRegistryTable, EmbeddedRegistryTransaction } from "../core/embedded-registry.js";

export const RegistrySchemaSQL = `CREATE TABLE IF NOT EXISTS _tenant_registry_metadata (
  singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
  registry_schema_version INTEGER NOT NULL CHECK (registry_schema_version = 1),
  created_at_unix_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS _tenant_registry_idempotency (
  scope TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  record_table TEXT NOT NULL,
  record_key TEXT NOT NULL,
  created_at_unix_ms INTEGER NOT NULL,
  PRIMARY KEY (scope, idempotency_key)
);
CREATE TABLE IF NOT EXISTS tenant_records (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_tenant_records_state ON tenant_records(state, record_key);
CREATE TABLE IF NOT EXISTS lifecycle_operations (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_lifecycle_operations_state ON lifecycle_operations(state, record_key);
CREATE TABLE IF NOT EXISTS artifact_records (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_artifact_records_state ON artifact_records(state, record_key);
CREATE TABLE IF NOT EXISTS download_grants (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_download_grants_state ON download_grants(state, record_key);
CREATE TABLE IF NOT EXISTS erasure_records (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_erasure_records_state ON erasure_records(state, record_key);
CREATE TABLE IF NOT EXISTS retention_policies (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS legal_holds (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_legal_holds_state ON legal_holds(state, record_key);
CREATE TABLE IF NOT EXISTS schema_units (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_schema_units_state ON schema_units(state, record_key);
CREATE TABLE IF NOT EXISTS instance_records (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_instance_records_state ON instance_records(state, record_key);
CREATE TABLE IF NOT EXISTS placement_namespaces (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS shard_assignments (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_shard_assignments_state ON shard_assignments(state, record_key);
CREATE TABLE IF NOT EXISTS physical_shards (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_physical_shards_state ON physical_shards(state, record_key);
CREATE TABLE IF NOT EXISTS placements (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_placements_state ON placements(state, record_key);
CREATE TABLE IF NOT EXISTS movements (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_movements_state ON movements(state, record_key);
CREATE TABLE IF NOT EXISTS redistribution_plans (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS shard_movement_batches (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_shard_movement_batches_state ON shard_movement_batches(state, record_key);
CREATE TABLE IF NOT EXISTS instance_records (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_instance_records_state ON instance_records(state, record_key);`;

export type { EmbeddedRegistryIdempotencyEntry, EmbeddedRegistryPersistence, EmbeddedRegistryTable, EmbeddedRegistryTransaction } from "../core/embedded-registry.js";
export type SqliteRegistryIdempotencyEntry = EmbeddedRegistryIdempotencyEntry;

function recordVersion(record: JsonObject): number {
  return Number(BigInt(String(record.recordVersion ?? "0")));
}

function recordState(record: JsonObject): string {
  return typeof record.state === "string" ? record.state : "";
}

function encodeRecord(record: JsonObject): string {
  return canonicalJson(record);
}

class SqliteRegistryTransaction implements EmbeddedRegistryTransaction {
  constructor(private readonly db: DatabaseSync) {}

  readRecord(table: EmbeddedRegistryTable, key: string): JsonObject | undefined {
    const row = this.db.prepare(`SELECT record_json FROM ${table} WHERE record_key = ?`).get(key) as { record_json: string } | undefined;
    return row === undefined ? undefined : JSON.parse(row.record_json) as JsonObject;
  }

  listRecords(table: EmbeddedRegistryTable): JsonObject[] {
    return this.db.prepare(`SELECT record_json FROM ${table} ORDER BY record_key`).all().map((row) => JSON.parse((row as { record_json: string }).record_json) as JsonObject);
  }

  insertRecord(table: EmbeddedRegistryTable, key: string, record: JsonObject): void {
    this.db.prepare(`INSERT INTO ${table}(record_key,record_json,record_version,state,updated_at_unix_ms) VALUES(?,?,?,?,?)`)
      .run(key, encodeRecord(record), recordVersion(record), recordState(record), Date.now());
  }

  updateRecordCas(table: EmbeddedRegistryTable, key: string, expectedRecordVersion: bigint, record: JsonObject): boolean {
    const result = this.db.prepare(`UPDATE ${table} SET record_json = ?, record_version = ?, state = ?, updated_at_unix_ms = ? WHERE record_key = ? AND record_version = ?`)
      .run(encodeRecord(record), recordVersion(record), recordState(record), Date.now(), key, expectedRecordVersion);
    return Number(result.changes) === 1;
  }

  readIdempotency(scope: string, idempotencyKey: string): EmbeddedRegistryIdempotencyEntry | undefined {
    const row = this.db.prepare("SELECT scope,idempotency_key,record_table,record_key,created_at_unix_ms FROM _tenant_registry_idempotency WHERE scope = ? AND idempotency_key = ?").get(scope, idempotencyKey) as { scope: string; idempotency_key: string; record_table: string; record_key: string; created_at_unix_ms: number | bigint } | undefined;
    return row === undefined ? undefined : idempotencyRow(row);
  }

  listIdempotency(): EmbeddedRegistryIdempotencyEntry[] {
    return this.db.prepare("SELECT scope,idempotency_key,record_table,record_key,created_at_unix_ms FROM _tenant_registry_idempotency ORDER BY scope,idempotency_key").all().map((row) => idempotencyRow(row as { scope: string; idempotency_key: string; record_table: string; record_key: string; created_at_unix_ms: number | bigint }));
  }

  insertIdempotency(entry: EmbeddedRegistryIdempotencyEntry): void {
    this.db.prepare("INSERT INTO _tenant_registry_idempotency(scope,idempotency_key,record_table,record_key,created_at_unix_ms) VALUES(?,?,?,?,?)")
      .run(entry.scope, entry.idempotencyKey, entry.recordTable, entry.recordKey, entry.createdAtUnixMs);
  }
}

function idempotencyRow(row: { scope: string; idempotency_key: string; record_table: string; record_key: string; created_at_unix_ms: number | bigint }): EmbeddedRegistryIdempotencyEntry {
  return { scope: row.scope, idempotencyKey: row.idempotency_key, recordTable: row.record_table, recordKey: row.record_key, createdAtUnixMs: Number(row.created_at_unix_ms) };
}

export class SqliteEmbeddedRegistryPersistence implements EmbeddedRegistryPersistence {
  private readonly db: DatabaseSync;
  private activeTransaction: SqliteRegistryTransaction | undefined;

  constructor(readonly registryPath: string) {
    mkdirSync(path.dirname(registryPath), { recursive: true, mode: 0o700 });
    this.db = new DatabaseSync(registryPath);
    this.db.exec("PRAGMA journal_mode = WAL");
    this.db.exec("PRAGMA synchronous = FULL");
    this.db.exec("PRAGMA busy_timeout = 5000");
    for (const statement of RegistrySchemaSQL.split(";")) if (statement.trim().length > 0) this.db.exec(statement);
    this.db.prepare("INSERT INTO _tenant_registry_metadata(singleton,registry_schema_version,created_at_unix_ms) VALUES(1,1,?) ON CONFLICT(singleton) DO NOTHING").run(Date.now());
    this.db.exec("PRAGMA user_version = 1");
    chmodSync(registryPath, 0o600);
  }

  transaction<T>(callback: (transaction: EmbeddedRegistryTransaction) => T): T {
    if (this.activeTransaction !== undefined) return callback(this.activeTransaction);
    const transaction = new SqliteRegistryTransaction(this.db);
    try {
      if (this.db.isTransaction) this.db.exec("ROLLBACK");
      this.db.exec("BEGIN IMMEDIATE");
      this.activeTransaction = transaction;
      const result = callback(transaction);
      this.db.exec("COMMIT");
      return result;
    } catch (error) {
      if (this.db.isTransaction) {
        try { this.db.exec("ROLLBACK"); } catch { /* preserve transaction failure */ }
      }
      throw error;
    } finally {
      this.activeTransaction = undefined;
    }
  }

  readTable(table: EmbeddedRegistryTable): JsonObject[] {
    return this.db.prepare(`SELECT record_json FROM ${table} ORDER BY record_key`).all().map((row) => JSON.parse((row as { record_json: string }).record_json) as JsonObject);
  }

  readIdempotency(): EmbeddedRegistryIdempotencyEntry[] {
    return new SqliteRegistryTransaction(this.db).listIdempotency();
  }

  close(): void {
    this.db.close();
  }
}
