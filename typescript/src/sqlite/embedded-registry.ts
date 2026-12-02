import { chmodSync, mkdirSync } from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { canonicalJson, type JsonObject } from "../core/canonical-json.js";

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
CREATE INDEX IF NOT EXISTS idx_shard_movement_batches_state ON shard_movement_batches(state, record_key);`;

function jsonable(value: unknown): unknown {
  if (typeof value === "bigint") return value.toString(10);
  if (Array.isArray(value)) return value.map(jsonable);
  if (typeof value === "object" && value !== null) {
    return Object.fromEntries(Object.entries(value).filter(([,v])=>v!==undefined).map(([k,v])=>[k,jsonable(v)]));
  }
  return value;
}

export interface SqliteRegistryIdempotencyEntry {
  readonly scope: string;
  readonly idempotencyKey: string;
  readonly recordTable: string;
  readonly recordKey: string;
  readonly createdAtUnixMs: number;
}

export class SqliteEmbeddedRegistryPersistence {
  private readonly db: DatabaseSync;
  constructor(readonly registryPath: string) {
    mkdirSync(path.dirname(registryPath), { recursive: true, mode: 0o700 });
    this.db = new DatabaseSync(registryPath);
    this.db.exec("PRAGMA journal_mode = WAL"); this.db.exec("PRAGMA synchronous = FULL"); this.db.exec("PRAGMA busy_timeout = 5000");
    for (const statement of RegistrySchemaSQL.split(";")) if (statement.trim().length > 0) this.db.exec(statement);
    this.db.prepare("INSERT INTO _tenant_registry_metadata(singleton,registry_schema_version,created_at_unix_ms) VALUES(1,1,?) ON CONFLICT(singleton) DO NOTHING").run(Date.now());
    this.db.exec("PRAGMA user_version = 1");
    chmodSync(registryPath, 0o600);
  }
  readTable(table: string): JsonObject[] {
    return this.db.prepare(`SELECT record_json FROM ${table}`).all().map((row) => JSON.parse((row as {record_json:string}).record_json) as JsonObject);
  }
  readIdempotency(): SqliteRegistryIdempotencyEntry[] {
    return this.db.prepare("SELECT scope,idempotency_key,record_table,record_key,created_at_unix_ms FROM _tenant_registry_idempotency ORDER BY scope,idempotency_key").all().map((row) => {
      const value = row as {scope:string;idempotency_key:string;record_table:string;record_key:string;created_at_unix_ms:number|bigint};
      return { scope: value.scope, idempotencyKey: value.idempotency_key, recordTable: value.record_table, recordKey: value.record_key, createdAtUnixMs: Number(value.created_at_unix_ms) };
    });
  }
  replaceTable(table: string, records: readonly {key:string;record:object}[]): void {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      this.db.prepare(`DELETE FROM ${table}`).run();
      const insert = this.db.prepare(`INSERT INTO ${table}(record_key,record_json,record_version,state,updated_at_unix_ms) VALUES(?,?,?,?,?)`);
      for (const row of records) {
        const wire = jsonable(row.record) as Record<string,unknown>;
        insert.run(row.key, canonicalJson(wire as JsonObject), Number(BigInt(String(wire.recordVersion ?? "0"))), String(wire.state ?? ""), Date.now());
      }
      this.db.exec("COMMIT");
    } catch (error) { try { this.db.exec("ROLLBACK"); } catch {} throw error; }
  }
  replaceAll(groups: Readonly<Record<string, readonly {key:string;record:object}[]>>, idempotency: readonly SqliteRegistryIdempotencyEntry[] = []): void {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      for (const [table, records] of Object.entries(groups)) {
        this.db.prepare(`DELETE FROM ${table}`).run();
        const insert = this.db.prepare(`INSERT INTO ${table}(record_key,record_json,record_version,state,updated_at_unix_ms) VALUES(?,?,?,?,?)`);
        for (const row of records) {
          const wire = jsonable(row.record) as Record<string,unknown>;
          insert.run(row.key, canonicalJson(wire as JsonObject), Number(BigInt(String(wire.recordVersion ?? "0"))), String(wire.state ?? ""), Date.now());
        }
      }
      this.db.prepare("DELETE FROM _tenant_registry_idempotency").run();
      const insertIdempotency = this.db.prepare("INSERT INTO _tenant_registry_idempotency(scope,idempotency_key,record_table,record_key,created_at_unix_ms) VALUES(?,?,?,?,?)");
      for (const row of [...idempotency].sort((left, right) => `${left.scope}\0${left.idempotencyKey}`.localeCompare(`${right.scope}\0${right.idempotencyKey}`))) {
        insertIdempotency.run(row.scope, row.idempotencyKey, row.recordTable, row.recordKey, row.createdAtUnixMs);
      }
      this.db.exec("COMMIT");
    } catch (error) { try { this.db.exec("ROLLBACK"); } catch {} throw error; }
  }
  close(): void { this.db.close(); }
}
