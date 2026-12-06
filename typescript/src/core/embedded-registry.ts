import type { JsonObject } from "./canonical-json.js";

export type EmbeddedRegistryTable =
  | "tenant_records"
  | "lifecycle_operations"
  | "artifact_records"
  | "download_grants"
  | "erasure_records"
  | "retention_policies"
  | "legal_holds"
  | "schema_units"
  | "placement_namespaces"
  | "shard_assignments"
  | "physical_shards"
  | "placements"
  | "movements"
  | "redistribution_plans"
  | "shard_movement_batches"
  | "instance_records";

export interface EmbeddedRegistryIdempotencyEntry {
  readonly scope: string;
  readonly idempotencyKey: string;
  readonly recordTable: string;
  readonly recordKey: string;
  readonly createdAtUnixMs: number;
}

export interface EmbeddedRegistryTransaction {
  readRecord(table: EmbeddedRegistryTable, key: string): JsonObject | undefined;
  listRecords(table: EmbeddedRegistryTable): JsonObject[];
  insertRecord(table: EmbeddedRegistryTable, key: string, record: JsonObject): void;
  updateRecordCas(table: EmbeddedRegistryTable, key: string, expectedRecordVersion: bigint, record: JsonObject): boolean;
  readIdempotency(scope: string, idempotencyKey: string): EmbeddedRegistryIdempotencyEntry | undefined;
  listIdempotency(): EmbeddedRegistryIdempotencyEntry[];
  insertIdempotency(entry: EmbeddedRegistryIdempotencyEntry): void;
}

export interface EmbeddedRegistryPersistence {
  transaction<T>(callback: (transaction: EmbeddedRegistryTransaction) => T): T;
  readTable(table: EmbeddedRegistryTable): JsonObject[];
  readIdempotency(): EmbeddedRegistryIdempotencyEntry[];
}
