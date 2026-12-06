import type { CallOptions, Page, PageRequest } from "../core/call-options.js";
import type { JsonObject } from "../core/canonical-json.js";
import type { EmbeddedRegistryTable } from "../core/embedded-registry.js";
import { TenantDbError } from "../core/errors.js";
import type { TenantId, TenantKey } from "../core/ids.js";
import {
  artifactRecordCodec,
  downloadGrantCodec,
  erasureRecordCodec,
  legalHoldCodec,
  lifecycleOperationRecordCodec,
  retentionPolicyCodec,
  schemaUnitRecordCodec,
  tenantRecordCodec,
  type ArtifactRecord,
  type DownloadGrant,
  type ErasureRecord,
  type LegalHold,
  type LifecycleOperationRecord,
  type RetentionPolicy,
  type SchemaUnitRecord,
  type TenantRecord,
} from "../core/records.js";
import type { SerializableFilter, StoreTransition, TenantDirectory } from "../core/ports.js";
import {
  applyPostgresRegistryTransition,
  assertPostgresRegistryOperation,
  clonePostgresRegistryRecord,
  filterAndPagePostgresRegistryRows,
  postgresRegistryConflict,
  postgresRegistryNotFound,
  type PostgresCanonicalRegistryStore,
  type PostgresCanonicalRegistryTransaction,
} from "./registry-core.js";

type Versioned = { readonly recordVersion: bigint };
type Codec<T> = { serialize(record: T): JsonObject; deserialize(document: unknown): T };

function controlPlaneNotFound(op: string): TenantDbError {
  return postgresRegistryConflict(op, "control-plane record was not found");
}

/**
 * PostgreSQL TenantDirectory. All conditional mutations use row locks plus SQL
 * CAS inside serializable control-plane transactions; canonical JSON documents
 * are validated with the same record codecs as the embedded reference store.
 */
export class PostgresTenantDirectory implements TenantDirectory {
  constructor(private readonly store: PostgresCanonicalRegistryStore) {}

  private async readRequired<T>(
    tx: PostgresCanonicalRegistryTransaction,
    table: EmbeddedRegistryTable,
    key: string,
    codec: Codec<T>,
    op: string,
    lock = false,
    notFound: () => TenantDbError = () => controlPlaneNotFound(op),
  ): Promise<T> {
    const row = await tx.readRecord(table, key, codec, lock);
    if (row === undefined) throw notFound();
    return row;
  }

  private async cas<T extends Versioned>(
    table: EmbeddedRegistryTable,
    key: string,
    expectedRecordVersion: bigint,
    transition: StoreTransition,
    codec: Codec<T>,
    op: string,
    notFound: () => TenantDbError = () => controlPlaneNotFound(op),
  ): Promise<T> {
    return await this.store.transaction(async (tx) => {
      const row = await tx.readRecordRow(table, key, codec, true);
      if (row === undefined) throw notFound();
      if (row.rowRecordVersion !== row.record.recordVersion) {
        throw postgresRegistryConflict(op, "canonical document and PostgreSQL row versions diverged", row.rowRecordVersion);
      }
      if (row.record.recordVersion !== expectedRecordVersion) {
        throw postgresRegistryConflict(op, "record version did not match the conditional transition", row.record.recordVersion);
      }
      const next = applyPostgresRegistryTransition(codec, row.record, transition, op);
      await tx.updateRecordCas(table, key, expectedRecordVersion, codec, next, op);
      return clonePostgresRegistryRecord(codec, next);
    });
  }

  private async createIdempotent<T extends Versioned>(
    scope: string,
    key: string,
    table: EmbeddedRegistryTable,
    recordKey: string,
    create: (tx: PostgresCanonicalRegistryTransaction) => Promise<T>,
    lookup: (tx: PostgresCanonicalRegistryTransaction, key: string) => Promise<T | undefined>,
    op: string,
    transactionOptions: { readonly serializable?: boolean; readonly serializationRetries?: number } = {},
  ): Promise<T> {
    return await this.store.transaction(async (tx) => {
      const idempotencyKey = key.length === 0 ? recordKey : key;
      const existingEntry = await tx.readIdempotency(scope, idempotencyKey);
      if (existingEntry !== undefined) {
        if (existingEntry.recordTable !== table) {
          throw postgresRegistryConflict(op, "idempotency key resolved to a different control-plane record table");
        }
        const existing = await lookup(tx, existingEntry.recordKey);
        if (existing !== undefined) return existing;
        throw postgresRegistryConflict(op, "idempotency key resolved to a missing control-plane record");
      }
      const created = await create(tx);
      await tx.insertIdempotency({ scope, idempotencyKey, recordTable: table, recordKey, createdAtUnixMs: Date.now() }, op);
      return created;
    }, transactionOptions);
  }

  private async upsert<T extends Versioned>(
    table: EmbeddedRegistryTable,
    key: string,
    codec: Codec<T>,
    record: T,
    op: string,
  ): Promise<T> {
    const validated = clonePostgresRegistryRecord(codec, record);
    return await this.store.transaction(async (tx) => {
      const existing = await tx.readRecordRow(table, key, codec, true);
      if (existing !== undefined) {
        const before = JSON.stringify(codec.serialize(existing.record));
        const after = JSON.stringify(codec.serialize(validated));
        if (before === after) return clonePostgresRegistryRecord(codec, existing.record);
        if (validated.recordVersion !== existing.rowRecordVersion + 1n) {
          throw postgresRegistryConflict(op, "upserted control-plane record must advance exactly one monotonic version", existing.rowRecordVersion);
        }
        await tx.updateRecordCas(table, key, existing.rowRecordVersion, codec, validated, op);
      } else {
        await tx.insertRecord(table, key, codec, validated, op);
      }
      return clonePostgresRegistryRecord(codec, validated);
    });
  }

  private async list<T extends object>(
    table: EmbeddedRegistryTable,
    codec: Codec<T>,
    filter: SerializableFilter,
    pageRequest: PageRequest,
    sortKeys: readonly string[],
    op: string,
  ): Promise<Page<T>> {
    return await this.store.transaction(async (tx) => {
      const rows = await tx.listRecords(table, codec);
      return filterAndPagePostgresRegistryRows(rows, filter, pageRequest, sortKeys, op);
    });
  }

  async getTenantById(tenantId: TenantId, options?: CallOptions): Promise<TenantRecord> {
    const op = "PostgresTenantDirectory.getTenantById";
    assertPostgresRegistryOperation(options, op);
    return await this.store.transaction(async (tx) => {
      const key = await tx.findTenantKeyById("tenant_records", tenantId);
      if (key === undefined) throw postgresRegistryNotFound(op, "TENANT_NOT_FOUND");
      return await this.readRequired(tx, "tenant_records", key, tenantRecordCodec, op, false, () => postgresRegistryNotFound(op, "TENANT_NOT_FOUND"));
    });
  }

  async getTenantByKey(tenantKey: TenantKey, options?: CallOptions): Promise<TenantRecord> {
    const op = "PostgresTenantDirectory.getTenantByKey";
    assertPostgresRegistryOperation(options, op);
    return await this.store.transaction(async (tx) => await this.readRequired(tx, "tenant_records", tenantKey, tenantRecordCodec, op, false, () => postgresRegistryNotFound(op, "TENANT_NOT_FOUND")));
  }

  async createTenant(record: TenantRecord, idempotencyKey: string, options?: CallOptions): Promise<TenantRecord> {
    const op = "PostgresTenantDirectory.createTenant";
    assertPostgresRegistryOperation(options, op);
    const validated = clonePostgresRegistryRecord(tenantRecordCodec, record);
    return await this.createIdempotent(
      `provision${validated.tenantId === undefined ? "" : `:${validated.tenantId}`}`,
      idempotencyKey,
      "tenant_records",
      validated.tenantKey,
      async (tx) => {
        // Tenant-incarnation uniqueness spans rows that do not exist yet. Take
        // a transaction-scoped incarnation lock before the existence probe so
        // distinct TenantKeys for the same external TenantId serialize even on
        // a completely cold registry; the unique partial index is the durable
        // fail-closed backstop if a caller bypasses this path.
        if (validated.tenantId !== undefined) await tx.advisoryXactLock("tenant-incarnation", validated.tenantId);
        const existing = await tx.readRecord("tenant_records", validated.tenantKey, tenantRecordCodec, true);
        if (existing !== undefined) throw postgresRegistryConflict(op, "tenant key already exists", validated.recordVersion);
        if (validated.tenantId !== undefined) {
          const currentKey = await tx.findTenantKeyById("tenant_records", validated.tenantId);
          if (currentKey !== undefined) {
            const current = await tx.readRecord("tenant_records", currentKey, tenantRecordCodec, true);
            if (current !== undefined && current.state !== "purged" && current.state !== "erased") {
              throw postgresRegistryConflict(op, "a nonterminal tenant incarnation already exists for tenantId", current.recordVersion);
            }
          }
        }
        await tx.insertRecord("tenant_records", validated.tenantKey, tenantRecordCodec, validated, op);
        return clonePostgresRegistryRecord(tenantRecordCodec, validated);
      },
      async (tx, key) => await tx.readRecord("tenant_records", key, tenantRecordCodec),
      op,
      { serializable: true, serializationRetries: 5 },
    );
  }

  async compareAndSwapTenant(tenantKey: TenantKey, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<TenantRecord> {
    const op = "PostgresTenantDirectory.compareAndSwapTenant";
    assertPostgresRegistryOperation(options, op);
    return await this.cas("tenant_records", tenantKey, expectedRecordVersion, transition, tenantRecordCodec, op, () => postgresRegistryNotFound(op, "TENANT_NOT_FOUND"));
  }

  async listTenants(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<TenantRecord>> {
    const op = "PostgresTenantDirectory.listTenants";
    assertPostgresRegistryOperation(options, op);
    return await this.list("tenant_records", tenantRecordCodec, filter, pageRequest, ["tenantKey"], op);
  }

  async createLifecycleOperation(record: LifecycleOperationRecord, idempotencyKey: string, options?: CallOptions): Promise<LifecycleOperationRecord> {
    const op = "PostgresTenantDirectory.createLifecycleOperation";
    assertPostgresRegistryOperation(options, op);
    const validated = clonePostgresRegistryRecord(lifecycleOperationRecordCodec, record);
    return await this.createIdempotent(`${validated.kind}:${validated.tenantKey}`, idempotencyKey, "lifecycle_operations", validated.operationId, async (tx) => {
      const existing = await tx.readRecord("lifecycle_operations", validated.operationId, lifecycleOperationRecordCodec, true);
      if (existing !== undefined) throw postgresRegistryConflict(op, "lifecycle operation id already exists", validated.recordVersion);
      await tx.insertRecord("lifecycle_operations", validated.operationId, lifecycleOperationRecordCodec, validated, op);
      return clonePostgresRegistryRecord(lifecycleOperationRecordCodec, validated);
    }, async (tx, key) => await tx.readRecord("lifecycle_operations", key, lifecycleOperationRecordCodec), op);
  }

  async getLifecycleOperation(operationId: string, options?: CallOptions): Promise<LifecycleOperationRecord> {
    const op = "PostgresTenantDirectory.getLifecycleOperation";
    assertPostgresRegistryOperation(options, op);
    return await this.store.transaction(async (tx) => await this.readRequired(tx, "lifecycle_operations", operationId, lifecycleOperationRecordCodec, op));
  }

  async compareAndSwapLifecycleOperation(operationId: string, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<LifecycleOperationRecord> {
    const op = "PostgresTenantDirectory.compareAndSwapLifecycleOperation";
    assertPostgresRegistryOperation(options, op);
    return await this.cas("lifecycle_operations", operationId, expectedRecordVersion, transition, lifecycleOperationRecordCodec, op);
  }

  async listLifecycleOperations(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<LifecycleOperationRecord>> {
    const op = "PostgresTenantDirectory.listLifecycleOperations";
    assertPostgresRegistryOperation(options, op);
    return await this.list("lifecycle_operations", lifecycleOperationRecordCodec, filter, pageRequest, ["operationId"], op);
  }

  async putArtifactRecord(record: ArtifactRecord, options?: CallOptions): Promise<ArtifactRecord> {
    const op = "PostgresTenantDirectory.putArtifactRecord";
    assertPostgresRegistryOperation(options, op);
    return await this.upsert("artifact_records", record.artifactId, artifactRecordCodec, record, op);
  }

  async getArtifactRecord(artifactId: string, options?: CallOptions): Promise<ArtifactRecord> {
    const op = "PostgresTenantDirectory.getArtifactRecord";
    assertPostgresRegistryOperation(options, op);
    return await this.store.transaction(async (tx) => await this.readRequired(tx, "artifact_records", artifactId, artifactRecordCodec, op, false, () => postgresRegistryNotFound(op, "ARTIFACT_NOT_FOUND")));
  }

  async compareAndSwapArtifact(artifactId: string, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<ArtifactRecord> {
    const op = "PostgresTenantDirectory.compareAndSwapArtifact";
    assertPostgresRegistryOperation(options, op);
    return await this.cas("artifact_records", artifactId, expectedRecordVersion, transition, artifactRecordCodec, op, () => postgresRegistryNotFound(op, "ARTIFACT_NOT_FOUND"));
  }

  async listArtifacts(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<ArtifactRecord>> {
    const op = "PostgresTenantDirectory.listArtifacts";
    assertPostgresRegistryOperation(options, op);
    return await this.list("artifact_records", artifactRecordCodec, filter, pageRequest, ["artifactId"], op);
  }

  async createDownloadGrant(record: DownloadGrant, idempotencyKey: string, options?: CallOptions): Promise<DownloadGrant> {
    const op = "PostgresTenantDirectory.createDownloadGrant";
    assertPostgresRegistryOperation(options, op);
    const validated = clonePostgresRegistryRecord(downloadGrantCodec, record);
    return await this.createIdempotent(`download-grant:${validated.tenantKey}`, idempotencyKey, "download_grants", validated.grantId, async (tx) => {
      const existing = await tx.readRecord("download_grants", validated.grantId, downloadGrantCodec, true);
      if (existing !== undefined) throw postgresRegistryConflict(op, "download grant id already exists", validated.recordVersion);
      await tx.insertRecord("download_grants", validated.grantId, downloadGrantCodec, validated, op);
      return clonePostgresRegistryRecord(downloadGrantCodec, validated);
    }, async (tx, key) => await tx.readRecord("download_grants", key, downloadGrantCodec), op);
  }

  async getDownloadGrant(grantId: string, options?: CallOptions): Promise<DownloadGrant> {
    const op = "PostgresTenantDirectory.getDownloadGrant";
    assertPostgresRegistryOperation(options, op);
    return await this.store.transaction(async (tx) => await this.readRequired(tx, "download_grants", grantId, downloadGrantCodec, op));
  }

  async compareAndSwapDownloadGrant(grantId: string, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<DownloadGrant> {
    const op = "PostgresTenantDirectory.compareAndSwapDownloadGrant";
    assertPostgresRegistryOperation(options, op);
    return await this.cas("download_grants", grantId, expectedRecordVersion, transition, downloadGrantCodec, op);
  }

  async listDownloadGrants(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<DownloadGrant>> {
    const op = "PostgresTenantDirectory.listDownloadGrants";
    assertPostgresRegistryOperation(options, op);
    return await this.list("download_grants", downloadGrantCodec, filter, pageRequest, ["grantId"], op);
  }

  async putErasureRecord(record: ErasureRecord, idempotencyKey: string, options?: CallOptions): Promise<ErasureRecord> {
    const op = "PostgresTenantDirectory.putErasureRecord";
    assertPostgresRegistryOperation(options, op);
    const validated = clonePostgresRegistryRecord(erasureRecordCodec, record);
    return await this.createIdempotent("erasure", idempotencyKey, "erasure_records", validated.erasureId, async (tx) => {
      await tx.insertRecord("erasure_records", validated.erasureId, erasureRecordCodec, validated, op);
      return clonePostgresRegistryRecord(erasureRecordCodec, validated);
    }, async (tx, key) => await tx.readRecord("erasure_records", key, erasureRecordCodec), op);
  }

  async getErasureRecord(erasureId: string, options?: CallOptions): Promise<ErasureRecord> {
    const op = "PostgresTenantDirectory.getErasureRecord";
    assertPostgresRegistryOperation(options, op);
    return await this.store.transaction(async (tx) => await this.readRequired(tx, "erasure_records", erasureId, erasureRecordCodec, op));
  }

  async compareAndSwapErasure(erasureId: string, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<ErasureRecord> {
    const op = "PostgresTenantDirectory.compareAndSwapErasure";
    assertPostgresRegistryOperation(options, op);
    return await this.cas("erasure_records", erasureId, expectedRecordVersion, transition, erasureRecordCodec, op);
  }

  async listErasureTombstones(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<ErasureRecord>> {
    const op = "PostgresTenantDirectory.listErasureTombstones";
    assertPostgresRegistryOperation(options, op);
    return await this.list("erasure_records", erasureRecordCodec, filter, pageRequest, ["erasureId"], op);
  }

  async getRetentionPolicy(retentionClass: string, options?: CallOptions): Promise<RetentionPolicy> {
    const op = "PostgresTenantDirectory.getRetentionPolicy";
    assertPostgresRegistryOperation(options, op);
    return await this.store.transaction(async (tx) => await this.readRequired(tx, "retention_policies", retentionClass, retentionPolicyCodec, op));
  }

  async putRetentionPolicy(policy: RetentionPolicy, options?: CallOptions): Promise<RetentionPolicy> {
    const op = "PostgresTenantDirectory.putRetentionPolicy";
    assertPostgresRegistryOperation(options, op);
    return await this.upsert("retention_policies", policy.retentionClass, retentionPolicyCodec, policy, op);
  }

  async putLegalHold(hold: LegalHold, options?: CallOptions): Promise<LegalHold> {
    const op = "PostgresTenantDirectory.putLegalHold";
    assertPostgresRegistryOperation(options, op);
    return await this.upsert("legal_holds", hold.legalHoldId, legalHoldCodec, hold, op);
  }

  async getLegalHold(legalHoldId: string, options?: CallOptions): Promise<LegalHold> {
    const op = "PostgresTenantDirectory.getLegalHold";
    assertPostgresRegistryOperation(options, op);
    return await this.store.transaction(async (tx) => await this.readRequired(tx, "legal_holds", legalHoldId, legalHoldCodec, op, false, () => new TenantDbError("LEGAL_HOLD_ACTIVE", { op, backend: "registry", retryable: false, message: "legal hold was not found" })));
  }

  async listLegalHolds(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<LegalHold>> {
    const op = "PostgresTenantDirectory.listLegalHolds";
    assertPostgresRegistryOperation(options, op);
    return await this.list("legal_holds", legalHoldCodec, filter, pageRequest, ["legalHoldId"], op);
  }

  async compareAndSwapLegalHold(legalHoldId: string, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<LegalHold> {
    const op = "PostgresTenantDirectory.compareAndSwapLegalHold";
    assertPostgresRegistryOperation(options, op);
    return await this.cas("legal_holds", legalHoldId, expectedRecordVersion, transition, legalHoldCodec, op);
  }

  async getSchemaUnit(schemaUnitId: string, options?: CallOptions): Promise<SchemaUnitRecord> {
    const op = "PostgresTenantDirectory.getSchemaUnit";
    assertPostgresRegistryOperation(options, op);
    return await this.store.transaction(async (tx) => await this.readRequired(tx, "schema_units", schemaUnitId, schemaUnitRecordCodec, op));
  }

  async putSchemaUnit(record: SchemaUnitRecord, options?: CallOptions): Promise<SchemaUnitRecord> {
    const op = "PostgresTenantDirectory.putSchemaUnit";
    assertPostgresRegistryOperation(options, op);
    return await this.upsert("schema_units", record.schemaUnitId, schemaUnitRecordCodec, record, op);
  }

  async compareAndSwapSchemaUnit(schemaUnitId: string, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<SchemaUnitRecord> {
    const op = "PostgresTenantDirectory.compareAndSwapSchemaUnit";
    assertPostgresRegistryOperation(options, op);
    return await this.cas("schema_units", schemaUnitId, expectedRecordVersion, transition, schemaUnitRecordCodec, op);
  }

  async listSchemaUnits(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<SchemaUnitRecord>> {
    const op = "PostgresTenantDirectory.listSchemaUnits";
    assertPostgresRegistryOperation(options, op);
    return await this.list("schema_units", schemaUnitRecordCodec, filter, pageRequest, ["schemaUnitId"], op);
  }
}
