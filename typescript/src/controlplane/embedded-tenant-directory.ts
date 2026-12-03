import {
  assertOperationCanStart,
  normalizePageRequest,
  type CallOptions,
  type Page,
  type PageRequest,
} from "../core/call-options.js";
import type { JsonObject } from "../core/canonical-json.js";
import { TenantDbError } from "../core/errors.js";
import type { EmbeddedRegistryIdempotencyEntry, EmbeddedRegistryPersistence, EmbeddedRegistryTable, EmbeddedRegistryTransaction } from "../core/embedded-registry.js";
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
import type {
  SerializableFilter,
  StoreTransition,
  TenantDirectory,
} from "../core/ports.js";
import { epochMillisecondsToTimestamp, type UtcTimestamp } from "../core/timestamps.js";

type VersionedRecord = { readonly recordVersion: bigint; readonly updatedAt?: UtcTimestamp; readonly state?: string };
type CodecLike<T> = {
  serialize(record: T): JsonObject;
  deserialize(document: unknown): T;
};

function nowTimestamp(): UtcTimestamp {
  return epochMillisecondsToTimestamp(Date.now());
}

function conflict(op: string, message: string, recordVersion?: bigint): TenantDbError {
  return new TenantDbError("REGISTRY_CONFLICT", {
    op,
    backend: "registry",
    retryable: false,
    message,
    ...(recordVersion === undefined ? {} : { recordVersion }),
  });
}

function tenantNotFound(op: string): TenantDbError {
  return new TenantDbError("TENANT_NOT_FOUND", {
    op,
    backend: "registry",
    retryable: false,
    message: "tenant record was not found",
  });
}

function controlPlaneRecordNotFound(op: string): TenantDbError {
  return new TenantDbError("REGISTRY_CONFLICT", {
    op,
    backend: "registry",
    retryable: false,
    message: "control-plane record was not found",
  });
}

function cloneWithCodec<T>(codec: CodecLike<T>, record: T): T {
  return codec.deserialize(codec.serialize(record));
}

function materializePatchValue(current: unknown, value: unknown): unknown {
  if (typeof current === "bigint") {
    if (typeof value !== "string" || !/^(?:0|-?[1-9]\d*)$/.test(value)) {
      throw new TypeError("bigint transition patch values must use canonical decimal strings");
    }
    return BigInt(value);
  }
  if (typeof current === "number") {
    if (typeof value !== "number" || !Number.isFinite(value)) {
      throw new TypeError("number transition patch values must be finite numbers");
    }
    return value;
  }
  return value;
}

function applyStoreTransition<T extends VersionedRecord>(
  codec: CodecLike<T>,
  record: T,
  transition: StoreTransition,
  op: string,
): T {
  if (transition.expectedState !== undefined && record.state !== transition.expectedState) {
    throw conflict(op, "record state did not match the conditional transition", record.recordVersion);
  }
  const mutable: Record<string, unknown> = { ...(record as Record<string, unknown>) };
  if (transition.targetState !== undefined) {
    if (!("state" in mutable)) {
      throw conflict(op, "record does not have a state field", record.recordVersion);
    }
    mutable.state = transition.targetState;
  }
  if (transition.patch !== undefined) {
    for (const [key, value] of Object.entries(transition.patch)) {
      if (key === "recordVersion" || key === "updatedAt" || key === "createdAt") {
        throw conflict(op, "transition patch cannot write store-controlled fields", record.recordVersion);
      }
      if (value === null && key in mutable) {
        delete mutable[key];
      } else {
        mutable[key] = materializePatchValue(mutable[key], value);
      }
    }
  }
  if (transition.evidence !== undefined) {
    if ("evidence" in mutable) {
      mutable.evidence = transition.evidence;
    } else if ("checkpoint" in mutable) {
      mutable.checkpoint = transition.evidence;
    }
  }
  mutable.recordVersion = record.recordVersion + 1n;
  if ("updatedAt" in mutable) {
    mutable.updatedAt = nowTimestamp();
  }
  return cloneWithCodec(codec, mutable as unknown as T);
}

function cursorForOffset(offset: number): string {
  return Buffer.from(JSON.stringify({ v: 1, offset }), "utf8").toString("base64url");
}

function offsetForCursor(cursor: string | undefined, op: string): number {
  if (cursor === undefined) return 0;
  try {
    const decoded = JSON.parse(Buffer.from(cursor, "base64url").toString("utf8")) as { v?: unknown; offset?: unknown };
    if (decoded.v === 1 && Number.isSafeInteger(decoded.offset) && (decoded.offset as number) >= 0) {
      return decoded.offset as number;
    }
  } catch {
    // invalid cursor is reported below
  }
  throw conflict(op, "control-plane list cursor is invalid");
}

function stableString(value: unknown): string {
  if (typeof value === "bigint") return value.toString(10).padStart(24, "0");
  if (typeof value === "number") return String(value).padStart(12, "0");
  return String(value ?? "");
}

function filterAndPage<T extends object>(
  rows: readonly T[],
  filter: SerializableFilter,
  pageRequest: PageRequest,
  sortKeys: readonly string[],
  op: string,
): Page<T> {
  const normalized = normalizePageRequest(pageRequest);
  const filtered = rows.filter((row) => Object.entries(filter).every(([key, expected]) => {
    const actual = (row as Record<string, unknown>)[key];
    if (typeof actual === "bigint" && typeof expected === "string") return actual.toString() === expected;
    return actual === expected;
  }));
  filtered.sort((left, right) => {
    for (const key of sortKeys) {
      const cmp = stableString((left as Record<string, unknown>)[key]).localeCompare(stableString((right as Record<string, unknown>)[key]));
      if (cmp !== 0) return cmp;
    }
    return 0;
  });
  const start = offsetForCursor(normalized.cursor, op);
  const items = filtered.slice(start, start + normalized.limit);
  const nextOffset = start + items.length;
  return {
    items,
    ...(nextOffset < filtered.length ? { nextCursor: cursorForOffset(nextOffset) } : {}),
  };
}

export type { EmbeddedRegistryIdempotencyEntry } from "../core/embedded-registry.js";

export interface EmbeddedTenantDirectorySeed {
  readonly tenants?: readonly TenantRecord[];
  readonly lifecycleOperations?: readonly LifecycleOperationRecord[];
  readonly artifacts?: readonly ArtifactRecord[];
  readonly downloadGrants?: readonly DownloadGrant[];
  readonly erasures?: readonly ErasureRecord[];
  readonly retentionPolicies?: readonly RetentionPolicy[];
  readonly legalHolds?: readonly LegalHold[];
  readonly schemaUnits?: readonly SchemaUnitRecord[];
  readonly idempotency?: readonly EmbeddedRegistryIdempotencyEntry[];
  readonly persistence?: EmbeddedRegistryPersistence;
}

/**
 * Minimal embedded TenantDirectory for standalone-single-process Phase 1. It
 * enforces versioned CAS, creation idempotency, lifecycle state visibility, and
 * tenant-incarnation uniqueness without depending on deployment infrastructure.
 * Persistence is injected; standalone composition uses the durable SQLite
 * registry while tests may keep the store purely process-local.
 */
export class EmbeddedTenantDirectory implements TenantDirectory {
  private readonly tenantsByKey = new Map<TenantKey, TenantRecord>();
  private readonly tenantIdIndex = new Map<TenantId, TenantKey>();
  private readonly lifecycleOperations = new Map<string, LifecycleOperationRecord>();
  private readonly artifacts = new Map<string, ArtifactRecord>();
  private readonly downloadGrants = new Map<string, DownloadGrant>();
  private readonly erasures = new Map<string, ErasureRecord>();
  private readonly retentionPolicies = new Map<string, RetentionPolicy>();
  private readonly legalHolds = new Map<string, LegalHold>();
  private readonly schemaUnits = new Map<string, SchemaUnitRecord>();
  private readonly idempotency = new Map<string, EmbeddedRegistryIdempotencyEntry>();
  private readonly persistence: EmbeddedRegistryPersistence | undefined;
  private activeRegistryTransaction: EmbeddedRegistryTransaction | undefined;

  constructor(seed: EmbeddedTenantDirectorySeed = {}) {
    this.persistence = seed.persistence;
    this.loadSeed(seed);
    this.reloadFromRegistry();
  }

  private loadSeed(seed: EmbeddedTenantDirectorySeed): void {
    this.tenantsByKey.clear();
    this.tenantIdIndex.clear();
    this.lifecycleOperations.clear();
    this.artifacts.clear();
    this.downloadGrants.clear();
    this.erasures.clear();
    this.retentionPolicies.clear();
    this.legalHolds.clear();
    this.schemaUnits.clear();
    this.idempotency.clear();
    for (const record of seed.tenants ?? []) {
      const validated = cloneWithCodec(tenantRecordCodec, record);
      this.tenantsByKey.set(validated.tenantKey, validated);
      if (validated.tenantId !== undefined && validated.state !== "purged" && validated.state !== "erased") {
        this.tenantIdIndex.set(validated.tenantId, validated.tenantKey);
      }
    }
    for (const record of seed.lifecycleOperations ?? []) this.lifecycleOperations.set(record.operationId, cloneWithCodec(lifecycleOperationRecordCodec, record));
    for (const record of seed.artifacts ?? []) this.artifacts.set(record.artifactId, cloneWithCodec(artifactRecordCodec, record));
    for (const record of seed.downloadGrants ?? []) this.downloadGrants.set(record.grantId, cloneWithCodec(downloadGrantCodec, record));
    for (const record of seed.erasures ?? []) this.erasures.set(record.erasureId, cloneWithCodec(erasureRecordCodec, record));
    for (const record of seed.retentionPolicies ?? []) this.retentionPolicies.set(record.retentionClass, cloneWithCodec(retentionPolicyCodec, record));
    for (const record of seed.legalHolds ?? []) this.legalHolds.set(record.legalHoldId, cloneWithCodec(legalHoldCodec, record));
    for (const record of seed.schemaUnits ?? []) this.schemaUnits.set(record.schemaUnitId, cloneWithCodec(schemaUnitRecordCodec, record));
    for (const entry of seed.idempotency ?? []) this.idempotency.set(idempotencyMapKey(entry.scope, entry.idempotencyKey), { ...entry });
  }

  private decodeRows<T>(table: EmbeddedRegistryTable, codec: CodecLike<T>, transaction?: EmbeddedRegistryTransaction): T[] {
    const rows = transaction === undefined ? this.persistence!.readTable(table) : transaction.listRecords(table);
    return rows.map((document) => codec.deserialize(document));
  }

  private reloadFromRegistry(transaction?: EmbeddedRegistryTransaction): void {
    if (this.persistence === undefined) return;
    const idempotency = (transaction === undefined ? this.persistence.readIdempotency() : transaction.listIdempotency())
      .filter((entry) => ["tenant_records", "lifecycle_operations", "artifact_records", "download_grants", "erasure_records", "retention_policies", "legal_holds", "schema_units"].includes(entry.recordTable));
    this.loadSeed({
      tenants: this.decodeRows("tenant_records", tenantRecordCodec, transaction),
      lifecycleOperations: this.decodeRows("lifecycle_operations", lifecycleOperationRecordCodec, transaction),
      artifacts: this.decodeRows("artifact_records", artifactRecordCodec, transaction),
      downloadGrants: this.decodeRows("download_grants", downloadGrantCodec, transaction),
      erasures: this.decodeRows("erasure_records", erasureRecordCodec, transaction),
      retentionPolicies: this.decodeRows("retention_policies", retentionPolicyCodec, transaction),
      legalHolds: this.decodeRows("legal_holds", legalHoldCodec, transaction),
      schemaUnits: this.decodeRows("schema_units", schemaUnitRecordCodec, transaction),
      idempotency,
    });
  }

  private refreshFromRegistry(): void {
    if (this.persistence !== undefined && this.activeRegistryTransaction === undefined) this.reloadFromRegistry();
  }

  private writeTransaction<T>(callback: () => T): T {
    if (this.persistence === undefined || this.activeRegistryTransaction !== undefined) return callback();
    return this.persistence.transaction((transaction) => {
      this.activeRegistryTransaction = transaction;
      try {
        this.reloadFromRegistry(transaction);
        return callback();
      } finally {
        this.activeRegistryTransaction = undefined;
      }
    });
  }

  private insertPersistedRecord<T>(table: EmbeddedRegistryTable, key: string, codec: CodecLike<T>, record: T): void {
    this.activeRegistryTransaction?.insertRecord(table, key, codec.serialize(record));
  }

  private updatePersistedRecordCas<T>(table: EmbeddedRegistryTable, key: string, expectedRecordVersion: bigint, codec: CodecLike<T>, record: T, op: string): void {
    const transaction = this.activeRegistryTransaction;
    if (transaction === undefined) return;
    if (!transaction.updateRecordCas(table, key, expectedRecordVersion, codec.serialize(record))) {
      throw conflict(op, "record version did not match the durable row CAS", expectedRecordVersion);
    }
  }

  private upsertPersistedRecord<T>(table: EmbeddedRegistryTable, key: string, codec: CodecLike<T>, record: T & VersionedRecord, op: string): void {
    const transaction = this.activeRegistryTransaction;
    if (transaction === undefined) return;
    const existing = transaction.readRecord(table, key);
    if (existing === undefined) {
      transaction.insertRecord(table, key, codec.serialize(record));
      return;
    }
    const expected = BigInt(String(existing.recordVersion ?? "0"));
    if (!transaction.updateRecordCas(table, key, expected, codec.serialize(record))) {
      throw conflict(op, "record version did not match the durable row CAS", expected);
    }
  }

  snapshot(): EmbeddedTenantDirectorySeed {
    return {
      tenants: [...this.tenantsByKey.values()].map((r) => cloneWithCodec(tenantRecordCodec, r)),
      lifecycleOperations: [...this.lifecycleOperations.values()].map((r) => cloneWithCodec(lifecycleOperationRecordCodec, r)),
      artifacts: [...this.artifacts.values()].map((r) => cloneWithCodec(artifactRecordCodec, r)),
      downloadGrants: [...this.downloadGrants.values()].map((r) => cloneWithCodec(downloadGrantCodec, r)),
      erasures: [...this.erasures.values()].map((r) => cloneWithCodec(erasureRecordCodec, r)),
      retentionPolicies: [...this.retentionPolicies.values()].map((r) => cloneWithCodec(retentionPolicyCodec, r)),
      legalHolds: [...this.legalHolds.values()].map((r) => cloneWithCodec(legalHoldCodec, r)),
      schemaUnits: [...this.schemaUnits.values()].map((r) => cloneWithCodec(schemaUnitRecordCodec, r)),
      idempotency: [...this.idempotency.values()].map((entry) => ({ ...entry })).sort((left, right) => `${left.scope}\0${left.idempotencyKey}`.localeCompare(`${right.scope}\0${right.idempotencyKey}`)),
    };
  }

  async getTenantById(tenantId: TenantId, options?: CallOptions): Promise<TenantRecord> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.getTenantById");
    this.refreshFromRegistry();
    const key = this.tenantIdIndex.get(tenantId);
    const record = key === undefined ? undefined : this.tenantsByKey.get(key);
    if (record === undefined) throw tenantNotFound("EmbeddedTenantDirectory.getTenantById");
    return cloneWithCodec(tenantRecordCodec, record);
  }

  async getTenantByKey(tenantKey: TenantKey, options?: CallOptions): Promise<TenantRecord> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.getTenantByKey");
    this.refreshFromRegistry();
    const record = this.tenantsByKey.get(tenantKey);
    if (record === undefined) throw tenantNotFound("EmbeddedTenantDirectory.getTenantByKey");
    return cloneWithCodec(tenantRecordCodec, record);
  }

  async createTenant(record: TenantRecord, idempotencyKey: string, options?: CallOptions): Promise<TenantRecord> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.createTenant");
    const validated = cloneWithCodec(tenantRecordCodec, record);
    return this.writeTransaction(() => this.createIdempotent(`provision${validated.tenantId === undefined ? "" : `:${validated.tenantId}`}`, idempotencyKey, "tenant_records", validated.tenantKey, () => {
      if (this.tenantsByKey.has(validated.tenantKey)) {
        throw conflict("EmbeddedTenantDirectory.createTenant", "tenant key already exists", validated.recordVersion);
      }
      if (validated.tenantId !== undefined) {
        const currentKey = this.tenantIdIndex.get(validated.tenantId);
        const current = currentKey === undefined ? undefined : this.tenantsByKey.get(currentKey);
        if (current !== undefined && current.state !== "purged" && current.state !== "erased") {
          throw conflict("EmbeddedTenantDirectory.createTenant", "a nonterminal tenant incarnation already exists for tenantId", current.recordVersion);
        }
      }
      this.tenantsByKey.set(validated.tenantKey, validated);
      this.insertPersistedRecord("tenant_records", validated.tenantKey, tenantRecordCodec, validated);
      if (validated.tenantId !== undefined && validated.state !== "purged" && validated.state !== "erased") {
        this.tenantIdIndex.set(validated.tenantId, validated.tenantKey);
      }
      return validated;
    }, (key) => this.tenantsByKey.get(key as TenantKey)));
  }

  async compareAndSwapTenant(tenantKey: TenantKey, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<TenantRecord> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.compareAndSwapTenant");
    return this.writeTransaction(() => {
      const next = this.casMap(this.tenantsByKey, tenantKey, expectedRecordVersion, transition, tenantRecordCodec, "tenant_records", "EmbeddedTenantDirectory.compareAndSwapTenant");
      if (next.tenantId !== undefined) {
        if (next.state === "purged" || next.state === "erased") {
          if (this.tenantIdIndex.get(next.tenantId) === next.tenantKey) this.tenantIdIndex.delete(next.tenantId);
        } else {
          this.tenantIdIndex.set(next.tenantId, next.tenantKey);
        }
      }
      return next;
    });
  }

  async listTenants(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<TenantRecord>> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.listTenants");
    this.refreshFromRegistry();
    return filterAndPage([...this.tenantsByKey.values()].map((r) => cloneWithCodec(tenantRecordCodec, r)), filter, pageRequest, ["tenantKey"], "EmbeddedTenantDirectory.listTenants");
  }

  async createLifecycleOperation(record: LifecycleOperationRecord, idempotencyKey: string, options?: CallOptions): Promise<LifecycleOperationRecord> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.createLifecycleOperation");
    const validated = cloneWithCodec(lifecycleOperationRecordCodec, record);
    return this.writeTransaction(() => this.createIdempotent(`${validated.kind}:${validated.tenantKey}`, idempotencyKey, "lifecycle_operations", validated.operationId, () => {
      if (this.lifecycleOperations.has(validated.operationId)) {
        throw conflict("EmbeddedTenantDirectory.createLifecycleOperation", "lifecycle operation id already exists", validated.recordVersion);
      }
      this.lifecycleOperations.set(validated.operationId, validated);
      this.insertPersistedRecord("lifecycle_operations", validated.operationId, lifecycleOperationRecordCodec, validated);
      return validated;
    }, (key) => this.lifecycleOperations.get(key)));
  }

  async getLifecycleOperation(operationId: string, options?: CallOptions): Promise<LifecycleOperationRecord> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.getLifecycleOperation");
    this.refreshFromRegistry();
    const record = this.lifecycleOperations.get(operationId);
    if (record === undefined) throw controlPlaneRecordNotFound("EmbeddedTenantDirectory.getLifecycleOperation");
    return cloneWithCodec(lifecycleOperationRecordCodec, record);
  }

  async compareAndSwapLifecycleOperation(operationId: string, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<LifecycleOperationRecord> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.compareAndSwapLifecycleOperation");
    return this.writeTransaction(() => this.casMap(this.lifecycleOperations, operationId, expectedRecordVersion, transition, lifecycleOperationRecordCodec, "lifecycle_operations", "EmbeddedTenantDirectory.compareAndSwapLifecycleOperation"));
  }

  async listLifecycleOperations(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<LifecycleOperationRecord>> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.listLifecycleOperations");
    this.refreshFromRegistry();
    return filterAndPage([...this.lifecycleOperations.values()].map((r) => cloneWithCodec(lifecycleOperationRecordCodec, r)), filter, pageRequest, ["operationId"], "EmbeddedTenantDirectory.listLifecycleOperations");
  }

  async putArtifactRecord(record: ArtifactRecord, options?: CallOptions): Promise<ArtifactRecord> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.putArtifactRecord");
    const validated = cloneWithCodec(artifactRecordCodec, record);
    return this.writeTransaction(() => {
      this.upsertPersistedRecord("artifact_records", validated.artifactId, artifactRecordCodec, validated, "EmbeddedTenantDirectory.putArtifactRecord");
      this.artifacts.set(validated.artifactId, validated);
      return cloneWithCodec(artifactRecordCodec, validated);
    });
  }

  async getArtifactRecord(artifactId: string, options?: CallOptions): Promise<ArtifactRecord> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.getArtifactRecord");
    this.refreshFromRegistry();
    const record = this.artifacts.get(artifactId);
    if (record === undefined) throw new TenantDbError("ARTIFACT_NOT_FOUND", { op: "EmbeddedTenantDirectory.getArtifactRecord", backend: "registry", retryable: false, message: "artifact record was not found" });
    return cloneWithCodec(artifactRecordCodec, record);
  }

  async compareAndSwapArtifact(artifactId: string, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<ArtifactRecord> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.compareAndSwapArtifact");
    return this.writeTransaction(() => this.casMap(this.artifacts, artifactId, expectedRecordVersion, transition, artifactRecordCodec, "artifact_records", "EmbeddedTenantDirectory.compareAndSwapArtifact"));
  }

  async listArtifacts(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<ArtifactRecord>> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.listArtifacts");
    this.refreshFromRegistry();
    return filterAndPage([...this.artifacts.values()].map((r) => cloneWithCodec(artifactRecordCodec, r)), filter, pageRequest, ["artifactId"], "EmbeddedTenantDirectory.listArtifacts");
  }

  async createDownloadGrant(record: DownloadGrant, idempotencyKey: string, options?: CallOptions): Promise<DownloadGrant> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.createDownloadGrant");
    const validated = cloneWithCodec(downloadGrantCodec, record);
    return this.writeTransaction(() => this.createIdempotent(`download-grant:${validated.tenantKey}`, idempotencyKey, "download_grants", validated.grantId, () => {
      if (this.downloadGrants.has(validated.grantId)) throw conflict("EmbeddedTenantDirectory.createDownloadGrant", "download grant id already exists", validated.recordVersion);
      this.downloadGrants.set(validated.grantId, validated);
      this.insertPersistedRecord("download_grants", validated.grantId, downloadGrantCodec, validated);
      return validated;
    }, (key) => this.downloadGrants.get(key)));
  }

  async getDownloadGrant(grantId: string, options?: CallOptions): Promise<DownloadGrant> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.getDownloadGrant");
    this.refreshFromRegistry();
    const record = this.downloadGrants.get(grantId);
    if (record === undefined) throw controlPlaneRecordNotFound("EmbeddedTenantDirectory.getDownloadGrant");
    return cloneWithCodec(downloadGrantCodec, record);
  }

  async compareAndSwapDownloadGrant(grantId: string, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<DownloadGrant> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.compareAndSwapDownloadGrant");
    return this.writeTransaction(() => this.casMap(this.downloadGrants, grantId, expectedRecordVersion, transition, downloadGrantCodec, "download_grants", "EmbeddedTenantDirectory.compareAndSwapDownloadGrant"));
  }

  async listDownloadGrants(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<DownloadGrant>> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.listDownloadGrants");
    this.refreshFromRegistry();
    return filterAndPage([...this.downloadGrants.values()].map((r) => cloneWithCodec(downloadGrantCodec, r)), filter, pageRequest, ["grantId"], "EmbeddedTenantDirectory.listDownloadGrants");
  }

  async putErasureRecord(record: ErasureRecord, idempotencyKey: string, options?: CallOptions): Promise<ErasureRecord> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.putErasureRecord");
    const validated = cloneWithCodec(erasureRecordCodec, record);
    return this.writeTransaction(() => this.createIdempotent("erasure", idempotencyKey, "erasure_records", validated.erasureId, () => {
      this.erasures.set(validated.erasureId, validated);
      this.insertPersistedRecord("erasure_records", validated.erasureId, erasureRecordCodec, validated);
      return validated;
    }, (key) => this.erasures.get(key)));
  }

  async getErasureRecord(erasureId: string, options?: CallOptions): Promise<ErasureRecord> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.getErasureRecord");
    this.refreshFromRegistry();
    const record = this.erasures.get(erasureId);
    if (record === undefined) throw controlPlaneRecordNotFound("EmbeddedTenantDirectory.getErasureRecord");
    return cloneWithCodec(erasureRecordCodec, record);
  }

  async compareAndSwapErasure(erasureId: string, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<ErasureRecord> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.compareAndSwapErasure");
    return this.writeTransaction(() => this.casMap(this.erasures, erasureId, expectedRecordVersion, transition, erasureRecordCodec, "erasure_records", "EmbeddedTenantDirectory.compareAndSwapErasure"));
  }

  async listErasureTombstones(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<ErasureRecord>> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.listErasureTombstones");
    this.refreshFromRegistry();
    return filterAndPage([...this.erasures.values()].map((r) => cloneWithCodec(erasureRecordCodec, r)), filter, pageRequest, ["erasureId"], "EmbeddedTenantDirectory.listErasureTombstones");
  }

  async getRetentionPolicy(retentionClass: string, options?: CallOptions): Promise<RetentionPolicy> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.getRetentionPolicy");
    this.refreshFromRegistry();
    const record = this.retentionPolicies.get(retentionClass);
    if (record === undefined) throw controlPlaneRecordNotFound("EmbeddedTenantDirectory.getRetentionPolicy");
    return cloneWithCodec(retentionPolicyCodec, record);
  }

  async putRetentionPolicy(policy: RetentionPolicy, options?: CallOptions): Promise<RetentionPolicy> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.putRetentionPolicy");
    const validated = cloneWithCodec(retentionPolicyCodec, policy);
    return this.writeTransaction(() => {
      this.upsertPersistedRecord("retention_policies", validated.retentionClass, retentionPolicyCodec, validated, "EmbeddedTenantDirectory.putRetentionPolicy");
      this.retentionPolicies.set(validated.retentionClass, validated);
      return cloneWithCodec(retentionPolicyCodec, validated);
    });
  }

  async putLegalHold(hold: LegalHold, options?: CallOptions): Promise<LegalHold> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.putLegalHold");
    const validated = cloneWithCodec(legalHoldCodec, hold);
    return this.writeTransaction(() => {
      this.upsertPersistedRecord("legal_holds", validated.legalHoldId, legalHoldCodec, validated, "EmbeddedTenantDirectory.putLegalHold");
      this.legalHolds.set(validated.legalHoldId, validated);
      return cloneWithCodec(legalHoldCodec, validated);
    });
  }

  async getLegalHold(legalHoldId: string, options?: CallOptions): Promise<LegalHold> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.getLegalHold");
    this.refreshFromRegistry();
    const record = this.legalHolds.get(legalHoldId);
    if (record === undefined) throw new TenantDbError("LEGAL_HOLD_ACTIVE", { op: "EmbeddedTenantDirectory.getLegalHold", backend: "registry", retryable: false, message: "legal hold was not found" });
    return cloneWithCodec(legalHoldCodec, record);
  }

  async listLegalHolds(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<LegalHold>> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.listLegalHolds");
    this.refreshFromRegistry();
    return filterAndPage([...this.legalHolds.values()].map((r) => cloneWithCodec(legalHoldCodec, r)), filter, pageRequest, ["legalHoldId"], "EmbeddedTenantDirectory.listLegalHolds");
  }

  async compareAndSwapLegalHold(legalHoldId: string, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<LegalHold> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.compareAndSwapLegalHold");
    return this.writeTransaction(() => this.casMap(this.legalHolds, legalHoldId, expectedRecordVersion, transition, legalHoldCodec, "legal_holds", "EmbeddedTenantDirectory.compareAndSwapLegalHold"));
  }

  async getSchemaUnit(schemaUnitId: string, options?: CallOptions): Promise<SchemaUnitRecord> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.getSchemaUnit");
    this.refreshFromRegistry();
    const record = this.schemaUnits.get(schemaUnitId);
    if (record === undefined) throw controlPlaneRecordNotFound("EmbeddedTenantDirectory.getSchemaUnit");
    return cloneWithCodec(schemaUnitRecordCodec, record);
  }

  async putSchemaUnit(record: SchemaUnitRecord, options?: CallOptions): Promise<SchemaUnitRecord> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.putSchemaUnit");
    const validated = cloneWithCodec(schemaUnitRecordCodec, record);
    return this.writeTransaction(() => {
      this.upsertPersistedRecord("schema_units", validated.schemaUnitId, schemaUnitRecordCodec, validated, "EmbeddedTenantDirectory.putSchemaUnit");
      this.schemaUnits.set(validated.schemaUnitId, validated);
      return cloneWithCodec(schemaUnitRecordCodec, validated);
    });
  }

  async compareAndSwapSchemaUnit(schemaUnitId: string, expectedRecordVersion: bigint, transition: StoreTransition, options?: CallOptions): Promise<SchemaUnitRecord> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.compareAndSwapSchemaUnit");
    return this.writeTransaction(() => this.casMap(this.schemaUnits, schemaUnitId, expectedRecordVersion, transition, schemaUnitRecordCodec, "schema_units", "EmbeddedTenantDirectory.compareAndSwapSchemaUnit"));
  }

  async listSchemaUnits(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<SchemaUnitRecord>> {
    assertOperationCanStart(options, "EmbeddedTenantDirectory.listSchemaUnits");
    this.refreshFromRegistry();
    return filterAndPage([...this.schemaUnits.values()].map((r) => cloneWithCodec(schemaUnitRecordCodec, r)), filter, pageRequest, ["schemaUnitId"], "EmbeddedTenantDirectory.listSchemaUnits");
  }

  private createIdempotent<T>(scope: string, key: string, recordTable: string, recordKey: string, create: () => T, lookup: (key: string) => T | undefined): T {
    const idempotencyKey = key.length === 0 ? recordKey : key;
    const idemKey = idempotencyMapKey(scope, idempotencyKey);
    const existingEntry = this.idempotency.get(idemKey);
    if (existingEntry !== undefined) {
      if (existingEntry.recordTable !== recordTable) {
        throw conflict("EmbeddedTenantDirectory.createIdempotent", "idempotency key resolved to a different control-plane record table");
      }
      const existing = lookup(existingEntry.recordKey);
      if (existing !== undefined) return existing;
      throw conflict("EmbeddedTenantDirectory.createIdempotent", "idempotency key resolved to a missing control-plane record");
    }
    const created = create();
    const entry = { scope, idempotencyKey, recordTable, recordKey, createdAtUnixMs: Date.now() };
    this.idempotency.set(idemKey, entry);
    this.activeRegistryTransaction?.insertIdempotency(entry);
    return created;
  }

  private casMap<T extends VersionedRecord>(
    map: Map<string, T>,
    key: string,
    expectedRecordVersion: bigint,
    transition: StoreTransition,
    codec: CodecLike<T>,
    table: EmbeddedRegistryTable,
    op: string,
  ): T {
    const current = map.get(key);
    if (current === undefined) throw controlPlaneRecordNotFound(op);
    if (current.recordVersion !== expectedRecordVersion) {
      throw conflict(op, "record version did not match the conditional transition", current.recordVersion);
    }
    const next = applyStoreTransition(codec, current, transition, op);
    this.updatePersistedRecordCas(table, key, expectedRecordVersion, codec, next, op);
    map.set(key, next);
    return cloneWithCodec(codec, next);
  }
}

function idempotencyMapKey(scope: string, key: string): string {
  return `${scope}\0${key}`;
}
