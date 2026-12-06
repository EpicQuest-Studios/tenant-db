import { realpathSync, statSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import type { JsonObject, JsonValue } from "../core/canonical-json.js";
import { assertOperationCanStart, normalizePageRequest, type CallOptions, type Page, type PageRequest } from "../core/call-options.js";
import type { EmbeddedRegistryIdempotencyEntry, EmbeddedRegistryPersistence, EmbeddedRegistryTransaction } from "../core/embedded-registry.js";
import { TenantDbError } from "../core/errors.js";
import type { InstanceId } from "../core/ids.js";
import { attestationEvidenceCodec, instanceRecordCodec, type AttestationEvidence, type InstanceRecord } from "../core/records.js";
import type { InstanceDirectory, SerializableFilter } from "../core/ports.js";
import { epochMillisecondsToTimestamp } from "../core/timestamps.js";

export interface EmbeddedInstanceDirectorySeed {
  readonly instances?: readonly InstanceRecord[];
  readonly persistence?: EmbeddedRegistryPersistence;
  readonly selfInstanceId?: InstanceId;
}

function now() { return epochMillisecondsToTimestamp(Date.now()); }
function clone(record: InstanceRecord): InstanceRecord { return instanceRecordCodec.deserialize(instanceRecordCodec.serialize(record)); }
function conflict(op: string, message: string, recordVersion?: bigint): TenantDbError {
  return new TenantDbError("REGISTRY_CONFLICT", { op, backend: "registry", retryable: false, message, ...(recordVersion === undefined ? {} : { recordVersion }) });
}
function notFound(op: string): TenantDbError {
  return new TenantDbError("OWNER_NOT_FOUND", { op, backend: "registry", retryable: false, message: "instance record was not found" });
}
function cursor(offset: number): string { return Buffer.from(JSON.stringify({ v: 1, offset })).toString("base64url"); }
function offset(value: string | undefined, op: string): number {
  if (value === undefined) return 0;
  try { const parsed = JSON.parse(Buffer.from(value, "base64url").toString("utf8")) as { v?: unknown; offset?: unknown }; if (parsed.v === 1 && Number.isSafeInteger(parsed.offset) && (parsed.offset as number) >= 0) return parsed.offset as number; } catch { }
  throw conflict(op, "instance list cursor is invalid");
}
function matches(record: InstanceRecord, filter: SerializableFilter): boolean {
  return Object.entries(filter).every(([key, expected]) => (record as unknown as Record<string, unknown>)[key] === expected);
}

const ACCEPTED_DEATH_ATTESTATION_KINDS = new Set(["operator-approved", "orchestrator-deleted", "storage-detached", "instance-terminated"]);

/**
 * Embedded/local InstanceDirectory. With SqliteEmbeddedRegistryPersistence it is
 * durable and safe for same-machine multi-process use; heartbeats remain hints
 * and never rescind ownership.
 */
export class EmbeddedInstanceDirectory implements InstanceDirectory {
  private readonly instances = new Map<string, InstanceRecord>();
  private readonly persistence: EmbeddedRegistryPersistence | undefined;
  private activeTransaction: EmbeddedRegistryTransaction | undefined;

  constructor(private readonly seed: EmbeddedInstanceDirectorySeed = {}) {
    this.persistence = seed.persistence;
    for (const instance of seed.instances ?? []) this.instances.set(instance.instanceId, withVerifiedStorageIdentity(clone(instance)));
    this.reload();
  }

  private reload(transaction?: EmbeddedRegistryTransaction): void {
    if (this.persistence === undefined) return;
    const rows = transaction === undefined ? this.persistence.readTable("instance_records") : transaction.listRecords("instance_records");
    this.instances.clear();
    for (const row of rows) {
      const record = instanceRecordCodec.deserialize(row);
      this.instances.set(record.instanceId, record);
    }
  }
  private refresh(): void { if (this.persistence !== undefined && this.activeTransaction === undefined) this.reload(); }
  private write<T>(callback: () => T): T {
    if (this.persistence === undefined || this.activeTransaction !== undefined) return callback();
    return this.persistence.transaction((transaction) => {
      this.activeTransaction = transaction;
      try { this.reload(transaction); return callback(); } finally { this.activeTransaction = undefined; }
    });
  }
  private persistInsert(record: InstanceRecord): void { this.activeTransaction?.insertRecord("instance_records", record.instanceId, instanceRecordCodec.serialize(record)); }
  private persistCas(record: InstanceRecord, expected: bigint, op: string): void {
    if (this.activeTransaction !== undefined && !this.activeTransaction.updateRecordCas("instance_records", record.instanceId, expected, instanceRecordCodec.serialize(record))) {
      throw conflict(op, "instance record durable row CAS failed", expected);
    }
  }

  async registerInstance(record: InstanceRecord, options?: CallOptions): Promise<InstanceRecord> {
    const op = "EmbeddedInstanceDirectory.registerInstance";
    assertOperationCanStart(options, op);
    const requested = clone(record);
    const input = withVerifiedStorageIdentity(requested);
    const inputMetadataSupplied = requested.metadata !== undefined;
    return this.write(() => {
      const existing = this.instances.get(input.instanceId);
      if (existing === undefined) {
        this.instances.set(input.instanceId, input);
        this.persistInsert(input);
        return clone(input);
      }
      if (existing.state === "decommissioned") throw conflict(op, "decommissioned logical instance identity cannot be re-registered", existing.recordVersion);
      if (existing.storageAffinity !== input.storageAffinity) throw conflict(op, "logical instance identity cannot change storage affinity", existing.recordVersion);
      const metadata = inputMetadataSupplied ? input.metadata : preservedUserMetadataWithCurrentStorageIdentity(existing.metadata, input.metadata);
      const { metadata: _existingMetadata, ...existingWithoutMetadata } = existing;
      const next = instanceRecordCodec.deserialize(instanceRecordCodec.serialize({
        ...existingWithoutMetadata,
        incarnationId: input.incarnationId,
        state: input.state === "joining" || input.state === "active" ? input.state : existing.state,
        ...(input.capacityWeight === undefined ? {} : { capacityWeight: input.capacityWeight }),
        ...(input.endpoint === undefined ? {} : { endpoint: input.endpoint }),
        startedAt: input.startedAt,
        lastHeartbeatAt: input.lastHeartbeatAt,
        ...(metadata === undefined ? {} : { metadata }),
        recordVersion: existing.recordVersion + 1n,
      } as InstanceRecord));
      this.persistCas(next, existing.recordVersion, op);
      this.instances.set(next.instanceId, next);
      return clone(next);
    });
  }

  async heartbeat(instanceId: InstanceId, incarnationId: string, expectedRecordVersion: bigint, options?: CallOptions): Promise<InstanceRecord> {
    const op = "EmbeddedInstanceDirectory.heartbeat";
    assertOperationCanStart(options, op);
    return this.write(() => {
      const current = this.instances.get(instanceId);
      if (current === undefined) throw notFound(op);
      if (current.recordVersion !== expectedRecordVersion || current.incarnationId !== incarnationId) throw conflict(op, "instance heartbeat incarnation or version is stale", current.recordVersion);
      if (current.state === "decommissioned") throw conflict(op, "decommissioned instance cannot heartbeat", current.recordVersion);
      const next = instanceRecordCodec.deserialize(instanceRecordCodec.serialize({ ...current, lastHeartbeatAt: now(), recordVersion: current.recordVersion + 1n } as InstanceRecord));
      this.persistCas(next, expectedRecordVersion, op);
      this.instances.set(instanceId, next);
      return clone(next);
    });
  }

  async getInstance(instanceId: InstanceId, options?: CallOptions): Promise<InstanceRecord> {
    const op = "EmbeddedInstanceDirectory.getInstance";
    assertOperationCanStart(options, op);
    this.refresh();
    const record = this.instances.get(instanceId);
    if (record === undefined) throw notFound(op);
    return clone(record);
  }

  async self(options?: CallOptions): Promise<InstanceRecord> {
    const op = "EmbeddedInstanceDirectory.self";
    assertOperationCanStart(options, op);
    if (this.seed.selfInstanceId === undefined) throw conflict(op, "self instance identity is not configured");
    return this.getInstance(this.seed.selfInstanceId, options);
  }

  async listEligible(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<InstanceRecord>> {
    const op = "EmbeddedInstanceDirectory.listEligible";
    assertOperationCanStart(options, op);
    this.refresh();
    const normalized = normalizePageRequest(pageRequest);
    const rows = [...this.instances.values()]
      .filter((record) => (record.state === "active" || record.state === "joining") && matches(record, filter))
      .sort((a, b) => a.instanceId.localeCompare(b.instanceId));
    const start = offset(normalized.cursor, op);
    const items = rows.slice(start, start + normalized.limit).map(clone);
    const end = start + items.length;
    return { items, ...(end < rows.length ? { nextCursor: cursor(end) } : {}) };
  }

  async markDraining(instanceId: InstanceId, expectedRecordVersion: bigint, options?: CallOptions): Promise<InstanceRecord> {
    const op = "EmbeddedInstanceDirectory.markDraining";
    assertOperationCanStart(options, op);
    return this.write(() => {
      const current = this.instances.get(instanceId);
      if (current === undefined) throw notFound(op);
      if (current.recordVersion !== expectedRecordVersion) throw conflict(op, "instance record version did not match drain request", current.recordVersion);
      if (current.state === "decommissioned") throw conflict(op, "decommissioned instance cannot be marked draining", current.recordVersion);
      if (current.state === "draining") return clone(current);
      const next = instanceRecordCodec.deserialize(instanceRecordCodec.serialize({ ...current, state: "draining", recordVersion: current.recordVersion + 1n } as InstanceRecord));
      this.persistCas(next, expectedRecordVersion, op);
      this.instances.set(instanceId, next);
      return clone(next);
    });
  }

  async isStorageCompatible(sourceInstanceId: InstanceId, targetInstanceId: InstanceId, options?: CallOptions): Promise<boolean> {
    const op = "EmbeddedInstanceDirectory.isStorageCompatible";
    assertOperationCanStart(options, op);
    this.refresh();
    const source = this.instances.get(sourceInstanceId);
    const target = this.instances.get(targetInstanceId);
    if (source === undefined || target === undefined) return false;
    return verifiedRealpathDeviceInodeMatch(source, target);
  }

  async attestDecommissioned(instanceId: InstanceId, evidence: AttestationEvidence, options?: CallOptions): Promise<InstanceRecord> {
    const op = "EmbeddedInstanceDirectory.attestDecommissioned";
    assertOperationCanStart(options, op);
    const checked = attestationEvidenceCodec.deserialize(attestationEvidenceCodec.serialize(evidence));
    if (!ACCEPTED_DEATH_ATTESTATION_KINDS.has(checked.kind)) {
      throw new TenantDbError("MOVEMENT_BLOCKED", { op, backend: "registry", retryable: false, message: "heartbeat suspicion or unaccepted evidence never proves source death" });
    }
    if (checked.expiresAt !== undefined && Date.parse(checked.expiresAt) <= Date.now()) {
      throw new TenantDbError("MOVEMENT_BLOCKED", { op, backend: "registry", retryable: false, message: "source-death attestation evidence is expired" });
    }
    return this.write(() => {
      const current = this.instances.get(instanceId);
      if (current === undefined) throw notFound(op);
      const next = instanceRecordCodec.deserialize(instanceRecordCodec.serialize({ ...current, state: "decommissioned", recordVersion: current.recordVersion + 1n } as InstanceRecord));
      this.persistCas(next, current.recordVersion, op);
      this.instances.set(instanceId, next);
      return clone(next);
    });
  }

  snapshot(): readonly InstanceRecord[] { return [...this.instances.values()].map(clone); }
}

export
function localStoragePath(value: string | undefined): string | undefined {
  if (value === undefined || value.length === 0) return undefined;
  try {
    if (value.startsWith("file://")) return fileURLToPath(value);
    if (path.isAbsolute(value)) return value;
    return undefined;
  } catch {
    return undefined;
  }
}

interface StorageIdentity {
  readonly realPath: string;
  readonly device: number;
  readonly inode: number;
}

type StorageIdentityBearer = {
  readonly storageAffinity?: string | undefined;
  readonly metadata?: JsonObject | undefined;
};

const STORAGE_IDENTITY_METADATA_KEY = "tenantDb.localStorageIdentity";
const STORAGE_IDENTITY_PROOF = "realpath-device-inode";

function validIdentityNumber(value: number): boolean {
  return Number.isSafeInteger(value) && value >= 0;
}

function storageIdentity(instance: { readonly storageAffinity?: string | undefined }): StorageIdentity | undefined {
  const local = localStoragePath(instance.storageAffinity);
  if (local === undefined) return undefined;
  try {
    const realPath = realpathSync(local);
    const stat = statSync(realPath);
    if (!stat.isDirectory() || !validIdentityNumber(stat.dev) || !validIdentityNumber(stat.ino)) return undefined;
    return { realPath, device: stat.dev, inode: stat.ino };
  } catch {
    return undefined;
  }
}

function storageIdentitiesEqual(left: StorageIdentity, right: StorageIdentity): boolean {
  return left.realPath === right.realPath && left.device === right.device && left.inode === right.inode;
}

function durableStorageIdentity(instance: StorageIdentityBearer): StorageIdentity | undefined {
  const value = instance.metadata?.[STORAGE_IDENTITY_METADATA_KEY];
  if (typeof value !== "object" || value === null || Array.isArray(value)) return undefined;
  const identity = value as JsonObject;
  if (identity.proof !== STORAGE_IDENTITY_PROOF) return undefined;
  const { realPath, device, inode } = identity;
  if (typeof realPath !== "string" || realPath.length === 0 || typeof device !== "number" || typeof inode !== "number" || !validIdentityNumber(device) || !validIdentityNumber(inode)) return undefined;
  return { realPath, device, inode };
}

function withVerifiedStorageIdentity(record: InstanceRecord): InstanceRecord {
  const metadata: Record<string, JsonValue> = { ...(record.metadata ?? {}) };
  delete metadata[STORAGE_IDENTITY_METADATA_KEY];
  const identity = storageIdentity(record);
  if (identity !== undefined) {
    metadata[STORAGE_IDENTITY_METADATA_KEY] = {
      proof: STORAGE_IDENTITY_PROOF,
      realPath: identity.realPath,
      device: identity.device,
      inode: identity.inode,
    };
  }
  const { metadata: _inputMetadata, ...withoutMetadata } = record;
  return instanceRecordCodec.deserialize(instanceRecordCodec.serialize({
    ...withoutMetadata,
    ...(Object.keys(metadata).length === 0 ? {} : { metadata }),
  } as InstanceRecord));
}

function preservedUserMetadataWithCurrentStorageIdentity(existingMetadata: JsonObject | undefined, verifiedInputMetadata: JsonObject | undefined): JsonObject | undefined {
  const metadata: Record<string, JsonValue> = { ...(existingMetadata ?? {}) };
  delete metadata[STORAGE_IDENTITY_METADATA_KEY];
  const identity = verifiedInputMetadata?.[STORAGE_IDENTITY_METADATA_KEY];
  if (identity !== undefined) metadata[STORAGE_IDENTITY_METADATA_KEY] = identity;
  return Object.keys(metadata).length === 0 ? undefined : metadata;
}

function verifiedStorageIdentity(instance: StorageIdentityBearer): StorageIdentity | undefined {
  const durable = durableStorageIdentity(instance);
  const current = storageIdentity(instance);
  if (durable === undefined || current === undefined || !storageIdentitiesEqual(durable, current)) return undefined;
  return current;
}

export function verifiedRealpathDeviceInodeMatch(source: StorageIdentityBearer, target: StorageIdentityBearer): boolean {
  const sourceIdentity = verifiedStorageIdentity(source);
  const targetIdentity = verifiedStorageIdentity(target);
  return sourceIdentity !== undefined && targetIdentity !== undefined && storageIdentitiesEqual(sourceIdentity, targetIdentity);
}

export type { EmbeddedRegistryIdempotencyEntry };
