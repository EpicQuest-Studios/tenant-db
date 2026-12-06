import { realpathSync, statSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import type { CallOptions, Page, PageRequest } from "../core/call-options.js";
import type { JsonObject, JsonValue } from "../core/canonical-json.js";
import { TenantDbError } from "../core/errors.js";
import type { InstanceId } from "../core/ids.js";
import { attestationEvidenceCodec, instanceRecordCodec, type AttestationEvidence, type InstanceRecord } from "../core/records.js";
import type { InstanceDirectory, SerializableFilter } from "../core/ports.js";
import {
  assertPostgresRegistryOperation,
  clonePostgresRegistryRecord,
  filterAndPagePostgresRegistryRows,
  postgresRegistryConflict,
  postgresRegistryNotFound,
  postgresRegistryNow,
  type PostgresCanonicalRegistryStore,
} from "./registry-core.js";

const ACCEPTED_DEATH_ATTESTATION_KINDS = new Set(["operator-approved", "orchestrator-deleted", "storage-detached", "instance-terminated"]);
const STORAGE_IDENTITY_METADATA_KEY = "tenantDb.localStorageIdentity";
const STORAGE_IDENTITY_PROOF = "realpath-device-inode";

function clone(record: InstanceRecord): InstanceRecord {
  return clonePostgresRegistryRecord(instanceRecordCodec, record);
}

function conflict(op: string, message: string, version?: bigint): TenantDbError {
  return postgresRegistryConflict(op, message, version);
}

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

function validIdentityNumber(value: number): boolean {
  return Number.isSafeInteger(value) && value >= 0;
}

function currentStorageIdentity(instance: { readonly storageAffinity?: string | undefined }): StorageIdentity | undefined {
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

function durableStorageIdentity(instance: { readonly metadata?: JsonObject | undefined }): StorageIdentity | undefined {
  const value = instance.metadata?.[STORAGE_IDENTITY_METADATA_KEY];
  if (typeof value !== "object" || value === null || Array.isArray(value)) return undefined;
  const identity = value as JsonObject;
  if (identity.proof !== STORAGE_IDENTITY_PROOF) return undefined;
  const { realPath, device, inode } = identity;
  if (typeof realPath !== "string" || realPath.length === 0 || typeof device !== "number" || typeof inode !== "number" || !validIdentityNumber(device) || !validIdentityNumber(inode)) return undefined;
  return { realPath, device, inode };
}

function identitiesEqual(left: StorageIdentity, right: StorageIdentity): boolean {
  return left.realPath === right.realPath && left.device === right.device && left.inode === right.inode;
}

function withVerifiedStorageIdentity(record: InstanceRecord): InstanceRecord {
  const metadata: Record<string, JsonValue> = { ...(record.metadata ?? {}) };
  delete metadata[STORAGE_IDENTITY_METADATA_KEY];
  const identity = currentStorageIdentity(record);
  if (identity !== undefined) {
    metadata[STORAGE_IDENTITY_METADATA_KEY] = { proof: STORAGE_IDENTITY_PROOF, realPath: identity.realPath, device: identity.device, inode: identity.inode };
  }
  const { metadata: _metadata, ...without } = record;
  return clone({ ...without, ...(Object.keys(metadata).length === 0 ? {} : { metadata }) } as InstanceRecord);
}

function preservedUserMetadataWithCurrentStorageIdentity(existingMetadata: JsonObject | undefined, verifiedInputMetadata: JsonObject | undefined): JsonObject | undefined {
  const metadata: Record<string, JsonValue> = { ...(existingMetadata ?? {}) };
  delete metadata[STORAGE_IDENTITY_METADATA_KEY];
  const identity = verifiedInputMetadata?.[STORAGE_IDENTITY_METADATA_KEY];
  if (identity !== undefined) metadata[STORAGE_IDENTITY_METADATA_KEY] = identity;
  return Object.keys(metadata).length === 0 ? undefined : metadata;
}

function verifiedStorageIdentity(instance: InstanceRecord): StorageIdentity | undefined {
  const durable = durableStorageIdentity(instance);
  const current = currentStorageIdentity(instance);
  return durable !== undefined && current !== undefined && identitiesEqual(durable, current) ? current : undefined;
}

/** PostgreSQL instance membership catalog. Heartbeats are hints only; ownership is never rescinded by membership state. */
export class PostgresInstanceDirectory implements InstanceDirectory {
  constructor(private readonly store: PostgresCanonicalRegistryStore, private readonly selfInstanceId?: InstanceId) {}

  private async getRequired(instanceId: InstanceId, op: string, lock = false): Promise<InstanceRecord> {
    return await this.store.transaction(async (tx) => {
      const record = await tx.readRecord("instance_records", instanceId, instanceRecordCodec, lock);
      if (record === undefined) throw postgresRegistryNotFound(op);
      return record;
    });
  }

  async registerInstance(record: InstanceRecord, options?: CallOptions): Promise<InstanceRecord> {
    const op = "PostgresInstanceDirectory.registerInstance";
    assertPostgresRegistryOperation(options, op);
    const requested = clone(record);
    const input = withVerifiedStorageIdentity(requested);
    const inputMetadataSupplied = requested.metadata !== undefined;
    return await this.store.transaction(async (tx) => {
      const existing = await tx.readRecord("instance_records", input.instanceId, instanceRecordCodec, true);
      if (existing === undefined) {
        await tx.insertRecord("instance_records", input.instanceId, instanceRecordCodec, input, op);
        return clone(input);
      }
      if (existing.state === "decommissioned") throw conflict(op, "decommissioned logical instance identity cannot be re-registered", existing.recordVersion);
      if (existing.storageAffinity !== input.storageAffinity) throw conflict(op, "logical instance identity cannot change storage affinity", existing.recordVersion);
      const metadata = inputMetadataSupplied ? input.metadata : preservedUserMetadataWithCurrentStorageIdentity(existing.metadata, input.metadata);
      const { metadata: _existingMetadata, ...existingWithoutMetadata } = existing;
      const next = clone({
        ...existingWithoutMetadata,
        incarnationId: input.incarnationId,
        state: input.state === "joining" || input.state === "active" ? input.state : existing.state,
        ...(input.capacityWeight === undefined ? {} : { capacityWeight: input.capacityWeight }),
        ...(input.endpoint === undefined ? {} : { endpoint: input.endpoint }),
        startedAt: input.startedAt,
        ...(input.lastHeartbeatAt === undefined ? {} : { lastHeartbeatAt: input.lastHeartbeatAt }),
        ...(metadata === undefined ? {} : { metadata }),
        recordVersion: existing.recordVersion + 1n,
      } as InstanceRecord);
      await tx.updateRecordCas("instance_records", input.instanceId, existing.recordVersion, instanceRecordCodec, next, op);
      return next;
    });
  }

  async heartbeat(instanceId: InstanceId, incarnationId: string, expectedRecordVersion: bigint, options?: CallOptions): Promise<InstanceRecord> {
    const op = "PostgresInstanceDirectory.heartbeat";
    assertPostgresRegistryOperation(options, op);
    return await this.store.transaction(async (tx) => {
      const current = await tx.readRecord("instance_records", instanceId, instanceRecordCodec, true);
      if (current === undefined) throw postgresRegistryNotFound(op);
      if (current.recordVersion !== expectedRecordVersion || current.incarnationId !== incarnationId) throw conflict(op, "instance heartbeat incarnation or version is stale", current.recordVersion);
      if (current.state === "decommissioned") throw conflict(op, "decommissioned instance cannot heartbeat", current.recordVersion);
      const next = clone({ ...current, lastHeartbeatAt: postgresRegistryNow(), recordVersion: current.recordVersion + 1n } as InstanceRecord);
      await tx.updateRecordCas("instance_records", instanceId, expectedRecordVersion, instanceRecordCodec, next, op);
      return next;
    });
  }

  async getInstance(instanceId: InstanceId, options?: CallOptions): Promise<InstanceRecord> {
    const op = "PostgresInstanceDirectory.getInstance";
    assertPostgresRegistryOperation(options, op);
    return await this.getRequired(instanceId, op);
  }

  async self(options?: CallOptions): Promise<InstanceRecord> {
    const op = "PostgresInstanceDirectory.self";
    assertPostgresRegistryOperation(options, op);
    if (this.selfInstanceId === undefined) throw conflict(op, "self instance identity is not configured");
    return await this.getInstance(this.selfInstanceId, options);
  }

  async listEligible(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<InstanceRecord>> {
    const op = "PostgresInstanceDirectory.listEligible";
    assertPostgresRegistryOperation(options, op);
    return await this.store.transaction(async (tx) => {
      const rows = (await tx.listRecords("instance_records", instanceRecordCodec)).filter((record) => record.state === "active" || record.state === "joining");
      return filterAndPagePostgresRegistryRows(rows, filter, pageRequest, ["instanceId"], op);
    });
  }

  async markDraining(instanceId: InstanceId, expectedRecordVersion: bigint, options?: CallOptions): Promise<InstanceRecord> {
    const op = "PostgresInstanceDirectory.markDraining";
    assertPostgresRegistryOperation(options, op);
    return await this.store.transaction(async (tx) => {
      const current = await tx.readRecord("instance_records", instanceId, instanceRecordCodec, true);
      if (current === undefined) throw postgresRegistryNotFound(op);
      if (current.recordVersion !== expectedRecordVersion) throw conflict(op, "instance record version did not match drain request", current.recordVersion);
      if (current.state === "decommissioned") throw conflict(op, "decommissioned instance cannot be marked draining", current.recordVersion);
      if (current.state === "draining") return current;
      const next = clone({ ...current, state: "draining", recordVersion: current.recordVersion + 1n } as InstanceRecord);
      await tx.updateRecordCas("instance_records", instanceId, expectedRecordVersion, instanceRecordCodec, next, op);
      return next;
    });
  }

  async isStorageCompatible(sourceInstanceId: InstanceId, targetInstanceId: InstanceId, options?: CallOptions): Promise<boolean> {
    const op = "PostgresInstanceDirectory.isStorageCompatible";
    assertPostgresRegistryOperation(options, op);
    return await this.store.transaction(async (tx) => {
      const source = await tx.readRecord("instance_records", sourceInstanceId, instanceRecordCodec);
      const target = await tx.readRecord("instance_records", targetInstanceId, instanceRecordCodec);
      if (source === undefined || target === undefined) return false;
      const left = verifiedStorageIdentity(source);
      const right = verifiedStorageIdentity(target);
      return left !== undefined && right !== undefined && identitiesEqual(left, right);
    });
  }

  async attestDecommissioned(instanceId: InstanceId, evidence: AttestationEvidence, options?: CallOptions): Promise<InstanceRecord> {
    const op = "PostgresInstanceDirectory.attestDecommissioned";
    assertPostgresRegistryOperation(options, op);
    const checked = attestationEvidenceCodec.deserialize(attestationEvidenceCodec.serialize(evidence));
    if (!ACCEPTED_DEATH_ATTESTATION_KINDS.has(checked.kind) || checked.reversible) {
      throw new TenantDbError("MOVEMENT_BLOCKED", { op, backend: "registry", retryable: false, message: "heartbeat suspicion, reversible evidence, or unaccepted evidence never proves source death" });
    }
    if (checked.expiresAt !== undefined && Date.parse(checked.expiresAt) <= Date.now()) {
      throw new TenantDbError("MOVEMENT_BLOCKED", { op, backend: "registry", retryable: false, message: "source-death attestation evidence is expired" });
    }
    return await this.store.transaction(async (tx) => {
      const current = await tx.readRecord("instance_records", instanceId, instanceRecordCodec, true);
      if (current === undefined) throw postgresRegistryNotFound(op);
      const decommissionAttestation = attestationEvidenceCodec.serialize(checked);
      const existingAttestation = current.metadata?.decommissionAttestation;
      if (current.state === "decommissioned" && existingAttestation !== undefined) {
        if (JSON.stringify(existingAttestation) === JSON.stringify(decommissionAttestation)) return clone(current);
      }
      const metadata = { ...(current.metadata ?? {}), decommissionAttestation } as JsonObject;
      const next = clone({ ...current, state: "decommissioned", metadata, recordVersion: current.recordVersion + 1n } as InstanceRecord);
      await tx.updateRecordCas("instance_records", instanceId, current.recordVersion, instanceRecordCodec, next, op);
      return next;
    });
  }
}
