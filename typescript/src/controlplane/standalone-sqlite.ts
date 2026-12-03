import path from "node:path";
import type { InstanceId } from "../core/ids.js";
import type { ReplicationAdapter } from "../core/ports.js";
import { placementNamespaceCodec, type PlacementNamespace } from "../core/records.js";
import { epochMillisecondsToTimestamp } from "../core/timestamps.js";
import { EmbeddedOwnershipStore } from "../ownership/embedded-ownership-store.js";
import { EmbeddedTenantDirectory } from "./embedded-tenant-directory.js";
import { SqliteTenantRuntime, type SqliteTenantRuntimeOptions } from "../sqlite/runtime.js";
import { SqliteEmbeddedRegistryPersistence } from "../sqlite/embedded-registry.js";
import type { SqliteEngineOptions } from "../sqlite/types.js";
import { LocalFileArtifactTransport } from "../transfer/local-artifact-transport.js";
import type { AuditSink, KeyProvider, TransferTransport } from "../core/ports.js";

export interface StandaloneSqliteRuntimeOptions extends SqliteEngineOptions {
  readonly storageRoot: string;
  readonly instanceId: InstanceId;
  readonly namespaceId?: string;
  readonly virtualShardCount?: number;
  readonly replicationAdapter?: Pick<ReplicationAdapter, "ownedObjects">;
  readonly replicationTechnologyVersion?: string;
  readonly artifactTransport?: TransferTransport;
  readonly keyProvider?: KeyProvider;
  readonly auditSink?: AuditSink;
  readonly defaultEncryptionKeyId?: string;
}

export interface StandaloneSqliteRuntime {
  readonly runtime: SqliteTenantRuntime;
  readonly tenantDirectory: EmbeddedTenantDirectory;
  readonly ownershipStore: EmbeddedOwnershipStore;
}

/**
 * Standalone-single-process composition root. Registry records are durable in
 * the local SQLite control-plane registry; tenant database bytes and metadata
 * are the durable local data-plane state in this profile.
 */
export function createStandaloneSqliteRuntime(options: StandaloneSqliteRuntimeOptions): StandaloneSqliteRuntime {
  const namespaceId = options.namespaceId ?? "default";
  const virtualShardCount = options.virtualShardCount ?? 1024;
  const createdAt = epochMillisecondsToTimestamp(Date.now());
  const persistence = new SqliteEmbeddedRegistryPersistence(path.join(options.storageRoot, "controlplane", "registry.db"));
  const namespaceSeed = placementNamespaceCodec.deserialize(placementNamespaceCodec.serialize({
    namespaceId, virtualShardCount, queryPhysicalShardGroupSize: 16, hashAlgorithm: "sha256-first8be-mod-v", hashVersion: 1,
    state: "active", createdAt, recordVersion: 1n,
  } as PlacementNamespace));
  persistence.transaction((transaction) => {
    if (transaction.readRecord("placement_namespaces", namespaceId) === undefined) {
      transaction.insertRecord("placement_namespaces", namespaceId, placementNamespaceCodec.serialize(namespaceSeed));
    }
  });
  const tenantDirectory = new EmbeddedTenantDirectory({ persistence });
  const ownershipStore = new EmbeddedOwnershipStore({ persistence });
  const runtimeOptions: SqliteTenantRuntimeOptions = {
    ...options,
    namespaceId,
    virtualShardCount,
    tenantDirectory,
    ownershipStore,
    artifactTransport: options.artifactTransport ?? new LocalFileArtifactTransport({ root: path.join(options.storageRoot, "artifacts") }),
    ...(options.keyProvider === undefined ? {} : { keyProvider: options.keyProvider }),
    ...(options.auditSink === undefined ? {} : { auditSink: options.auditSink }),
    ...(options.defaultEncryptionKeyId === undefined ? {} : { defaultEncryptionKeyId: options.defaultEncryptionKeyId }),
  };
  const runtime = new SqliteTenantRuntime(runtimeOptions);
  const closeRuntime = runtime.close.bind(runtime);
  let registryClosed = false;
  runtime.close = async (callOptions) => { try { await closeRuntime(callOptions); } finally { if (!registryClosed) { registryClosed = true; persistence.close(); } } };
  return { runtime, tenantDirectory, ownershipStore };
}
