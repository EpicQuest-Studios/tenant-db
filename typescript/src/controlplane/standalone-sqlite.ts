import type { InstanceId } from "../core/ids.js";
import { epochMillisecondsToTimestamp } from "../core/timestamps.js";
import { EmbeddedOwnershipStore } from "../ownership/embedded-ownership-store.js";
import { EmbeddedTenantDirectory } from "./embedded-tenant-directory.js";
import { SqliteTenantRuntime, type SqliteTenantRuntimeOptions } from "../sqlite/runtime.js";
import type { SqliteEngineOptions } from "../sqlite/types.js";

export interface StandaloneSqliteRuntimeOptions extends SqliteEngineOptions {
  readonly storageRoot: string;
  readonly instanceId: InstanceId;
  readonly namespaceId?: string;
  readonly virtualShardCount?: number;
}

export interface StandaloneSqliteRuntime {
  readonly runtime: SqliteTenantRuntime;
  readonly tenantDirectory: EmbeddedTenantDirectory;
  readonly ownershipStore: EmbeddedOwnershipStore;
}

/**
 * Standalone-single-process composition root. Registry state is intentionally
 * in-process; SQLite database bytes and tenant metadata are the durable local
 * data-plane state in this profile.
 */
export function createStandaloneSqliteRuntime(options: StandaloneSqliteRuntimeOptions): StandaloneSqliteRuntime {
  const namespaceId = options.namespaceId ?? "default";
  const virtualShardCount = options.virtualShardCount ?? 1024;
  const createdAt = epochMillisecondsToTimestamp(Date.now());
  const tenantDirectory = new EmbeddedTenantDirectory();
  const ownershipStore = new EmbeddedOwnershipStore({
    namespaces: [{
      namespaceId,
      virtualShardCount,
      queryPhysicalShardGroupSize: 64,
      hashAlgorithm: "sha256-first8be-mod-v",
      hashVersion: 1,
      state: "active",
      createdAt,
      recordVersion: 1n,
    }],
  });
  const runtimeOptions: SqliteTenantRuntimeOptions = {
    ...options,
    namespaceId,
    virtualShardCount,
    tenantDirectory,
    ownershipStore,
  };
  return { runtime: new SqliteTenantRuntime(runtimeOptions), tenantDirectory, ownershipStore };
}
