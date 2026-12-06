import type { EmbeddedRegistryPersistence } from "../core/embedded-registry.js";
import type { InstanceDirectory, OwnershipStore, TenantDirectory } from "../core/ports.js";
import { EmbeddedInstanceDirectory } from "../ownership/embedded-instance-directory.js";
import { EmbeddedOwnershipStore } from "../ownership/embedded-ownership-store.js";
import { EmbeddedTenantDirectory } from "./embedded-tenant-directory.js";
import { SqliteEmbeddedRegistryPersistence } from "../sqlite/embedded-registry.js";
import type { InstanceId } from "../core/ids.js";

export interface LocalSqliteControlPlaneRegistry extends TenantDirectory, OwnershipStore, InstanceDirectory {
  readonly persistence: EmbeddedRegistryPersistence;
  readonly ownershipStore: OwnershipStore;
  readonly tenantDirectory: TenantDirectory;
  readonly instanceDirectory: InstanceDirectory;
  close(): void;
}

function delegate<T extends object>(target: T, delegates: readonly object[]): T {
  return new Proxy(target, {
    get(object, property, receiver) {
      if (property in object) return Reflect.get(object, property, receiver);
      for (const source of delegates) {
        const value = Reflect.get(source, property);
        if (value !== undefined) return typeof value === "function" ? value.bind(source) : value;
      }
      return undefined;
    },
  }) as T;
}

/** Open/create the durable local SQLite control-plane registry and atomically back all control-plane stores with it. */
export function openLocalSqliteControlPlaneRegistry(options: {
  readonly path: string;
  readonly selfInstanceId?: InstanceId;
  readonly persistence?: EmbeddedRegistryPersistence;
}): LocalSqliteControlPlaneRegistry {
  const persistence = options.persistence ?? new SqliteEmbeddedRegistryPersistence(options.path);
  const ownershipStore = new EmbeddedOwnershipStore({ persistence });
  const tenantDirectory = new EmbeddedTenantDirectory({ persistence });
  const instanceDirectory = new EmbeddedInstanceDirectory({ persistence, ...(options.selfInstanceId === undefined ? {} : { selfInstanceId: options.selfInstanceId }) });
  const base = {
    persistence, ownershipStore, tenantDirectory, instanceDirectory,
    close() { (persistence as { close?: () => void }).close?.(); },
  };
  return delegate(base as unknown as LocalSqliteControlPlaneRegistry, [ownershipStore, tenantDirectory, instanceDirectory]);
}
