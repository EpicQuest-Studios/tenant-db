import postgres, { type Sql } from "postgres";
import type { InstanceId } from "../core/ids.js";
import type { InstanceDirectory, OwnershipStore, TenantDirectory } from "../core/ports.js";
import { PostgresCanonicalRegistryStore } from "./registry-core.js";
import { PostgresTenantDirectory } from "./tenant-directory.js";
import { PostgresOwnershipStore } from "./ownership-store.js";
import { PostgresInstanceDirectory } from "./instance-directory.js";

export interface PostgresControlPlaneRegistryOptions {
  readonly url?: string;
  readonly sql?: Sql;
  readonly schema?: string;
  readonly selfInstanceId?: InstanceId;
  readonly maxConnections?: number;
  readonly applicationName?: string;
}

export interface PostgresControlPlaneRegistry {
  readonly sql: Sql;
  readonly schema: string;
  readonly canonicalStore: PostgresCanonicalRegistryStore;
  readonly tenantDirectory: TenantDirectory;
  readonly ownershipStore: OwnershipStore;
  readonly instanceDirectory: InstanceDirectory;
  close(): Promise<void>;
}

class DefaultPostgresControlPlaneRegistry implements PostgresControlPlaneRegistry {
  readonly canonicalStore: PostgresCanonicalRegistryStore;
  readonly tenantDirectory: TenantDirectory;
  readonly ownershipStore: OwnershipStore;
  readonly instanceDirectory: InstanceDirectory;

  constructor(readonly sql: Sql, readonly schema: string, selfInstanceId?: InstanceId) {
    this.canonicalStore = new PostgresCanonicalRegistryStore(sql, schema);
    this.tenantDirectory = new PostgresTenantDirectory(this.canonicalStore);
    this.ownershipStore = new PostgresOwnershipStore(this.canonicalStore);
    this.instanceDirectory = new PostgresInstanceDirectory(this.canonicalStore, selfInstanceId);
  }

  async close(): Promise<void> {
    await this.sql.end();
  }
}

/** Open and migrate the canonical PostgreSQL control-plane registry shared by tenant, ownership, and instance directories. */
export async function createPostgresControlPlaneRegistry(options: PostgresControlPlaneRegistryOptions): Promise<PostgresControlPlaneRegistry> {
  if (options.sql !== undefined && options.url !== undefined) {
    throw new TypeError("configure either sql or url for the PostgreSQL control-plane registry, not both");
  }
  const sql = options.sql ?? postgres(options.url ?? "", {
    max: options.maxConnections ?? 4,
    prepare: false,
    connection: { application_name: options.applicationName ?? "tenantdb-control-plane-registry" },
  });
  const schema = options.schema ?? "tenantdb_registry";
  const registry = new DefaultPostgresControlPlaneRegistry(sql, schema, options.selfInstanceId);
  await registry.canonicalStore.migrate();
  return registry;
}
