import { mkdirSync, writeFileSync } from "node:fs";
import { createPostgresControlPlaneRegistry } from "./dist/postgres/control-plane-registry.js";

const required = ["TENANTDB_INSTANCE_ID", "TENANTDB_INCARNATION_ID", "TENANTDB_STORAGE_AFFINITY", "TENANTDB_PG_URL"];
for (const name of required) if (!process.env[name]) throw new Error(`${name} is required`);
const instanceId = process.env.TENANTDB_INSTANCE_ID;
const incarnationId = process.env.TENANTDB_INCARNATION_ID;
const storageAffinity = process.env.TENANTDB_STORAGE_AFFINITY;
const storagePath = storageAffinity.startsWith("file://") ? new URL(storageAffinity).pathname : storageAffinity;
mkdirSync(storagePath, { recursive: true });
writeFileSync(`${storagePath}/incarnation.json`, JSON.stringify({ instanceId, incarnationId, startedAt: new Date().toISOString() }, null, 2));

const registry = await createPostgresControlPlaneRegistry({
  url: process.env.TENANTDB_PG_URL,
  schema: process.env.TENANTDB_REGISTRY_SCHEMA ?? "tenantdb_registry",
  selfInstanceId: instanceId,
  applicationName: `tenantdb-${instanceId}`,
});
const startedAt = new Date().toISOString();
let instance = await registry.instanceDirectory.registerInstance({
  instanceId,
  incarnationId,
  state: "active",
  storageAffinity,
  startedAt,
  recordVersion: 1n,
});
console.log(JSON.stringify({ event: "instance-ready", instanceId, incarnationId, objectStore: process.env.TENANTDB_OBJECT_STORE_ENDPOINT }));

let stopping = false;
const timer = setInterval(async () => {
  try {
    const current = await registry.instanceDirectory.getInstance(instanceId);
    if (current.state === "active" || current.state === "joining") {
      instance = await registry.instanceDirectory.heartbeat(instanceId, incarnationId, current.recordVersion);
    }
  } catch (error) {
    console.error(JSON.stringify({ event: "heartbeat-error", message: error instanceof Error ? error.message : String(error) }));
  }
}, 5000);
async function shutdown() {
  if (stopping) return;
  stopping = true;
  clearInterval(timer);
  await registry.close();
  process.exit(0);
}
process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
