import { createServer } from "node:http";
import { createHash, createHmac } from "node:crypto";
import { mkdirSync, writeFileSync } from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { createPostgresControlPlaneRegistry } from "./dist/postgres/control-plane-registry.js";
import { createUuidV7 } from "./dist/core/ids.js";
import { epochMillisecondsToTimestamp } from "./dist/core/timestamps.js";
import { SqliteTenantRuntime } from "./dist/sqlite/runtime.js";
import { SqliteOwnerOnlineBackupPort } from "./dist/sqlite/movement-backup.js";
import { ObjectStorageArtifactTransport, S3ObjectStoreBackend } from "./dist/transfer/index.js";
import { DirectorySchemaReconciliationBarrier } from "./dist/controlplane/schema-reconciliation-barrier.js";
import { MovementController } from "./dist/controlplane/movement-controller.js";
import { ObjectStorageSqliteMovementDataPlane, ObjectStorageSqliteTargetAgent } from "./dist/controlplane/object-storage-movement-data-plane.js";

const required = ["TENANTDB_INSTANCE_ID", "TENANTDB_INCARNATION_ID", "TENANTDB_STORAGE_AFFINITY", "TENANTDB_PG_URL"];
for (const name of required) if (!process.env[name]) throw new Error(`${name} is required`);
const instanceId = process.env.TENANTDB_INSTANCE_ID;
const incarnationId = process.env.TENANTDB_INCARNATION_ID;
const storageAffinity = process.env.TENANTDB_STORAGE_AFFINITY;
const storagePath = storageAffinity.startsWith("file://") ? new URL(storageAffinity).pathname : storageAffinity;
mkdirSync(storagePath, { recursive: true });
writeFileSync(`${storagePath}/incarnation.json`, JSON.stringify({ instanceId, incarnationId, startedAt: new Date().toISOString() }, null, 2));

const endpoint = process.env.TENANTDB_OBJECT_STORE_ENDPOINT ?? "http://object-store:9000";
const bucket = process.env.TENANTDB_OBJECT_STORE_BUCKET ?? "tenantdb-artifacts";
const accessKeyId = process.env.TENANTDB_OBJECT_STORE_ACCESS_KEY ?? "tenantdb";
const secretAccessKey = process.env.TENANTDB_OBJECT_STORE_SECRET_KEY ?? "tenantdb-example-only";
const region = process.env.TENANTDB_OBJECT_STORE_REGION ?? "us-east-1";
const agentPort = Number(process.env.TENANTDB_AGENT_PORT ?? 8080);
const peers = new Map(String(process.env.TENANTDB_PEER_URLS ?? "").split(",").filter(Boolean).map((entry) => {
  const [id, url] = entry.split("=", 2);
  return [id, url];
}));

function log(event, details = {}) { console.log(JSON.stringify({ event, instanceId, ...details })); }
function encode(value) {
  if (typeof value === "bigint") return { $bigint: value.toString() };
  if (Array.isArray(value)) return value.map(encode);
  if (value !== null && typeof value === "object") return Object.fromEntries(Object.entries(value).filter(([, v]) => v !== undefined).map(([k, v]) => [k, encode(v)]));
  return value;
}
function decode(value) {
  if (Array.isArray(value)) return value.map(decode);
  if (value !== null && typeof value === "object") {
    if (typeof value.$bigint === "string" && Object.keys(value).length === 1) return BigInt(value.$bigint);
    return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, decode(v)]));
  }
  return value;
}
function awsEncode(value) { return encodeURIComponent(value).replace(/[!'()*]/g, (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`); }
function hmac(key, value) { return createHmac("sha256", key).update(value, "utf8").digest(); }
async function ensureBucket() {
  const url = new URL(endpoint);
  const host = url.host;
  const canonicalUri = `${url.pathname.replace(/\/+$/g, "")}/${awsEncode(bucket)}`;
  const payloadHash = createHash("sha256").update(new Uint8Array(0)).digest("hex");
  const amzDate = new Date().toISOString().replace(/[-:]/g, "").replace(/\.\d{3}Z$/, "Z");
  const date = amzDate.slice(0, 8);
  const headers = `host:${host}\nx-amz-content-sha256:${payloadHash}\nx-amz-date:${amzDate}\n`;
  const canonical = ["PUT", canonicalUri, "", headers, "host;x-amz-content-sha256;x-amz-date", payloadHash].join("\n");
  const scope = `${date}/${region}/s3/aws4_request`;
  const sts = `AWS4-HMAC-SHA256\n${amzDate}\n${scope}\n${createHash("sha256").update(canonical).digest("hex")}`;
  const signing = hmac(hmac(hmac(hmac(`AWS4${secretAccessKey}`, date), region), "s3"), "aws4_request");
  const signature = createHmac("sha256", signing).update(sts).digest("hex");
  const response = await fetch(`${url.protocol}//${host}${canonicalUri}`, {
    method: "PUT",
    headers: { "x-amz-date": amzDate, "x-amz-content-sha256": payloadHash, authorization: `AWS4-HMAC-SHA256 Credential=${accessKeyId}/${scope}, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=${signature}` },
  });
  if (!response.ok && response.status !== 409) {
    const text = await response.text().catch(() => "");
    if (!/BucketAlreadyOwnedByYou/i.test(text)) throw new Error(`unable to create object bucket ${bucket}: ${response.status} ${text.slice(0, 200)}`);
  }
}

const registry = await createPostgresControlPlaneRegistry({
  url: process.env.TENANTDB_PG_URL,
  schema: process.env.TENANTDB_REGISTRY_SCHEMA ?? "tenantdb_registry",
  selfInstanceId: instanceId,
  applicationName: `tenantdb-${instanceId}`,
});
await ensureBucket();

const startedAt = new Date().toISOString();
let instance;
try {
  instance = await registry.instanceDirectory.registerInstance({ instanceId, incarnationId, state: "active", storageAffinity, startedAt, recordVersion: 1n });
} catch {
  instance = await registry.instanceDirectory.getInstance(instanceId);
}

const s3 = new S3ObjectStoreBackend({ endpoint, region, bucket, accessKeyId, secretAccessKey, pathStyle: true });
const objectTransport = new ObjectStorageArtifactTransport({ backend: s3, bucket });
const runtime = new SqliteTenantRuntime({ storageRoot: storagePath, instanceId, tenantDirectory: registry.tenantDirectory, ownershipStore: registry.ownershipStore, artifactTransport: objectTransport });
const backupPort = new SqliteOwnerOnlineBackupPort(runtime.handles, runtime.backend);
const targetStorageUriForInstance = (targetInstance, sourceStorageUri) => {
  const sourcePath = sourceStorageUri.startsWith("file://") ? new URL(sourceStorageUri).pathname : sourceStorageUri;
  const marker = "/sqlite/";
  const index = sourcePath.indexOf(marker);
  if (index < 0) throw new Error(`source storage URI is not canonical SQLite layout: ${sourceStorageUri}`);
  return pathToFileURL(path.join("/tenantdb-data", targetInstance, sourcePath.slice(index + 1))).href;
};
const targetAgent = new ObjectStorageSqliteTargetAgent({
  artifactRoot: path.join(storagePath, "target-agent-artifacts"),
  artifactCatalog: registry.tenantDirectory,
  backupPort,
  targetStorageUriForInstance,
  objectTransport,
});

const server = createServer(async (request, response) => {
  try {
    const match = /^\/target\/(stageTarget|verifyTarget|publishTarget|cleanupTarget)$/.exec(request.url ?? "");
    if (request.method !== "POST" || match === null) {
      response.writeHead(404, { "content-type": "application/json" }).end(JSON.stringify({ error: "not-found" }));
      return;
    }
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    const args = decode(JSON.parse(Buffer.concat(chunks).toString("utf8") || "[]"));
    const result = await targetAgent[match[1]](...args);
    response.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify(encode(result === undefined ? null : result)));
  } catch (error) {
    response.writeHead(500, { "content-type": "application/json" }).end(JSON.stringify({ error: error instanceof Error ? error.message : String(error) }));
  }
});
await new Promise((resolve) => server.listen(agentPort, "0.0.0.0", resolve));
log("instance-ready", { incarnationId, objectStore: endpoint, bucket, agentPort });

async function waitForPeer(url, timeoutMs = 120000) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    try {
      const response = await fetch(`${url}/health`);
      if (response.status === 404 || response.ok) return;
    } catch {}
    if (Date.now() > deadline) throw new Error(`timed out waiting for target agent ${url}`);
    await new Promise((resolve) => setTimeout(resolve, 1000));
  }
}
async function callTarget(targetInstance, method, ...args) {
  const base = peers.get(targetInstance);
  if (base === undefined) throw new Error(`no target-agent URL configured for ${targetInstance}`);
  const response = await fetch(`${base}/target/${method}`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(encode(args)) });
  const text = await response.text();
  const body = text.length === 0 ? null : JSON.parse(text);
  if (!response.ok) throw new Error(`target ${targetInstance} ${method} failed: ${body?.error ?? text}`);
  return decode(body);
}
const rpcTargetAgent = {
  stageTarget: (movement, artifact) => callTarget(movement.targetInstanceId, "stageTarget", movement, artifact),
  verifyTarget: (movement, artifact, staging) => callTarget(movement.targetInstanceId, "verifyTarget", movement, artifact, staging),
  publishTarget: (movement, artifact) => callTarget(movement.targetInstanceId, "publishTarget", movement, artifact),
  cleanupTarget: (movement) => callTarget(movement.targetInstanceId, "cleanupTarget", movement),
};

if (process.env.TENANTDB_DEMO_LEADER === "true") {
  for (const peer of peers.values()) await waitForPeer(peer);
  const provisioned = await runtime.provisionTenant({
    tenantId: "compose-portable-tenant",
    actorRef: "multi-vm-compose-demo",
    reason: "portable object-storage movement demonstration",
    targetSchemaVersion: 1n,
    desiredSchemaSql: "CREATE TABLE demo_items(id INTEGER PRIMARY KEY, body TEXT NOT NULL); INSERT INTO demo_items(body) VALUES('before-copy-movement');",
  }, `compose-provision-${instanceId}`);
  log("tenant-provisioned", { databaseId: provisioned.databaseId, tenantKey: provisioned.tenant.tenantKey, shardId: provisioned.tenant.shardId });

  const dataPlane = new ObjectStorageSqliteMovementDataPlane({
    artifactRoot: path.join(storagePath, "movement-artifacts"),
    artifactCatalog: registry.tenantDirectory,
    backupPort,
    targetStorageUriForInstance,
    objectTransport,
    targetAgent: rpcTargetAgent,
  });
  const movementController = new MovementController({
    ownershipStore: registry.ownershipStore,
    schemaReconciliationBarrier: new DirectorySchemaReconciliationBarrier(registry.tenantDirectory),
    lifecycle: runtime.handles,
    dataPlane,
    instanceDirectory: registry.instanceDirectory,
    now: () => epochMillisecondsToTimestamp(Date.now()),
    id: () => createUuidV7(),
  });
  const targetInstance = process.env.TENANTDB_DEMO_TARGET ?? "instance-b";
  const movement = await movementController.startMovement({
    databaseId: provisioned.databaseId,
    tenantKey: provisioned.tenant.tenantKey,
    targetInstanceId: targetInstance,
    kind: "operator-move",
    reason: "compose multi-vm portable copy movement",
  }, `compose-movement-${provisioned.databaseId}`);
  const completed = await movementController.runMovement(movement.movementId);
  const placement = await registry.ownershipStore.resolvePlacement(provisioned.databaseId);
  const artifactRecord = await registry.tenantDirectory.getArtifactRecord(completed.finalArtifactId);
  log("copy-movement-complete", {
    movementId: completed.movementId,
    state: completed.state,
    ownerInstanceId: placement.ownerInstanceId,
    ownerEpoch: placement.ownerEpoch.toString(),
    dataReadiness: placement.dataReadiness,
    artifactId: artifactRecord.artifactId,
    artifactKey: artifactRecord.locator.key,
    artifactVersionId: artifactRecord.locator.versionId,
    manifestKey: artifactRecord.locator.manifestKey,
  });
  if (completed.state !== "completed" || placement.ownerInstanceId !== targetInstance || placement.state !== "active" || artifactRecord.locator.key !== `artifacts/${artifactRecord.artifactId}.tdba`) {
    throw new Error("multi-vm portable movement did not activate the verified post-freeze object-storage copy on the target");
  }
  log("demo-complete", { portable: true, postFreezeActivated: true, objectLayout: "canonical" });
}

let stopping = false;
const timer = setInterval(async () => {
  try {
    const current = await registry.instanceDirectory.getInstance(instanceId);
    if (current.state === "active" || current.state === "joining") instance = await registry.instanceDirectory.heartbeat(instanceId, incarnationId, current.recordVersion);
  } catch (error) {
    console.error(JSON.stringify({ event: "heartbeat-error", instanceId, message: error instanceof Error ? error.message : String(error) }));
  }
}, 5000);
async function shutdown() {
  if (stopping) return;
  stopping = true;
  clearInterval(timer);
  server.close();
  await runtime.close().catch(() => undefined);
  await registry.close();
  process.exit(0);
}
process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
