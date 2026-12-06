import { mkdtempSync, rmSync, mkdirSync } from "node:fs";
import { spawn } from "node:child_process";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { openLocalSqliteControlPlaneRegistry } from "../../typescript/dist/controlplane/index.js";
import { placementNamespaceCodec } from "../../typescript/dist/core/records.js";
import { epochMillisecondsToTimestamp } from "../../typescript/dist/core/timestamps.js";

const here = path.dirname(fileURLToPath(import.meta.url));
const root = process.env.TENANTDB_MULTIPROCESS_ROOT ?? mkdtempSync(path.join(os.tmpdir(), "tenantdb-local-multi-process-"));
mkdirSync(path.join(root, "controlplane"), { recursive: true });
const registry = openLocalSqliteControlPlaneRegistry({ path: path.join(root, "controlplane", "registry.db") });
registry.persistence.transaction((transaction) => {
  if (transaction.readRecord("placement_namespaces", "default") === undefined) {
    const createdAt = epochMillisecondsToTimestamp(Date.now());
    transaction.insertRecord("placement_namespaces", "default", placementNamespaceCodec.serialize({ namespaceId: "default", virtualShardCount: 1024, queryPhysicalShardGroupSize: 16, hashAlgorithm: "sha256-first8be-mod-v", hashVersion: 1, state: "active", createdAt, recordVersion: 1n }));
  }
});
registry.close();

const secret = "local-example-forwarding-secret";
const token = "local-example-internal-token";
const children = new Map();
function start(instanceId) {
  const child = spawn(process.execPath, [path.join(here, "worker.mjs"), root, instanceId, secret, token], { stdio: ["ignore", "pipe", "inherit"] });
  children.set(instanceId, child);
  return new Promise((resolve, reject) => {
    let buffer = "";
    child.stdout.on("data", (chunk) => {
      buffer += chunk;
      const index = buffer.indexOf("\n");
      if (index >= 0) {
        const line = buffer.slice(0, index);
        if (line.startsWith("READY ")) resolve(JSON.parse(line.slice(6)));
      }
    });
    child.on("exit", (code) => reject(new Error(`${instanceId} exited before readiness (${code})`)));
  });
}
async function post(endpoint, value) {
  const url = new URL(endpoint);
  const response = await fetch(`${url.origin}${value.path}`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(value.body) });
  const parsed = await response.json();
  if (!response.ok) throw new Error(`${value.path} failed: ${JSON.stringify(parsed)}`);
  return parsed;
}
const [a, b] = await Promise.all([start("instance-a"), start("instance-b")]);
try {
  const tenantId = "local-multiprocess-demo-tenant";
  const provisioned = await post(a.endpoint, { path: "/provision", body: { tenantId } });
  const inserted = await post(b.endpoint, { path: "/execute", body: { tenantId, tenantKey: provisioned.tenantKey, databaseId: provisioned.databaseId, sql: "INSERT INTO items(name) VALUES ('forwarded-alpha') RETURNING id, name" } });
  const selected = await post(b.endpoint, { path: "/execute", body: { tenantId, tenantKey: provisioned.tenantKey, databaseId: provisioned.databaseId, sql: "SELECT id, name FROM items ORDER BY id" } });
  if (inserted.route !== "forward-once" || inserted.forwardedBy !== "instance-b" || inserted.executedBy !== "instance-a" || inserted.markerValidated !== true) throw new Error(`forwarding proof mismatch: ${JSON.stringify(inserted)}`);
  if (!selected.rows?.some((row) => row.name === "forwarded-alpha")) throw new Error(`forwarded row missing: ${JSON.stringify(selected)}`);
  console.log(JSON.stringify({ ok: true, profile: "local-multi-process", root, tenantId, databaseId: provisioned.databaseId, forwardedBy: inserted.forwardedBy, executedBy: inserted.executedBy, markerValidated: inserted.markerValidated, rows: selected.rows }, (key, value) => typeof value === "bigint" ? value.toString() : value, 2));
} finally {
  for (const child of children.values()) child.kill("SIGTERM");
  if (process.env.TENANTDB_MULTIPROCESS_ROOT === undefined) rmSync(root, { recursive: true, force: true });
}
