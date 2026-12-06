import { createServer } from "node:http";
import { randomUUID } from "node:crypto";
import { mkdirSync, realpathSync } from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { openLocalSqliteControlPlaneRegistry } from "../../typescript/dist/controlplane/index.js";
import { SqliteTenantRuntime } from "../../typescript/dist/sqlite/index.js";
import { CachedPlacementResolver } from "../../typescript/dist/placement/index.js";
import { InProcessForwardingAdapter, OwnershipRouter } from "../../typescript/dist/routing/index.js";

const [root, instanceId, forwardingSecret, internalToken] = process.argv.slice(2);
if (!root || !instanceId || !forwardingSecret || !internalToken) throw new Error("usage: node worker.mjs <root> <instanceId> <forwardingSecret> <internalToken>");
const storageRoot = path.join(root, instanceId);
mkdirSync(storageRoot, { recursive: true });
const registry = openLocalSqliteControlPlaneRegistry({ path: path.join(root, "controlplane", "registry.db"), selfInstanceId: instanceId });
const runtime = new SqliteTenantRuntime({ storageRoot, instanceId, tenantDirectory: registry.tenantDirectory, ownershipStore: registry.ownershipStore, executionMode: "direct" });
const resolver = new CachedPlacementResolver({ ownershipStore: registry.ownershipStore, tenantDirectory: registry.tenantDirectory, instanceDirectory: registry.instanceDirectory, selfInstanceId: instanceId, cacheTtlMs: 0 });
const router = new OwnershipRouter({ resolver, forwardingSecret });

function json(response, status, value) {
  response.writeHead(status, { "content-type": "application/json" });
  response.end(JSON.stringify(value, (key, item) => typeof item === "bigint" ? item.toString() : item));
}
async function body(request) {
  const chunks = [];
  for await (const chunk of request) chunks.push(chunk);
  return JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}");
}
async function executeLocal(input) {
  const result = await runtime.withTenant(input.tenantId, (db) => db.transaction((tx) => tx.query(input.sql)));
  return { rows: result, rowCount: result.length, executedBy: instanceId };
}

const server = createServer(async (request, response) => {
  try {
    const url = new URL(request.url ?? "/", "http://localhost");
    const input = await body(request);
    if (request.method === "POST" && url.pathname === "/provision") {
      const provisioned = await runtime.provisionTenant({
        tenantId: input.tenantId,
        actorRef: "examples/local-multi-process",
        reason: "local multi-process forwarding example",
        targetSchemaVersion: 1n,
        desiredSchemaSql: "CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT NOT NULL);",
      }, `local-multi-process-provision-${input.tenantId}`);
      return json(response, 200, { tenantId: input.tenantId, tenantKey: provisioned.tenant.tenantKey, databaseId: provisioned.databaseId, ownerInstanceId: provisioned.placement.ownerInstanceId });
    }
    if (request.method === "POST" && url.pathname === "/execute") {
      const tenantContext = { tenantId: input.tenantId, tenantKey: input.tenantKey, databaseId: input.databaseId, authenticatedPrincipalRef: "example-client" };
      const requestMeta = { requestId: randomUUID(), channel: "data", metadata: { operation: "example-query" } };
      const decision = await router.routeRequest(tenantContext, requestMeta);
      if (decision.kind === "local-owner") {
        return json(response, 200, { route: "local", ...(await executeLocal(input)) });
      }
      if (decision.kind !== "forward-once") return json(response, 409, { route: decision.kind, error: decision });
      const forwardedMeta = router.markForwardedForRequest({ ...tenantContext, databaseId: decision.placement.databaseId }, decision.endpoint, requestMeta);
      const forwarded = await fetch(decision.endpoint, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ targetEndpoint: decision.endpoint, tenantContext, requestMeta: forwardedMeta, sql: input.sql, tenantId: input.tenantId, internalToken }),
      });
      const forwardedBody = await forwarded.json();
      if (!forwarded.ok) return json(response, forwarded.status, { route: "forward", error: forwardedBody });
      return json(response, 200, { route: "forward-once", forwardedBy: instanceId, endpoint: decision.endpoint, ...forwardedBody.metadata });
    }
    if (request.method === "POST" && url.pathname === "/forward") {
      const result = await forwardAdapter.forwardOnce(input);
      return json(response, result.status, result);
    }
    if (request.method === "GET" && url.pathname === "/health") return json(response, 200, { ok: true, instanceId });
    return json(response, 404, { error: "not-found" });
  } catch (error) {
    return json(response, 500, { error: error instanceof Error ? error.message : String(error), code: error?.code });
  }
});

await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
const port = server.address().port;
const endpoint = `http://127.0.0.1:${port}/forward`;
const startedAt = new Date().toISOString();
try {
  await registry.instanceDirectory.registerInstance({ instanceId, incarnationId: randomUUID(), state: "active", storageAffinity: pathToFileURL(realpathSync(storageRoot)).href, endpoint, startedAt, recordVersion: 1n });
} catch {
}
const forwardAdapter = new InProcessForwardingAdapter({
  forwardingSecret,
  authenticate: (forwarded) => {
    if (forwarded.internalToken !== internalToken) throw Object.assign(new Error("invalid internal example token"), { code: "TENANT_UNAUTHORIZED" });
  },
  handlers: {
    [endpoint]: async (forwarded) => {
      const local = await executeLocal({ tenantId: forwarded.tenantContext.tenantId, sql: forwarded.sql });
      return { status: 200, metadata: { markerValidated: true, ...local } };
    },
  },
});

console.log(`READY ${JSON.stringify({ instanceId, endpoint, port })}`);
process.on("SIGTERM", async () => {
  server.close();
  await runtime.close().catch(() => undefined);
  registry.close();
  process.exit(0);
});
