import { mkdtempSync, rmSync, existsSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { createStandaloneSqliteRuntime } from "../../typescript/dist/controlplane/index.js";

const keep = process.argv.includes("--keep");
const storageRoot = process.env.TENANTDB_STANDALONE_ROOT ?? mkdtempSync(path.join(os.tmpdir(), "tenantdb-standalone-example-"));
const tenantId = "standalone-demo-tenant";
const standalone = createStandaloneSqliteRuntime({
  storageRoot,
  instanceId: "standalone-instance",
  executionMode: "direct",
  maxOpenDatabases: 4,
});
try {
  const provisioned = await standalone.runtime.provisionTenant({
    tenantId,
    actorRef: "examples/standalone",
    reason: "standalone-single-process reproducible example",
    targetSchemaVersion: 1n,
    desiredSchemaSql: "CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT NOT NULL);",
  }, "standalone-demo-provision-v1");

  const result = await standalone.runtime.withTenant(tenantId, async (db) => db.transaction(async (tx) => {
    await tx.execute("INSERT INTO items(name) VALUES (?)", ["alpha"]);
    return tx.query("SELECT id, name FROM items ORDER BY id");
  }));
  if (result.length !== 1 || result[0]?.name !== "alpha") throw new Error(`unexpected tenant rows: ${JSON.stringify(result)}`);
  if (!existsSync(path.join(storageRoot, "controlplane", "registry.db"))) throw new Error("durable embedded control-plane registry was not created");
  console.log(JSON.stringify({
    ok: true,
    profile: "standalone-single-process",
    storageRoot,
    tenantId,
    databaseId: provisioned.databaseId,
    ownerInstanceId: provisioned.placement.ownerInstanceId,
    rows: result,
  }, (key, value) => typeof value === "bigint" ? value.toString() : value, 2));
} finally {
  await standalone.runtime.close();
  if (!keep && process.env.TENANTDB_STANDALONE_ROOT === undefined) rmSync(storageRoot, { recursive: true, force: true });
}
