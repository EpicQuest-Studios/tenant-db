#!/usr/bin/env node
/**
 * Packs the TypeScript package, inspects the tarball for release-only
 * contents, installs it into a clean consumer without the repository .npmrc,
 * and exercises every public ESM export plus a small SQLite control-plane flow.
 */

import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const typescriptRoot = fileURLToPath(new URL("..", import.meta.url));
const tempRoot = mkdtempSync(path.join(tmpdir(), "tenantdb-package-verify-"));

const smokeProgram = String.raw`
import { parseTenantId } from "@epicquest-studios/tenant-db";
import { createStandaloneSqliteRuntime } from "@epicquest-studios/tenant-db/controlplane";

const subpaths = [
  "",
  "/sqlite",
  "/postgres",
  "/ownership",
  "/placement",
  "/transfer",
  "/routing",
  "/reconciler",
  "/controlplane",
  "/testing",
  "/k8s",
  "/adapters/litestream",
];
for (const subpath of subpaths) {
  const mod = await import("@epicquest-studios/tenant-db" + subpath);
  if (Object.keys(mod).length === 0) throw new Error("empty export surface: " + subpath);
}

const storageRoot = new URL("./tenantdb-data/", import.meta.url).pathname;
const standalone = createStandaloneSqliteRuntime({
  storageRoot,
  instanceId: "package-smoke-instance",
  executionMode: "direct",
  maxOpenDatabases: 2,
});
const tenantId = parseTenantId("tenant-package-smoke");
try {
  await standalone.runtime.provisionTenant({
    tenantId,
    actorRef: "package-smoke",
    reason: "package smoke verification",
    targetSchemaVersion: 1n,
    desiredSchemaSql: "CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE);",
  }, "package-smoke-provision-v1");
  const rows = await standalone.runtime.withTenant(tenantId, async (db) => db.transaction(async (tx) => {
    await tx.execute("INSERT OR IGNORE INTO items(name) VALUES (?)", ["alpha"]);
    return tx.query("SELECT id, name FROM items ORDER BY id");
  }));
  if (rows.length !== 1 || rows[0].name !== "alpha") {
    throw new Error("unexpected SQLite smoke rows: " + JSON.stringify(rows));
  }
} finally {
  await standalone.runtime.close();
}
console.log("tenantdb package smoke ok");
`;

function run(command, args, options = {}) {
  return execFileSync(command, args, {
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
    ...options,
  });
}

function fail(message) {
  throw new Error(message);
}

function slashEntries(output) {
  return output.split("\n").map((line) => line.trim()).filter(Boolean);
}

function readdirNames(directory) {
  if (!existsSync(directory)) return [];
  return readdirSync(directory, { withFileTypes: true }).map((entry) => entry.name);
}

try {
  const packOut = run("npm", ["pack", "--json", "--pack-destination", tempRoot], { cwd: typescriptRoot });
  const parsed = JSON.parse(packOut);
  const packInfos = Array.isArray(parsed) ? parsed : Object.values(parsed);
  if (packInfos.length !== 1) {
    fail(`npm pack produced ${packInfos.length} packages instead of one`);
  }
  const info = packInfos[0];
  const tarball = path.join(tempRoot, info.filename);
  if (!existsSync(tarball)) {
    fail(`packed tarball is missing: ${tarball}`);
  }

  const entries = slashEntries(run("tar", ["-tzf", tarball]));
  const requiredEntries = [
    "package/package.json",
    "package/README.md",
    "package/BINDING.md",
    "package/LICENSE",
    "package/dist/core/index.js",
    "package/dist/sqlite/index.js",
    "package/dist/postgres/index.js",
    "package/dist/controlplane/index.js",
    "package/dist/vendor/schema-reconciler/NOTICE",
    "package/dist/vendor/schema-reconciler/core/index.js",
    "package/dist/vendor/schema-reconciler/postgresql/index.js",
    "package/dist/vendor/schema-reconciler/postgresql/sql/postgresql/catalog.sql",
    "package/dist/vendor/schema-reconciler/sqlite/index.js",
  ];
  const missing = requiredEntries.filter((entry) => !entries.includes(entry));
  if (missing.length !== 0) {
    fail(`tarball is missing required entries: ${missing.join(", ")}`);
  }

  const forbidden = entries.filter((entry) => {
    return entry.includes("node_modules")
      || entry.includes(".test-dist")
      || entry.includes("/src/")
      || entry.includes("/.git")
      || entry.includes("/.env")
      || entry.includes(".npmrc")
      || /^package\/vendor\//.test(entry)
      || /\.tgz$/.test(entry);
  });
  if (forbidden.length !== 0) {
    fail(`tarball contains forbidden entries: ${forbidden.slice(0, 20).join(", ")}`);
  }

  const packageJsonText = run("tar", ["-xOzf", tarball, "package/package.json"]);
  const packedManifest = JSON.parse(packageJsonText);
  for (const dependencyName of Object.keys(packedManifest.dependencies ?? {})) {
    if (dependencyName.startsWith("@epicquest-studios/schema-reconciler-")) {
      fail(`schema-reconciler dependency ${dependencyName} must be bundled, not resolved by consumers`);
    }
  }

  const consumerRoot = path.join(tempRoot, "consumer");
  mkdirSync(consumerRoot, { recursive: true });
  writeFileSync(
    path.join(consumerRoot, "package.json"),
    JSON.stringify({ name: "tenantdb-package-consumer", version: "1.0.0", private: true, type: "module" }, null, 2),
    "utf8",
  );
  run("npm", ["install", "--ignore-scripts", "--no-audit", "--no-fund", tarball], { cwd: consumerRoot });

  const scopedRoot = path.join(consumerRoot, "node_modules", "@epicquest-studios");
  const leaked = readdirNames(scopedRoot).filter((entry) => entry.startsWith("schema-reconciler-"));
  if (leaked.length !== 0) {
    fail(`consumer unexpectedly installed schema-reconciler packages: ${leaked.join(", ")}`);
  }

  const smokePath = path.join(consumerRoot, "smoke.mjs");
  writeFileSync(smokePath, smokeProgram, "utf8");
  const smokeOut = run(process.execPath, [smokePath], { cwd: consumerRoot });
  if (!smokeOut.includes("tenantdb package smoke ok")) {
    fail(`smoke test did not print its success marker: ${smokeOut}`);
  }

  console.log(`verify-package: ok (${entries.length} tarball entries, clean consumer install, all exports importable)`);
} catch (error) {
  console.error(`verify-package: ${error instanceof Error ? error.message : String(error)}`);
  if (error && typeof error === "object" && "stderr" in error && error.stderr) {
    console.error(String(error.stderr));
  }
  process.exitCode = 1;
} finally {
  rmSync(tempRoot, { recursive: true, force: true });
}
