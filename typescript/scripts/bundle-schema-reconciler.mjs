#!/usr/bin/env node
/**
 * Copies the pinned schema-reconciler runtime into dist/ and rewrites the
 * small number of internal tenant-db imports to relative bundled paths.
 *
 * The upstream TypeScript packages are currently published to a static
 * registry rather than npmjs. Bundling them keeps the published tenant-db
 * package installable from npmjs while preserving exact-version, lockfile-
 * verified development dependencies. This script is deterministic and uses
 * only Node built-ins.
 */

import { cpSync, existsSync, mkdirSync, readFileSync, readdirSync, rmSync, statSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const typescriptRoot = fileURLToPath(new URL("..", import.meta.url));
const distRoot = path.join(typescriptRoot, "dist");
const vendorRoot = path.join(distRoot, "vendor", "schema-reconciler");

const packages = [
  {
    name: "@epicquest-studios/schema-reconciler-core",
    shortName: "core",
  },
  {
    name: "@epicquest-studios/schema-reconciler-postgresql",
    shortName: "postgresql",
  },
  {
    name: "@epicquest-studios/schema-reconciler-sqlite",
    shortName: "sqlite",
  },
];

function fail(message) {
  console.error(`bundle-schema-reconciler: ${message}`);
  process.exit(1);
}

function walkFiles(directory) {
  const result = [];
  for (const entry of readdirSync(directory, { withFileTypes: true })) {
    const fullPath = path.join(directory, entry.name);
    if (entry.isDirectory()) {
      result.push(...walkFiles(fullPath));
    } else if (entry.isFile()) {
      result.push(fullPath);
    }
  }
  return result.sort();
}

function countFiles(directory) {
  return existsSync(directory) && statSync(directory).isDirectory() ? walkFiles(directory).length : 0;
}

function slash(relativePath) {
  return relativePath.split(path.sep).join("/");
}

function relativeModuleSpecifier(fromFile, targetFile) {
  let specifier = slash(path.relative(path.dirname(fromFile), targetFile));
  if (!specifier.startsWith(".")) {
    specifier = `./${specifier}`;
  }
  return specifier;
}

if (!existsSync(distRoot)) {
  fail("dist/ does not exist; run tsc before bundling");
}

const tenantManifest = JSON.parse(readFileSync(path.join(typescriptRoot, "package.json"), "utf8"));

rmSync(vendorRoot, { recursive: true, force: true });
mkdirSync(vendorRoot, { recursive: true });

let copiedFiles = 0;
const bundledVersions = [];
for (const pkg of packages) {
  const packageRoot = path.join(typescriptRoot, "node_modules", ...pkg.name.split("/"));
  const packageManifestPath = path.join(packageRoot, "package.json");
  const packageDist = path.join(packageRoot, "dist");
  if (!existsSync(packageManifestPath)) {
    fail(`${pkg.name} is not installed; run npm ci in typescript/`);
  }
  if (!existsSync(packageDist)) {
    fail(`${pkg.name} has no dist/ directory at ${packageDist}`);
  }

  const dependencyRange = tenantManifest.devDependencies?.[pkg.name];
  const packageManifest = JSON.parse(readFileSync(packageManifestPath, "utf8"));
  if (dependencyRange !== packageManifest.version) {
    fail(`${pkg.name} version ${packageManifest.version} does not match pinned devDependency ${dependencyRange}`);
  }
  bundledVersions.push(`${pkg.name}@${packageManifest.version}`);

  const destination = path.join(vendorRoot, pkg.shortName);
  cpSync(packageDist, destination, { recursive: true });
  copiedFiles += countFiles(destination);

  const licensePath = path.join(packageRoot, "LICENSE");
  if (existsSync(licensePath)) {
    cpSync(licensePath, path.join(destination, "LICENSE"));
  }
}

writeFileSync(
  path.join(vendorRoot, "NOTICE"),
  `tenant-db TypeScript distribution third-party runtime notice\n\n` +
    `This package embeds compiled files from the following schema-reconciler packages:\n` +
    bundledVersions.map((entry) => `- ${entry}`).join("\n") +
    `\n\nProject: https://github.com/EpicQuest-Studios/schema-reconciler\n` +
    `License: Apache License, Version 2.0\n` +
    `Copyright 2026 Epic Quest Studio\n\n` +
    `The Apache-2.0 license text is included with this distribution. Copies shipped\n` +
    `by the upstream packages are retained beside the bundled files when present.\n`,
  "utf8",
);

let rewrittenFiles = 0;
let rewrittenSpecifiers = 0;
const unresolved = [];
const rewritePattern = /(["'])@epicquest-studios\/schema-reconciler-(core|postgresql|sqlite)\1/g;

for (const file of walkFiles(distRoot)) {
  if (!/\.(?:js|mjs|cjs|d\.ts)$/.test(file)) {
    continue;
  }
  const original = readFileSync(file, "utf8");
  let fileRewrites = 0;
  const rewritten = original.replaceAll(rewritePattern, (match, quote, shortName) => {
    const target = path.join(vendorRoot, shortName, "index.js");
    fileRewrites += 1;
    return `${quote}${relativeModuleSpecifier(file, target)}${quote}`;
  });
  if (rewritten !== original) {
    writeFileSync(file, rewritten, "utf8");
    rewrittenFiles += 1;
    rewrittenSpecifiers += fileRewrites;
  }
  if (/["']@epicquest-studios\/schema-reconciler(?:-[^"']*)?["']/.test(rewritten)) {
    unresolved.push(path.relative(distRoot, file));
  }
}

if (unresolved.length !== 0) {
  fail(`unresolved schema-reconciler bare imports remain in: ${unresolved.join(", ")}`);
}

for (const required of [
  path.join(vendorRoot, "core", "index.js"),
  path.join(vendorRoot, "postgresql", "index.js"),
  path.join(vendorRoot, "postgresql", "sql", "postgresql", "catalog.sql"),
  path.join(vendorRoot, "sqlite", "index.js"),
]) {
  if (!existsSync(required)) {
    fail(`required bundled file is missing: ${path.relative(distRoot, required)}`);
  }
}

console.error(
  `bundle-schema-reconciler: bundled ${copiedFiles} files from ${packages.length} packages; ` +
  `rewrote ${rewrittenSpecifiers} import specifier(s) in ${rewrittenFiles} file(s)`,
);
