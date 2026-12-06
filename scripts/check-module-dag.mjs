#!/usr/bin/env node
import { readdirSync, readFileSync, existsSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

export const MODULE_DEPENDENCY_RULES = Object.freeze({
  core: Object.freeze([]),
  sqlite: Object.freeze(["core"]),
  postgres: Object.freeze(["core"]),
  k8s: Object.freeze(["core"]),
  ownership: Object.freeze(["core"]),
  placement: Object.freeze(["core"]),
  transfer: Object.freeze(["core"]),
  routing: Object.freeze(["core", "placement"]),
  reconciler: Object.freeze(["core"]),
  controlplane: Object.freeze(["core", "sqlite", "postgres", "ownership", "placement", "transfer", "routing", "reconciler"]),
  testing: Object.freeze(["core", "sqlite", "postgres", "ownership", "placement", "transfer", "routing", "reconciler", "controlplane"]),
});

const PORTABLE_MODULES = new Set([
  "core",
  "sqlite",
  "postgres",
  "k8s",
  "ownership",
  "placement",
  "transfer",
  "routing",
  "reconciler",
  "controlplane",
]);

const ZERO_EXTERNAL_MODULES = new Set([
  "core",
  "ownership",
  "placement",
  "transfer",
  "routing",
  "controlplane",
]);

const KUBERNETES_CLOUD_ORCHESTRATOR_PATTERNS = [
  /^kubernetes$/,
  /^k8s$/,
  /^@kubernetes(?:\/|$)/,
  /^aws-sdk$/,
  /^@aws-sdk(?:\/|$)/,
  /^@google-cloud(?:\/|$)/,
  /^google-cloud$/,
  /^@azure(?:\/|$)/,
  /^azure(?:\/|$)/,
  /^etcd(?:\/|$)/,
  /^consul(?:\/|$)/,
];

const SQLITE_DRIVER_PACKAGES = new Set(["better-sqlite3", "sqlite3", "node-sqlite3", "libsql", "@libsql/client"]);
const POSTGRES_DRIVER_PACKAGES = new Set(["pg", "pg-native", "postgres", "@types/pg"]);
const SCHEMA_RECONCILER_PATTERN = /^@epicquest-studios\/schema-reconciler(?:-|$|\/)/;

function stripComments(source) {
  let output = "";
  let state = "code";
  let quote = "";
  for (let index = 0; index < source.length; index += 1) {
    const character = source[index];
    const next = source[index + 1];
    if (state === "line-comment") {
      if (character === "\n") {
        state = "code";
        output += character;
      } else {
        output += " ";
      }
      continue;
    }
    if (state === "block-comment") {
      if (character === "*" && next === "/") {
        output += "  ";
        index += 1;
        state = "code";
      } else {
        output += character === "\n" ? "\n" : " ";
      }
      continue;
    }
    if (state === "string") {
      output += character;
      if (character === "\\") {
        output += next ?? "";
        index += 1;
      } else if (character === quote) {
        state = "code";
      }
      continue;
    }
    if (character === '"' || character === "'" || character === "`") {
      state = "string";
      quote = character;
      output += character;
      continue;
    }
    if (character === "/" && next === "/") {
      state = "line-comment";
      output += "  ";
      index += 1;
      continue;
    }
    if (character === "/" && next === "*") {
      state = "block-comment";
      output += "  ";
      index += 1;
      continue;
    }
    output += character;
  }
  return output;
}

export function scanImportSpecifiers(source) {
  const stripped = stripComments(source);
  const specifiers = [];
  const patterns = [
    /\bimport\s+(?:type\s+)?(?:[\w$*{}\s,]+\s+from\s*)?["']([^"']+)["']/g,
    /\bexport\s+(?:type\s+)?[\w$*{}\s,]+\s+from\s*["']([^"']+)["']/g,
    /\bimport\s*\(\s*["']([^"']+)["']\s*\)/g,
  ];
  for (const pattern of patterns) {
    for (const match of stripped.matchAll(pattern)) {
      specifiers.push({ specifier: match[1], index: match.index ?? 0 });
    }
  }
  specifiers.sort((left, right) => left.index - right.index);
  const seen = new Set();
  return specifiers.filter(({ specifier }) => {
    if (seen.has(specifier)) {
      return false;
    }
    seen.add(specifier);
    return true;
  }).map(({ specifier }) => specifier);
}

function walkTypeScriptFiles(directory) {
  if (!existsSync(directory)) {
    return [];
  }
  const result = [];
  for (const entry of readdirSync(directory, { withFileTypes: true })) {
    const fullPath = path.join(directory, entry.name);
    if (entry.isDirectory()) {
      result.push(...walkTypeScriptFiles(fullPath));
    } else if (entry.isFile() && entry.name.endsWith(".ts") && !entry.name.endsWith(".d.ts")) {
      result.push(fullPath);
    }
  }
  return result.sort();
}

export function moduleNameForSourceRelativePath(relativePath) {
  const parts = relativePath.split(path.sep).filter(Boolean);
  if (parts.length === 0) {
    return undefined;
  }
  if (parts[0] === "adapters" && parts.length >= 2) {
    return `adapters/${parts[1]}`;
  }
  return parts[0];
}

function packageName(specifier) {
  if (specifier.startsWith("@")) {
    const parts = specifier.split("/");
    return parts.length >= 2 ? `${parts[0]}/${parts[1]}` : specifier;
  }
  return specifier.split("/")[0];
}

function mapPackageSubpath(specifier) {
  const prefix = "@epicquest-studios/tenant-db";
  if (specifier === prefix) {
    return "core";
  }
  if (specifier.startsWith(`${prefix}/`)) {
    const subpath = specifier.slice(prefix.length + 1);
    const parts = subpath.split("/").filter(Boolean);
    if (parts[0] === "adapters" && parts.length >= 2) {
      return `adapters/${parts[1]}`;
    }
    return parts[0];
  }
  return undefined;
}

function classifyImport(specifier, filePath, srcRoot) {
  if (specifier.startsWith(".") || specifier.startsWith("/")) {
    const base = specifier.startsWith("/") ? specifier : path.resolve(path.dirname(filePath), specifier);
    const withoutExtension = base.replace(/\.(?:js|mjs|cjs|ts|mts|cts)$/, "");
    const relative = path.relative(srcRoot, withoutExtension);
    if (relative.startsWith("..") || path.isAbsolute(relative)) {
      return { kind: "escape", targetModule: "<outside-src>" };
    }
    return { kind: "internal", targetModule: moduleNameForSourceRelativePath(relative) };
  }
  const selfModule = mapPackageSubpath(specifier);
  if (selfModule !== undefined) {
    return { kind: "internal", targetModule: selfModule };
  }
  if (specifier.startsWith("node:")) {
    return { kind: "node-builtin", packageName: specifier };
  }
  return { kind: "external", packageName: packageName(specifier), specifier };
}

function allowedDependencySet(moduleName) {
  if (moduleName in MODULE_DEPENDENCY_RULES) {
    return new Set(MODULE_DEPENDENCY_RULES[moduleName]);
  }
  if (moduleName?.startsWith("adapters/")) {
    return new Set([
      "core",
      "sqlite",
      "postgres",
      "ownership",
      "placement",
      "transfer",
      "routing",
      "reconciler",
      "controlplane",
    ]);
  }
  return new Set();
}

function isForbiddenPlatformPackage(name) {
  return KUBERNETES_CLOUD_ORCHESTRATOR_PATTERNS.some((pattern) => pattern.test(name));
}

function driverOwner(name) {
  if (SQLITE_DRIVER_PACKAGES.has(name) || name === "node:sqlite" || name === "bun:sqlite") {
    return "sqlite";
  }
  if (POSTGRES_DRIVER_PACKAGES.has(name)) {
    return "postgres";
  }
  return undefined;
}

function detectCycles(edges) {
  const adjacency = new Map();
  for (const [from, to] of edges) {
    if (!adjacency.has(from)) {
      adjacency.set(from, new Set());
    }
    adjacency.get(from).add(to);
  }
  const state = new Map();
  const stack = [];
  const cycles = [];
  function visit(node) {
    state.set(node, "visiting");
    stack.push(node);
    for (const next of adjacency.get(node) ?? []) {
      if (!state.has(next)) {
        visit(next);
      } else if (state.get(next) === "visiting") {
        const start = stack.indexOf(next);
        cycles.push([...stack.slice(start), next]);
      }
    }
    stack.pop();
    state.set(node, "visited");
  }
  for (const node of adjacency.keys()) {
    if (!state.has(node)) {
      visit(node);
    }
  }
  return cycles;
}

export function runModuleBoundaryCheck(rootDirectory) {
  const root = path.resolve(rootDirectory);
  const srcRoot = path.join(root, "typescript", "src");
  const files = walkTypeScriptFiles(srcRoot);
  const violations = [];
  const edges = [];
  let importCount = 0;

  for (const file of files) {
    const relativeFile = path.relative(srcRoot, file);
    const importerModule = moduleNameForSourceRelativePath(relativeFile);
    if (importerModule === undefined || (!(importerModule in MODULE_DEPENDENCY_RULES) && !importerModule.startsWith("adapters/"))) {
      violations.push({
        file: relativeFile,
        importerModule,
        specifier: "",
        target: "<unknown>",
        rule: "unknown-module",
        message: `source file is in unrecognized top-level module ${JSON.stringify(importerModule)}`,
      });
      continue;
    }
    const specifiers = scanImportSpecifiers(readFileSync(file, "utf8"));
    for (const specifier of specifiers) {
      importCount += 1;
      const target = classifyImport(specifier, file, srcRoot);
      if (target.kind === "escape") {
        violations.push({
          file: relativeFile,
          importerModule,
          specifier,
          target: target.targetModule,
          rule: "src-escape",
          message: "source imports outside typescript/src",
        });
        continue;
      }
      if (target.kind === "internal") {
        const targetModule = target.targetModule;
        if (targetModule === undefined) {
          continue;
        }
        if (targetModule === importerModule) {
          continue;
        }
        edges.push([importerModule, targetModule]);
        if (!allowedDependencySet(importerModule).has(targetModule)) {
          violations.push({
            file: relativeFile,
            importerModule,
            specifier,
            target: targetModule,
            rule: "illegal-module-direction",
            message: `${importerModule} must not depend on ${targetModule}`,
          });
        }
        continue;
      }
      const externalName = target.packageName;
      if (target.kind === "node-builtin") {
        if (externalName === "node:sqlite" && importerModule !== "sqlite") {
          violations.push({
            file: relativeFile,
            importerModule,
            specifier,
            target: externalName,
            rule: "driver-leak",
            message: "node:sqlite may only be imported by the sqlite backend module",
          });
        }
        continue;
      }
      if (isForbiddenPlatformPackage(externalName)) {
        violations.push({
          file: relativeFile,
          importerModule,
          specifier,
          target: externalName,
          rule: "platform-leak",
          message: "Kubernetes, cloud, and orchestrator SDKs are forbidden in portable modules",
        });
        continue;
      }
      const owningBackend = driverOwner(externalName);
      if (owningBackend !== undefined && importerModule !== owningBackend && !importerModule.startsWith("adapters/")) {
        violations.push({
          file: relativeFile,
          importerModule,
          specifier,
          target: externalName,
          rule: "driver-leak",
          message: `database driver dependency ${externalName} is confined to ${owningBackend}`,
        });
        continue;
      }
      if (ZERO_EXTERNAL_MODULES.has(importerModule)) {
        violations.push({
          file: relativeFile,
          importerModule,
          specifier,
          target: externalName,
          rule: "external-dependency-leak",
          message: `${importerModule} must not import external runtime dependencies`,
        });
        continue;
      }
      if (importerModule === "reconciler" && !SCHEMA_RECONCILER_PATTERN.test(externalName) && driverOwner(externalName) === undefined) {
        violations.push({
          file: relativeFile,
          importerModule,
          specifier,
          target: externalName,
          rule: "external-dependency-leak",
          message: "reconciler may import only schema-reconciler SPI/API packages as external dependencies",
        });
      }
    }
  }

  for (const cycle of detectCycles(edges)) {
    violations.push({
      file: "<module-graph>",
      importerModule: cycle[0],
      specifier: "",
      target: cycle.join(" -> "),
      rule: "module-cycle",
      message: `cyclic module dependency: ${cycle.join(" -> ")}`,
    });
  }

  return {
    ok: violations.length === 0,
    root,
    srcRoot,
    fileCount: files.length,
    importCount,
    edges: edges.map(([from, to]) => ({ from, to })),
    violations,
  };
}

export function formatBoundaryResult(result) {
  if (result.ok) {
    return `module-dag: ok (${result.fileCount} source files, ${result.importCount} static imports)`;
  }
  const lines = [`module-dag: failed (${result.violations.length} violation(s))`];
  for (const violation of result.violations) {
    lines.push(`- ${violation.file}: ${violation.message} [rule=${violation.rule}, import=${JSON.stringify(violation.specifier)}]`);
  }
  return lines.join("\n");
}

function parseCli(argv) {
  const options = { root: path.resolve(path.dirname(fileURLToPath(import.meta.url)), ".."), json: false };
  for (let index = 0; index < argv.length; index += 1) {
    if (argv[index] === "--root") {
      index += 1;
      if (argv[index] === undefined) {
        throw new Error("--root requires a directory");
      }
      options.root = path.resolve(argv[index]);
    } else if (argv[index] === "--json") {
      options.json = true;
    } else if (argv[index] === "--help" || argv[index] === "-h") {
      options.help = true;
    } else {
      throw new Error(`unknown argument ${argv[index]}`);
    }
  }
  return options;
}

export function main(argv = process.argv.slice(2)) {
  try {
    const options = parseCli(argv);
    if (options.help) {
      console.log("usage: node scripts/check-module-dag.mjs [--root <repo>] [--json]");
      return;
    }
    const result = runModuleBoundaryCheck(options.root);
    if (options.json) {
      console.log(JSON.stringify(result, null, 2));
    } else {
      console.log(formatBoundaryResult(result));
    }
    if (!result.ok) {
      process.exitCode = 1;
    }
  } catch (error) {
    console.error(`module-dag: checker error: ${error instanceof Error ? error.message : String(error)}`);
    process.exitCode = 2;
  }
}

if (process.argv[1] !== undefined && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main();
}
