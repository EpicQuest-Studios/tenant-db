#!/usr/bin/env node
import { readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const repositoryRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

function usage() {
  console.log("usage: node scripts/extract-release-notes.mjs --version <X.Y.Z[-prerelease]> [--out <file>]");
}

const args = process.argv.slice(2);
let version;
let outputPath;
for (let index = 0; index < args.length; index += 1) {
  if (args[index] === "--version") {
    index += 1;
    version = args[index];
  } else if (args[index] === "--out") {
    index += 1;
    outputPath = args[index];
  } else if (args[index] === "--help" || args[index] === "-h") {
    usage();
    process.exit(0);
  } else {
    console.error(`extract-release-notes: unknown argument ${args[index]}`);
    usage();
    process.exit(2);
  }
}
if (version === undefined) {
  usage();
  process.exit(2);
}

const changelog = readFileSync(path.join(repositoryRoot, "CHANGELOG.md"), "utf8");
const lines = changelog.split("\n");
const heading = `## [${version}]`;
const startIndex = lines.findIndex((line) => line.startsWith(heading));
let endIndex = lines.length;
if (startIndex >= 0) {
  for (let index = startIndex + 1; index < lines.length; index += 1) {
    if (lines[index].startsWith("## [")) {
      endIndex = index;
      break;
    }
  }
}
const body = startIndex >= 0 ? lines.slice(startIndex + 1, endIndex).join("\n").trim() : "";
if (body === "") {

  console.error(`extract-release-notes: CHANGELOG.md has no notes for ${version}`);
  process.exit(1);
}

if (outputPath !== undefined) {
  writeFileSync(outputPath, `${body}\n`, "utf8");
} else {
  process.stdout.write(`${body}\n`);
}
