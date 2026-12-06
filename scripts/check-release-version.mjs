#!/usr/bin/env node
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const repositoryRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const semverPattern = /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-(?:0|[1-9]\d*|\d*[A-Za-z-][0-9A-Za-z-]*)(?:\.(?:0|[1-9]\d*|\d*[A-Za-z-][0-9A-Za-z-]*))*)?$/;

function usage() {
  console.log("usage: node scripts/check-release-version.mjs --version <X.Y.Z[-prerelease]> [--skip-tags] [--print-dist-tag]");
}

function parseArgs(argv) {
  const options = { skipTags: false, printDistTag: false };
  for (let index = 0; index < argv.length; index += 1) {
    if (argv[index] === "--version") {
      index += 1;
      options.version = argv[index];
    } else if (argv[index] === "--skip-tags") {
      options.skipTags = true;
    } else if (argv[index] === "--print-dist-tag") {
      options.printDistTag = true;
    } else if (argv[index] === "--help" || argv[index] === "-h") {
      options.help = true;
    } else {
      throw new Error(`unknown argument ${argv[index]}`);
    }
  }
  return options;
}

function npmDistTagForVersion(version) {
  const prereleaseStart = version.indexOf("-");
  if (prereleaseStart === -1) return "latest";

  const firstIdentifier = version.slice(prereleaseStart + 1).split(".", 1)[0];
  if (
    /^[0-9]+$/.test(firstIdentifier)
    || /^v[0-9]+$/i.test(firstIdentifier)
    || /^x$/i.test(firstIdentifier)
    || firstIdentifier === "latest"
  ) {
    return "prerelease";
  }
  return firstIdentifier;
}

function git(args) {
  return execFileSync("git", args, { cwd: repositoryRoot, encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] }).trim();
}

function fail(failures, message) {
  failures.push(message);
}

let options;
try {
  options = parseArgs(process.argv.slice(2));
} catch (error) {
  console.error(`release-version: ${error instanceof Error ? error.message : String(error)}`);
  usage();
  process.exit(2);
}
if (options.help) {
  usage();
  process.exit(0);
}
if (!semverPattern.test(options.version ?? "")) {
  console.error(`release-version: ${JSON.stringify(options.version)} is not valid semver without build metadata`);
  process.exit(2);
}

const version = options.version;
if (options.printDistTag) {
  console.log(npmDistTagForVersion(version));
  process.exit(0);
}

const failures = [];
const [majorText] = version.split(/[.-]/);
const major = Number(majorText);

const packageManifest = JSON.parse(readFileSync(path.join(repositoryRoot, "typescript", "package.json"), "utf8"));
if (packageManifest.version !== version) {
  fail(failures, `typescript/package.json version is ${packageManifest.version}, expected ${version}`);
}

const changelog = readFileSync(path.join(repositoryRoot, "CHANGELOG.md"), "utf8");
if (!changelog.includes(`## [${version}]`)) {
  fail(failures, `CHANGELOG.md does not contain a section for ${version}`);
}

const goMod = readFileSync(path.join(repositoryRoot, "go", "go.mod"), "utf8");
const moduleMatch = goMod.match(/^module\s+(\S+)\s*$/m);
if (moduleMatch === null) {
  fail(failures, "go/go.mod has no module declaration");
} else {
  const modulePath = moduleMatch[1];
  const expectedBase = "github.com/EpicQuest-Studios/tenant-db/go";
  if (major < 2 && modulePath !== expectedBase) {
    fail(failures, `go module path is ${modulePath}, expected ${expectedBase} for major version ${major}`);
  }
  if (major >= 2 && modulePath !== `${expectedBase}/v${major}`) {
    fail(failures, `go module path is ${modulePath}, expected ${expectedBase}/v${major} for major version ${major}`);
  }
}

if (!options.skipTags) {
  const headCommit = git(["rev-parse", "HEAD^{commit}"]);
  for (const tag of [`v${version}`, `go/v${version}`]) {
    let tagCommit = "";
    try {
      tagCommit = git(["rev-parse", `${tag}^{commit}`]);
    } catch {
      fail(failures, `required tag ${tag} does not exist locally`);
      continue;
    }
    if (tagCommit !== headCommit) {
      fail(failures, `tag ${tag} points at ${tagCommit}, but HEAD is ${headCommit}`);
    }
  }
}

if (failures.length !== 0) {
  console.error(`release-version: failed (${failures.length} problem(s))`);
  for (const failure of failures) console.error(`- ${failure}`);
  process.exit(1);
}

console.log(`release-version: ok (${version}; package metadata, changelog, Go module path${options.skipTags ? "" : ", and release tags"} verified)`);
