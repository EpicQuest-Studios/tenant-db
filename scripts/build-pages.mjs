#!/usr/bin/env node
/**
 * Builds the dependency-pinned, static GitHub Pages documentation site.
 * The output mirrors the repository's Markdown documentation, rewrites local
 * Markdown links to their generated HTML pages, copies linked safe assets,
 * writes .nojekyll, and validates every generated local href/src and anchor.
 */

import { cpSync, existsSync, mkdirSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  collectMarkdownFiles,
  createMarkdownParser,
  decodePathComponent,
  inlinePlainText,
  isExternalHref,
  resolveMarkdownRelative,
  scanMarkdown,
  splitHref,
  uniqueSlug,
} from "./markdown-utils.mjs";

const repositoryRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

function usage() {
  console.log("usage: node scripts/build-pages.mjs [--out <directory> | --out=<directory>]");
}

function parseArgs(argv) {
  const options = { out: path.join(repositoryRoot, ".pages-dist") };
  for (let index = 0; index < argv.length; index += 1) {
    if (argv[index] === "--out") {
      index += 1;
      if (argv[index] === undefined) throw new Error("--out requires a directory");
      options.out = path.resolve(argv[index]);
    } else if (argv[index].startsWith("--out=")) {
      const outputDirectory = argv[index].slice("--out=".length);
      if (outputDirectory === "") throw new Error("--out requires a directory");
      options.out = path.resolve(outputDirectory);
    } else if (argv[index] === "--help" || argv[index] === "-h") {
      options.help = true;
    } else {
      throw new Error(`unknown argument ${argv[index]}`);
    }
  }
  return options;
}

let options;
try {
  options = parseArgs(process.argv.slice(2));
} catch (error) {
  console.error(`pages-build: ${error instanceof Error ? error.message : String(error)}`);
  usage();
  process.exit(2);
}
if (options.help) {
  usage();
  process.exit(0);
}

const outputRoot = path.resolve(options.out);

function assertSafeOutputDirectory(directory) {
  const resolved = path.resolve(directory);
  if (resolved === path.parse(resolved).root) {
    throw new Error("refusing to use a filesystem root as the output directory");
  }
  if (resolved === repositoryRoot || resolved === os.homedir()) {
    throw new Error("refusing to replace the repository or home directory");
  }
}
assertSafeOutputDirectory(outputRoot);

function escapeHtml(value) {
  return String(value)
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

function decodeBasicHtmlEntities(value) {
  return value
    .replaceAll("&quot;", '"')
    .replaceAll("&#39;", "'")
    .replaceAll("&lt;", "<")
    .replaceAll("&gt;", ">")
    .replaceAll("&amp;", "&");
}

function outputPathForMarkdown(relativeMarkdownPath) {
  const parsed = path.posix.parse(relativeMarkdownPath);
  if (parsed.base.toLowerCase() === "readme.md") {
    return path.posix.join(parsed.dir, "index.html");
  }
  return path.posix.join(parsed.dir, `${parsed.name.toLowerCase()}.html`);
}

function canonicalOutputTarget(outputPath) {
  if (outputPath === "index.html") return "";
  if (outputPath.endsWith("/index.html")) {
    return outputPath.slice(0, -"index.html".length);
  }
  return outputPath;
}

function relativeUrl(fromOutputPath, targetOutputPath) {
  const fromDirectory = path.posix.dirname(fromOutputPath);
  const target = canonicalOutputTarget(targetOutputPath);
  let relative = path.posix.relative(fromDirectory === "." ? "" : fromDirectory, target);
  if (relative === "") relative = ".";
  if ((target === "" || target.endsWith("/")) && !relative.endsWith("/")) relative += "/";
  return relative;
}

function relativeFileUrl(fromOutputPath, targetOutputPath) {
  const fromDirectory = path.posix.dirname(fromOutputPath);
  return path.posix.relative(fromDirectory === "." ? "" : fromDirectory, targetOutputPath);
}

function walkFiles(directory, prefix = "") {
  if (!existsSync(directory)) return [];
  const result = [];
  for (const entry of readdirSync(directory, { withFileTypes: true })) {
    const fullPath = path.join(directory, entry.name);
    const relative = prefix === "" ? entry.name : `${prefix}/${entry.name}`;
    if (entry.isDirectory()) {
      result.push(...walkFiles(fullPath, relative));
    } else if (entry.isFile()) {
      result.push(relative);
    }
  }
  return result.sort();
}

const markdownFiles = collectMarkdownFiles(repositoryRoot);
const outputByInput = new Map();
for (const relativePath of markdownFiles) {
  outputByInput.set(relativePath, outputPathForMarkdown(relativePath));
}

const copiedAssets = new Map();
const copyableExtensions = new Set([
  ".css", ".csv", ".gif", ".jpeg", ".jpg", ".js", ".json", ".mjs", ".png",
  ".sql", ".svg", ".toml", ".txt", ".webp", ".xml", ".yaml", ".yml",
]);
const forbiddenAssetNames = new Set([".env", ".npmrc", "package-lock.json", "npm-shrinkwrap.json"]);

function isCopyableAsset(relativePath) {
  const base = path.posix.basename(relativePath);
  if (base.startsWith(".") || forbiddenAssetNames.has(base)) return false;
  if (/\.(?:pem|key|p12|pfx|sqlite|sqlite3|db|tgz)$/i.test(base)) return false;
  if (relativePath.split("/").some((part) => ["node_modules", "dist", ".test-dist", ".git"].includes(part))) return false;
  if (["LICENSE", "NOTICE", "COPYING"].includes(base)) return true;
  return copyableExtensions.has(path.posix.extname(base).toLowerCase());
}

function directoryReadmeTarget(relativeDirectory) {
  if (relativeDirectory === "") return "README.md";
  return `${relativeDirectory.replaceAll(/\/+$/g, "")}/README.md`;
}

function rewriteLocalHref(rawHref, sourceRelativePath, sourceOutputPath) {
  if (rawHref.trim() === "" || rawHref.startsWith("#") || isExternalHref(rawHref)) {
    return rawHref;
  }
  const parts = splitHref(rawHref);
  const decodedTargetPath = decodePathComponent(parts.path);
  let targetRelative = resolveMarkdownRelative(sourceRelativePath, decodedTargetPath);
  targetRelative = targetRelative.replaceAll(/^\.\//g, "");

  let targetOutput;
  if (targetRelative === "" || targetRelative.endsWith("/")) {
    const readme = directoryReadmeTarget(targetRelative);
    if (outputByInput.has(readme)) targetOutput = outputByInput.get(readme);
  }
  if (targetOutput === undefined && outputByInput.has(targetRelative)) {
    targetOutput = outputByInput.get(targetRelative);
  }
  if (targetOutput === undefined && existsSync(path.join(repositoryRoot, targetRelative))) {
    const targetStat = statSync(path.join(repositoryRoot, targetRelative));
    if (targetStat.isDirectory()) {
      const readme = directoryReadmeTarget(targetRelative);
      if (outputByInput.has(readme)) targetOutput = outputByInput.get(readme);
    } else if (targetStat.isFile() && isCopyableAsset(targetRelative)) {
      targetOutput = targetRelative;
      copiedAssets.set(targetRelative, targetRelative);
    }
  }
  if (targetOutput === undefined) {
    return rawHref;
  }

  const suffix = `${parts.query === "" ? "" : `?${parts.query}`}${parts.hash === "" ? "" : `#${parts.hash}`}`;
  const isAsset = copiedAssets.get(targetRelative) === targetOutput;
  const base = isAsset
    ? relativeFileUrl(sourceOutputPath, targetOutput)
    : relativeUrl(sourceOutputPath, targetOutput);
  return `${base}${suffix}`;
}

function headingIdsPlugin(md) {
  md.core.ruler.push("tenantdb_heading_ids", (state) => {
    const used = new Set();
    for (let index = 0; index < state.tokens.length; index += 1) {
      const token = state.tokens[index];
      if (token.type !== "heading_open") continue;
      const inline = state.tokens[index + 1]?.type === "inline" ? state.tokens[index + 1] : undefined;
      token.attrSet("id", uniqueSlug(inlinePlainText(inline), used));
    }
  });
}

function rewriteLinksPlugin(sourceRelativePath, sourceOutputPath) {
  return (md) => {
    md.core.ruler.push("tenantdb_rewrite_links", (state) => {
      for (const token of state.tokens) {
        if (token.type !== "inline") continue;
        for (const child of token.children ?? []) {
          if (child.type === "link_open") {
            const href = child.attrGet("href");
            if (href !== undefined) child.attrSet("href", rewriteLocalHref(href, sourceRelativePath, sourceOutputPath));
          } else if (child.type === "image") {
            const src = child.attrGet("src");
            if (src !== undefined) child.attrSet("src", rewriteLocalHref(src, sourceRelativePath, sourceOutputPath));
          }
        }
      }
    });
  };
}

function pageTitle(relativePath, markdown) {
  const scanned = scanMarkdown(markdown);
  const firstHeading = scanned.headings.find((heading) => heading.level === 1) ?? scanned.headings[0];
  if (firstHeading !== undefined && firstHeading.text !== "") return firstHeading.text;
  return relativePath.replace(/\.md$/i, "").split("/").pop() ?? relativePath;
}

function groupNameFor(relativePath) {
  if (!relativePath.includes("/")) return "Start";
  if (relativePath.startsWith("docs/runbooks/")) return "Runbooks";
  if (relativePath.startsWith("docs/")) return "Operations";
  if (relativePath.startsWith("typescript/")) return "TypeScript";
  if (relativePath.startsWith("go/")) return "Go";
  if (relativePath.startsWith("spec/")) return "Conformance";
  if (relativePath.startsWith("examples/")) return "Examples";
  return "More";
}

const groupOrder = ["Start", "Operations", "Runbooks", "TypeScript", "Go", "Conformance", "Examples", "More"];
const pages = markdownFiles.map((relativePath) => {
  const markdown = readFileSync(path.join(repositoryRoot, relativePath), "utf8");
  return {
    input: relativePath,
    output: outputByInput.get(relativePath),
    markdown,
    title: pageTitle(relativePath, markdown),
    group: groupNameFor(relativePath),
  };
});

function sortedGroupPages(group) {
  return pages
    .filter((page) => page.group === group)
    .sort((left, right) => left.input.localeCompare(right.input));
}

function navigationHtml(currentOutput) {
  const sections = [];
  for (const group of groupOrder) {
    const groupPages = sortedGroupPages(group);
    if (groupPages.length === 0) continue;
    const items = groupPages.map((page) => {
      const href = relativeUrl(currentOutput, page.output);
      const current = page.output === currentOutput ? ' aria-current="page" class="current"' : "";
      return `<li><a${current} href="${escapeHtml(href)}">${escapeHtml(page.title)}</a></li>`;
    }).join("\n");
    sections.push(`<section class="nav-group"><h2>${escapeHtml(group)}</h2><ul>${items}</ul></section>`);
  }
  return sections.join("\n");
}

function layout({ title, source, output, body }) {
  const stylesheet = relativeFileUrl(output, "assets/site.css");
  const home = relativeUrl(output, "index.html");
  const spec = outputByInput.has("SPEC.md") ? relativeUrl(output, outputByInput.get("SPEC.md")) : home;
  const typescript = outputByInput.has("typescript/README.md") ? relativeUrl(output, outputByInput.get("typescript/README.md")) : home;
  const go = outputByInput.has("go/README.md") ? relativeUrl(output, outputByInput.get("go/README.md")) : home;
  const conformance = outputByInput.has("spec/conformance/README.md") ? relativeUrl(output, outputByInput.get("spec/conformance/README.md")) : home;
  const sourceNote = source === undefined ? "" : `<p class="source-note">Generated from <code>${escapeHtml(source)}</code></p>`;
  return `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <meta name="description" content="tenant-db specification, implementation guides, operations, and conformance documentation">
  <title>${escapeHtml(title)} · tenant-db docs</title>
  <link rel="stylesheet" href="${escapeHtml(stylesheet)}">
</head>
<body>
  <header class="site-header">
    <a class="brand" href="${escapeHtml(home)}"><span class="brand-mark" aria-hidden="true"></span><span>tenant-db</span><small>documentation</small></a>
    <nav class="top-nav" aria-label="Primary">
      <a href="${escapeHtml(spec)}">Specification</a>
      <a href="${escapeHtml(typescript)}">TypeScript</a>
      <a href="${escapeHtml(go)}">Go</a>
      <a href="${escapeHtml(conformance)}">Conformance</a>
    </nav>
  </header>
  <div class="page-shell">
    <aside class="sidebar" aria-label="Documentation index">
      ${navigationHtml(output)}
    </aside>
    <main class="content" id="main-content">
      <article class="document">
${body}
      </article>
      <footer class="page-footer">
        ${sourceNote}
        <p>tenant-db is pre-1.0 alpha software. Deployment and compatibility claims require the executable evidence cited in these documents.</p>
      </footer>
    </main>
  </div>
</body>
</html>
`;
}

function renderPage(page) {
  const md = createMarkdownParser();
  headingIdsPlugin(md);
  rewriteLinksPlugin(page.input, page.output)(md);
  const body = md.render(page.markdown);
  return layout({
    title: page.title,
    source: page.input,
    output: page.output,
    body,
  });
}

function writeOutputFile(relativePath, contents) {
  const fullPath = path.join(outputRoot, relativePath);
  mkdirSync(path.dirname(fullPath), { recursive: true });
  writeFileSync(fullPath, contents, "utf8");
}

function copyAssets() {
  for (const [sourceRelative, targetRelative] of copiedAssets) {
    const fullTarget = path.join(outputRoot, targetRelative);
    mkdirSync(path.dirname(fullTarget), { recursive: true });
    cpSync(path.join(repositoryRoot, sourceRelative), fullTarget);
  }
}

function notFoundPage() {
  const body = `<h1>Page not found</h1>
<p>The documentation page you requested is not part of this published snapshot.</p>
<p><a href="./">Return to the tenant-db documentation home</a>.</p>`;
  return layout({ title: "Page not found", source: undefined, output: "404.html", body });
}

const stylesheet = String.raw`:root {
  --paper: #f7f8f4;
  --surface: #ffffff;
  --ink: #182521;
  --muted: #5e6e68;
  --line: #d9e0d8;
  --pine: #255d49;
  --pine-dark: #173c30;
  --mint: #dcebe3;
  --amber: #b8751f;
  --code-ink: #e8f0ea;
  --code-surface: #14231f;
  --focus: #1769aa;
  color-scheme: light;
}

* { box-sizing: border-box; }
html { scroll-padding-top: 5.5rem; }
body {
  margin: 0;
  background: var(--paper);
  color: var(--ink);
  font-family: "Avenir Next", "Segoe UI", system-ui, -apple-system, sans-serif;
  font-size: 16px;
  line-height: 1.6;
}

a { color: var(--pine); text-decoration-thickness: 0.08em; text-underline-offset: 0.18em; }
a:hover { color: var(--pine-dark); }
a:focus-visible, button:focus-visible {
  outline: 3px solid var(--focus);
  outline-offset: 3px;
  border-radius: 0.2rem;
}

.site-header {
  position: sticky;
  top: 0;
  z-index: 10;
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 1.5rem;
  min-height: 4.25rem;
  padding: 0 1.4rem;
  border-bottom: 1px solid var(--line);
  background: rgba(247, 248, 244, 0.96);
  backdrop-filter: blur(12px);
}
.brand {
  display: inline-flex;
  align-items: center;
  gap: 0.7rem;
  color: var(--ink);
  font-weight: 760;
  letter-spacing: -0.02em;
  text-decoration: none;
  white-space: nowrap;
}
.brand small {
  color: var(--muted);
  font-size: 0.78rem;
  font-weight: 600;
  margin-left: 0.1rem;
}
.brand-mark {
  width: 1.15rem;
  height: 1.55rem;
  display: inline-block;
  border: 2px solid var(--pine);
  border-radius: 0.2rem;
  background:
    linear-gradient(to bottom, transparent 0 31%, var(--pine) 31% 36%, transparent 36% 64%, var(--pine) 64% 69%, transparent 69%);
  box-shadow: inset 0 0 0 2px var(--surface);
}
.top-nav {
  display: flex;
  align-items: center;
  gap: 0.35rem;
  overflow-x: auto;
}
.top-nav a {
  border-radius: 999px;
  color: var(--muted);
  font-size: 0.91rem;
  font-weight: 650;
  padding: 0.45rem 0.72rem;
  text-decoration: none;
  white-space: nowrap;
}
.top-nav a:hover { background: var(--mint); color: var(--pine-dark); }

.page-shell {
  display: grid;
  grid-template-columns: minmax(14rem, 18rem) minmax(0, 1fr);
  max-width: 1440px;
  margin: 0 auto;
}
.sidebar {
  align-self: start;
  border-right: 1px solid var(--line);
  max-height: calc(100vh - 4.25rem);
  overflow: auto;
  padding: 1.25rem 1rem 3rem 1.35rem;
  position: sticky;
  top: 4.25rem;
}
.nav-group { margin: 0 0 1.35rem; }
.nav-group h2 {
  color: var(--pine-dark);
  font-size: 0.78rem;
  font-weight: 760;
  letter-spacing: 0.02em;
  margin: 0 0 0.35rem;
}
.nav-group ul { list-style: none; margin: 0; padding: 0; }
.nav-group li { margin: 0; }
.nav-group a {
  border-left: 2px solid transparent;
  color: var(--muted);
  display: block;
  font-size: 0.88rem;
  line-height: 1.35;
  margin-left: -0.35rem;
  padding: 0.32rem 0.3rem 0.32rem 0.35rem;
  text-decoration: none;
}
.nav-group a:hover { color: var(--pine-dark); border-left-color: var(--line); }
.nav-group a.current {
  border-left-color: var(--amber);
  color: var(--pine-dark);
  font-weight: 720;
}

.content { min-width: 0; padding: 2rem clamp(1.2rem, 4vw, 4rem) 4rem; }
.document {
  background: var(--surface);
  border: 1px solid var(--line);
  border-top: 0.35rem solid var(--pine);
  box-shadow: 0 1rem 2.5rem rgba(24, 37, 33, 0.05);
  margin: 0 auto;
  max-width: 980px;
  padding: clamp(1.5rem, 4vw, 3.4rem);
}
.document > h1:first-child {
  border-bottom: 1px solid var(--line);
  font-family: Charter, "Iowan Old Style", Georgia, serif;
  font-size: clamp(2.2rem, 5vw, 4rem);
  letter-spacing: -0.045em;
  line-height: 0.98;
  margin: 0 0 1.8rem;
  padding-bottom: 1.35rem;
}
.document h1, .document h2, .document h3, .document h4, .document h5, .document h6 {
  color: var(--pine-dark);
  font-family: Charter, "Iowan Old Style", Georgia, serif;
  letter-spacing: -0.018em;
  line-height: 1.16;
  margin: 2.1em 0 0.65em;
}
.document h1 { font-size: 2.25rem; }
.document h2 {
  border-top: 1px solid var(--line);
  font-size: 1.78rem;
  padding-top: 1.15rem;
}
.document h3 { font-size: 1.38rem; }
.document h4 { font-size: 1.12rem; }
.document p, .document li { max-width: 78ch; }
.document p { margin: 0.85rem 0; }
.document ul, .document ol { padding-left: 1.45rem; }
.document li + li { margin-top: 0.25rem; }
.document blockquote {
  border-left: 0.3rem solid var(--amber);
  color: var(--muted);
  margin: 1.2rem 0;
  padding: 0.1rem 0 0.1rem 1rem;
}
.document hr { border: 0; border-top: 1px solid var(--line); margin: 2rem 0; }

.document code {
  background: #eef3ef;
  border-radius: 0.22rem;
  font-family: "SF Mono", ui-monospace, Menlo, Consolas, monospace;
  font-size: 0.89em;
  padding: 0.12em 0.3em;
}
.document pre {
  background: var(--code-surface);
  border-radius: 0.45rem;
  color: var(--code-ink);
  line-height: 1.48;
  margin: 1.25rem 0;
  overflow-x: auto;
  padding: 1rem 1.1rem;
}
.document pre code {
  background: transparent;
  border-radius: 0;
  color: inherit;
  font-size: 0.88rem;
  padding: 0;
}

.document table {
  border-collapse: collapse;
  display: block;
  margin: 1.35rem 0;
  max-width: 100%;
  overflow-x: auto;
}
.document th, .document td {
  border: 1px solid var(--line);
  padding: 0.55rem 0.7rem;
  vertical-align: top;
}
.document th {
  background: #edf3ee;
  color: var(--pine-dark);
  font-size: 0.9rem;
  text-align: left;
}
.document tr:nth-child(even) td { background: #fafbf8; }
.document img { height: auto; max-width: 100%; }

.page-footer {
  border-top: 1px solid var(--line);
  color: var(--muted);
  font-size: 0.88rem;
  margin: 2rem auto 0;
  max-width: 980px;
  padding-top: 1rem;
}
.page-footer p { margin: 0.35rem 0; }
.source-note code { font-size: 0.82rem; }

@media (max-width: 860px) {
  .site-header { align-items: flex-start; flex-direction: column; gap: 0.55rem; padding-bottom: 0.65rem; position: static; }
  .top-nav { width: 100%; }
  .page-shell { display: block; }
  .sidebar {
    border-bottom: 1px solid var(--line);
    border-right: 0;
    max-height: 18rem;
    position: static;
    padding-bottom: 1rem;
  }
  .content { padding-top: 1.2rem; }
  .document { border-left: 0; border-right: 0; padding-left: 1.1rem; padding-right: 1.1rem; }
}

@media (prefers-reduced-motion: no-preference) {
  html { scroll-behavior: smooth; }
}
`;

function collectIds(html) {
  const ids = new Set();
  for (const match of html.matchAll(/\bid="([^"]+)"/g)) {
    ids.add(decodeBasicHtmlEntities(match[1]));
  }
  return ids;
}

function validateGeneratedSite() {
  const failures = [];
  let referenceCount = 0;
  const htmlFiles = walkFiles(outputRoot).filter((file) => file.endsWith(".html"));
  const outputFiles = new Set(walkFiles(outputRoot));

  function outputTargetExists(target) {
    if (outputFiles.has(target)) return { exists: true, file: target };
    const withoutTrailing = target.replaceAll(/\/+$/g, "");
    const index = withoutTrailing === "" ? "index.html" : `${withoutTrailing}/index.html`;
    if (outputFiles.has(index)) return { exists: true, file: index };
    return { exists: false, file: target };
  }

  for (const htmlFile of htmlFiles) {
    const html = readFileSync(path.join(outputRoot, htmlFile), "utf8");
    for (const match of html.matchAll(/\s(?:href|src)="([^"]+)"/g)) {
      const rawReference = decodeBasicHtmlEntities(match[1]);
      if (rawReference.trim() === "" || isExternalHref(rawReference)) continue;
      referenceCount += 1;
      const parts = splitHref(rawReference);
      const referencePath = decodePathComponent(parts.path);
      const currentDirectory = path.posix.dirname(htmlFile);
      let resolved = referencePath.startsWith("/")
        ? path.posix.normalize(referencePath.slice(1))
        : path.posix.normalize(path.posix.join(currentDirectory === "." ? "" : currentDirectory, referencePath));
      if (resolved === "." || resolved === "./") resolved = "";
      if (resolved.startsWith("../") || resolved === "..") {
        failures.push(`${htmlFile}: reference escapes site: ${rawReference}`);
        continue;
      }
      const target = outputTargetExists(resolved);
      if (!target.exists) {
        failures.push(`${htmlFile}: missing generated target ${resolved || "index.html"} (${rawReference})`);
        continue;
      }
      if (parts.hash !== "" && target.file.endsWith(".html")) {
        const targetHtml = readFileSync(path.join(outputRoot, target.file), "utf8");
        const anchor = decodePathComponent(parts.hash);
        if (!collectIds(targetHtml).has(anchor)) {
          failures.push(`${htmlFile}: missing anchor #${anchor} in ${target.file}`);
        }
      }
    }
  }

  if (failures.length !== 0) {
    console.error(`pages-build: generated-site validation failed (${failures.length} broken reference(s))`);
    for (const failure of failures) console.error(`- ${failure}`);
    process.exit(1);
  }
  return { htmlFiles: htmlFiles.length, referenceCount };
}

const buildMarkerName = ".tenantdb-pages-build";
if (existsSync(outputRoot)) {
  const entries = readdirSync(outputRoot);
  if (entries.length !== 0 && !existsSync(path.join(outputRoot, buildMarkerName))) {
    console.error(`pages-build: refusing to replace non-empty directory without ${buildMarkerName}: ${outputRoot}`);
    process.exit(2);
  }
  rmSync(outputRoot, { recursive: true, force: true });
}
mkdirSync(outputRoot, { recursive: true });
writeFileSync(path.join(outputRoot, buildMarkerName), "tenant-db static documentation output\n", "utf8");
mkdirSync(path.join(outputRoot, "assets"), { recursive: true });
writeFileSync(path.join(outputRoot, "assets", "site.css"), `${stylesheet}\n`, "utf8");
writeFileSync(path.join(outputRoot, ".nojekyll"), "", "utf8");

for (const page of pages) {
  writeOutputFile(page.output, renderPage(page));
}
copyAssets();
writeOutputFile("404.html", notFoundPage());

const validation = validateGeneratedSite();
console.log(
  `pages-build: ok (${pages.length + 1} HTML pages, ${copiedAssets.size} copied asset(s), ` +
  `${validation.referenceCount} generated local link/asset reference(s) validated) -> ${outputRoot}`,
);
