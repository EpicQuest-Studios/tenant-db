#!/usr/bin/env node
import { existsSync, readFileSync, statSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  collectMarkdownFiles,
  decodePathComponent,
  isExternalHref,
  resolveMarkdownRelative,
  scanMarkdown,
  splitHref,
} from "./markdown-utils.mjs";

const repositoryRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const markdownFiles = collectMarkdownFiles(repositoryRoot);
const documents = new Map();

for (const relativePath of markdownFiles) {
  const markdown = readFileSync(path.join(repositoryRoot, relativePath), "utf8");
  documents.set(relativePath, scanMarkdown(markdown));
}

const failures = [];
let checkedLinks = 0;

for (const [sourcePath, document] of documents) {
  for (const link of document.links) {
    const href = link.href.trim();
    if (href === "" || isExternalHref(href)) {
      continue;
    }
    checkedLinks += 1;
    const parts = splitHref(href);
    const targetPathPart = decodePathComponent(parts.path);
    const targetRelative = parts.path === ""
      ? sourcePath
      : resolveMarkdownRelative(sourcePath, targetPathPart);

    if (targetRelative.startsWith("../") || targetRelative === "..") {
      failures.push(`${sourcePath}:${link.line}: link escapes repository: ${href}`);
      continue;
    }

    const absoluteTarget = path.join(repositoryRoot, targetRelative);
    if (!existsSync(absoluteTarget)) {
      failures.push(`${sourcePath}:${link.line}: missing target ${targetRelative || "<self>"} (${href})`);
      continue;
    }

    const targetStats = statSync(absoluteTarget);
    if (targetStats.isDirectory()) {
      continue;
    }

    if (parts.hash !== "" && targetRelative.toLowerCase().endsWith(".md")) {
      const targetDocument = documents.get(targetRelative);
      if (targetDocument === undefined) {
        failures.push(`${sourcePath}:${link.line}: markdown target is excluded from scanning: ${targetRelative}`);
        continue;
      }
      const anchor = decodePathComponent(parts.hash).toLowerCase();
      if (!targetDocument.headings.some((heading) => heading.slug === anchor)) {
        failures.push(`${sourcePath}:${link.line}: missing anchor #${anchor} in ${targetRelative}`);
      }
    }
  }
}

if (failures.length !== 0) {
  console.error(`markdown-links: failed (${failures.length} broken link(s))`);
  for (const failure of failures) {
    console.error(`- ${failure}`);
  }
  process.exit(1);
}

console.log(`markdown-links: ok (${markdownFiles.length} files, ${checkedLinks} relative links)`);
