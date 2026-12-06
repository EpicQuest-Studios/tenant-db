import MarkdownIt from "markdown-it";
import { readdirSync } from "node:fs";
import path from "node:path";

export const EXCLUDED_DIRECTORY_NAMES = new Set([
  ".git",
  ".pages-dist",
  ".test-dist",
  "dist",
  "node_modules",
]);

export function collectMarkdownFiles(rootDirectory) {
  const root = path.resolve(rootDirectory);
  const result = [];
  function walk(directory) {
    for (const entry of readdirSync(directory, { withFileTypes: true })) {
      if (entry.name.startsWith(".") && entry.name !== ".github") {
        continue;
      }
      const fullPath = path.join(directory, entry.name);
      if (entry.isDirectory()) {
        if (!EXCLUDED_DIRECTORY_NAMES.has(entry.name)) {
          walk(fullPath);
        }
      } else if (entry.isFile() && entry.name.toLowerCase().endsWith(".md")) {
        result.push(path.relative(root, fullPath).split(path.sep).join("/"));
      }
    }
  }
  walk(root);
  return result.sort();
}

export function createMarkdownParser(options = {}) {
  return new MarkdownIt({
    html: true,
    linkify: true,
    typographer: false,
    ...options,
  });
}

export function inlinePlainText(inlineToken) {
  if (inlineToken == null) {
    return "";
  }
  let output = "";
  for (const child of inlineToken.children ?? []) {
    if (child.type === "text" || child.type === "code_inline") {
      output += child.content;
    } else if (child.type === "softbreak" || child.type === "hardbreak") {
      output += " ";
    } else if (child.type === "html_inline") {
      output += child.content.replaceAll(/<[^>]+>/g, "");
    }
  }
  return output.replaceAll(/\s+/g, " ").trim();
}

export function githubSlug(text) {
  return text
    .trim()
    .toLowerCase()
    .replaceAll(/[^\p{L}\p{N}\p{M}_\- ]/gu, "")
    .replaceAll(/\s+/g, "-");
}

export function uniqueSlug(text, used) {
  const base = githubSlug(text);
  let slug = base;
  let suffix = 0;
  while (used.has(slug)) {
    suffix += 1;
    slug = `${base}-${suffix}`;
  }
  used.add(slug);
  return slug;
}

export function scanMarkdown(markdown) {
  const md = createMarkdownParser();
  const tokens = md.parse(markdown, {});
  const links = [];
  const headings = [];
  const usedSlugs = new Set();

  for (let index = 0; index < tokens.length; index += 1) {
    const token = tokens[index];
    if (token.type === "heading_open") {
      const inline = tokens[index + 1]?.type === "inline" ? tokens[index + 1] : undefined;
      const text = inlinePlainText(inline);
      headings.push({
        level: Number(token.tag.slice(1)),
        text,
        slug: uniqueSlug(text, usedSlugs),
        line: (token.map?.[0] ?? 0) + 1,
      });
    }
    if (token.type !== "inline") {
      continue;
    }
    for (const child of token.children ?? []) {
      if (child.type === "link_open") {
        links.push({
          kind: "link",
          href: child.attrGet("href") ?? "",
          line: (token.map?.[0] ?? 0) + 1,
        });
      } else if (child.type === "image") {
        links.push({
          kind: "image",
          href: child.attrGet("src") ?? "",
          line: (token.map?.[0] ?? 0) + 1,
        });
      }
    }
  }
  return { links, headings };
}

export function splitHref(href) {
  const hashIndex = href.indexOf("#");
  const beforeHash = hashIndex >= 0 ? href.slice(0, hashIndex) : href;
  const hash = hashIndex >= 0 ? href.slice(hashIndex + 1) : "";
  const queryIndex = beforeHash.indexOf("?");
  return {
    path: queryIndex >= 0 ? beforeHash.slice(0, queryIndex) : beforeHash,
    query: queryIndex >= 0 ? beforeHash.slice(queryIndex + 1) : "",
    hash,
  };
}

export function isExternalHref(href) {
  return href.startsWith("//") || /^[A-Za-z][A-Za-z0-9+.-]*:/.test(href);
}

export function decodePathComponent(value) {
  try {
    return decodeURIComponent(value);
  } catch {
    return value;
  }
}

export function resolveMarkdownRelative(sourceRelativePath, targetPath) {
  const posixPath = targetPath.split(path.sep).join("/");
  const baseDirectory = path.posix.dirname(sourceRelativePath);
  const resolved = posixPath.startsWith("/")
    ? path.posix.normalize(posixPath.slice(1))
    : path.posix.normalize(path.posix.join(baseDirectory, posixPath));
  return resolved === "." ? "" : resolved;
}
