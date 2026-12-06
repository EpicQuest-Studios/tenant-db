#!/usr/bin/env node
import { readFileSync } from "node:fs";

function canonical(value) {
  if (Array.isArray(value)) return `[${value.map(canonical).join(",")}]`;
  if (value !== null && typeof value === "object") return `{${Object.keys(value).sort().map((key) => `${JSON.stringify(key)}:${canonical(value[key])}`).join(",")}}`;
  return JSON.stringify(value);
}
function normalized(path) {
  const parsed = JSON.parse(readFileSync(path, "utf8"));
  return canonical(parsed);
}
const [typescriptReport, goReport] = process.argv.slice(2);
if (typescriptReport === undefined || goReport === undefined) {
  console.error("usage: compare-phase5-reports.mjs <typescript-report.json> <go-report.json>");
  process.exit(2);
}
const ts = normalized(typescriptReport);
const go = normalized(goReport);
if (ts !== go) {
  console.error("phase5 machine-readable reports differ after canonical normalization");
  process.exit(1);
}
console.log("phase5 machine-readable reports are byte-equivalent after canonical normalization");
