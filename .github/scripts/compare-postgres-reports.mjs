#!/usr/bin/env node
import { readFileSync, writeFileSync, mkdirSync } from "node:fs";
import { dirname } from "node:path";

function stable(value) {
  if (Array.isArray(value)) return value.map(stable);
  if (value !== null && typeof value === "object") {
    return Object.fromEntries(Object.keys(value).sort().map((key) => [key, stable(value[key])]));
  }
  return value;
}
function normalize(report) {
  const value = stable(JSON.parse(report));
  if (Array.isArray(value.outcomes)) value.outcomes.sort((a, b) => String(a.vectorId).localeCompare(String(b.vectorId)));
  return `${JSON.stringify(value, null, 2)}\n`;
}
const [, , leftPath, rightPath, normalizedLeft, normalizedRight] = process.argv;
if (leftPath === undefined || rightPath === undefined) {
  console.error("usage: compare-postgres-reports.mjs <left-report> <right-report> [normalized-left] [normalized-right]");
  process.exit(2);
}
const left = normalize(readFileSync(leftPath, "utf8"));
const right = normalize(readFileSync(rightPath, "utf8"));
if (normalizedLeft !== undefined) { mkdirSync(dirname(normalizedLeft), { recursive: true }); writeFileSync(normalizedLeft, left); }
if (normalizedRight !== undefined) { mkdirSync(dirname(normalizedRight), { recursive: true }); writeFileSync(normalizedRight, right); }
if (left !== right) {
  console.error(`postgres conformance reports differ: ${leftPath} != ${rightPath}`);
  process.exit(1);
}
console.log("postgres conformance reports match");
