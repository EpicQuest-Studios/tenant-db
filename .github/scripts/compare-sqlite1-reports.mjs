#!/usr/bin/env node
// Compare TypeScript and Go sqlite-1 reports as normalized data, independent of
// whitespace, object key order, and vector execution order.
import { readFile, writeFile } from 'node:fs/promises';
const [tsPath = '/tmp/ts-sqlite1-report.json', goPath = '/tmp/go-sqlite1-report.json', tsOut = '/tmp/ts-sqlite1-normalized.json', goOut = '/tmp/go-sqlite1-normalized.json'] = process.argv.slice(2);
function normalize(value) {
  if (Array.isArray(value)) return value.map(normalize);
  if (value !== null && typeof value === 'object') return Object.fromEntries(Object.keys(value).sort().map((key) => [key, normalize(value[key])]));
  return value;
}
function canonical(value) {
  if (Array.isArray(value)) return `[${value.map(canonical).join(',')}]`;
  if (value !== null && typeof value === 'object') return `{${Object.keys(value).sort().map((key) => `${JSON.stringify(key)}:${canonical(value[key])}`).join(',')}}`;
  return JSON.stringify(value);
}
const reports = [];
for (const reportPath of [tsPath, goPath]) {
  const parsed = JSON.parse(await readFile(reportPath, 'utf8'));
  parsed.outcomes = [...parsed.outcomes].sort((a, b) => String(a.vectorId).localeCompare(String(b.vectorId)));
  reports.push(normalize(parsed));
}
const [tsCanonical, goCanonical] = reports.map(canonical);
await writeFile(tsOut, `${tsCanonical}\n`); await writeFile(goOut, `${goCanonical}\n`);
if (tsCanonical !== goCanonical) { console.error(`sqlite-1 reports differ after normalization; compare ${tsOut} and ${goOut}`); process.exit(1); }
console.log(`sqlite-1 reports match after normalization: vectorCount=${reports[0].vectorCount} passed=${reports[0].passed}`);
