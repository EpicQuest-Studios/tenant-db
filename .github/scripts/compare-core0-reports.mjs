#!/usr/bin/env node
// Compare TypeScript and Go core-0 TCK reports as normalized data, independent
// of whitespace, object member order, and vector execution order. TypeScript's
// skippedOutcomes is diagnostic-only for the core-0 selection (it is empty when
// every vector applies) and is therefore excluded from the cross-language
// contract; Go keeps only the normalized outcomes surface.
import { readFile, writeFile } from 'node:fs/promises';

const args = process.argv.slice(2);
if (args.length === 1 || args.length > 4) {
  console.error('usage: compare-core0-reports.mjs [typescript-report.json go-report.json] [ts-normalized-out] [go-normalized-out]');
  process.exit(64);
}
const [tsPath = '/tmp/ts-core0-report.json', goPath = '/tmp/go-core0-report.json', tsOut = '/tmp/ts-core0-normalized.json', goOut = '/tmp/go-core0-normalized.json'] = args;

function normalize(value) {
  if (Array.isArray(value)) {
    return value.map(normalize);
  }
  if (value !== null && typeof value === 'object') {
    const out = {};
    for (const key of Object.keys(value).sort()) {
      if (key !== 'skippedOutcomes') out[key] = normalize(value[key]);
    }
    return out;
  }
  return value;
}

function canonical(value) {
  if (Array.isArray(value)) return `[${value.map(canonical).join(',')}]`;
  if (value !== null && typeof value === 'object') {
    return `{${Object.keys(value).sort().map((key) => `${JSON.stringify(key)}:${canonical(value[key])}`).join(',')}}`;
  }
  return JSON.stringify(value);
}

const reports = [];
for (const path of [tsPath, goPath]) {
  const parsed = JSON.parse(await readFile(path, 'utf8'));
  if (!Array.isArray(parsed.outcomes)) throw new Error(`${path}: missing outcomes array`);
  parsed.outcomes = [...parsed.outcomes].sort((a, b) => String(a.vectorId).localeCompare(String(b.vectorId)));
  reports.push(normalize(parsed));
}
const [tsCanonical, goCanonical] = reports.map(canonical);
await writeFile(tsOut, `${tsCanonical}\n`);
await writeFile(goOut, `${goCanonical}\n`);
if (tsCanonical !== goCanonical) {
  console.error(`core-0 reports differ after normalization; compare ${tsOut} and ${goOut}`);
  process.exit(1);
}
const report = reports[0];
console.log(`core-0 reports match after normalization: vectorCount=${report.vectorCount} passed=${report.passed} failed=${report.failed} skipped=${report.skipped}`);
