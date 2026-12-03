#!/usr/bin/env node
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import path from 'node:path';

const args = process.argv.slice(2);
if (args.length > 2) {
  console.error('usage: extract-go-benchmark-report.mjs [go-test-output.txt] [report-out.json]');
  process.exit(64);
}
const [inputPath = '/tmp/go-benchmark-output.txt', outputPath = 'benchmark-artifacts/go-sqlite-phase1-benchmarks.json'] = args;
const prefix = 'TENANTDB_BENCH_JSON ';
const output = await readFile(inputPath, 'utf8');
const reports = [];
for (const [index, line] of output.split(/\r?\n/).entries()) {
  const prefixIndex = line.indexOf(prefix);
  if (prefixIndex < 0) continue;
  let report;
  try {
    report = JSON.parse(line.slice(prefixIndex + prefix.length));
  } catch (error) {
    throw new Error(`${inputPath}:${index + 1}: invalid benchmark JSON: ${error instanceof Error ? error.message : String(error)}`);
  }
  if (report === null || typeof report !== 'object' || Array.isArray(report)) {
    throw new Error(`${inputPath}:${index + 1}: benchmark JSON is not an object`);
  }
  reports.push(report);
}
if (reports.length === 0) {
  throw new Error(`${inputPath}: no ${prefix.trim()} lines found`);
}
const requiredBenchmarks = ['BenchmarkSQLiteProvisionAndOpen', 'BenchmarkSQLiteReopenAfterEviction'];
const seenBenchmarks = new Set(reports.map((report) => report.benchmark));
const missingBenchmarks = requiredBenchmarks.filter((benchmark) => !seenBenchmarks.has(benchmark));
if (missingBenchmarks.length > 0) {
  throw new Error(`${inputPath}: missing benchmark reports: ${missingBenchmarks.join(', ')}`);
}
const artifact = {
  schemaVersion: 1,
  benchmark: 'tenant-db-go-sqlite-phase1',
  command: "go test ./benchmarks -run '^$' -bench . -benchtime=20x",
  reportCount: reports.length,
  reports,
};
await mkdir(path.dirname(outputPath), { recursive: true });
await writeFile(outputPath, `${JSON.stringify(artifact, null, 2)}\n`);
console.log(`wrote ${reports.length} Go benchmark reports to ${outputPath}`);
