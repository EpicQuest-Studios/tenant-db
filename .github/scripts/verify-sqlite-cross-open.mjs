#!/usr/bin/env node
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const repoRoot = fileURLToPath(new URL('../..', import.meta.url));
const tsHelper = path.join(repoRoot, '.github', 'scripts', 'sqlite-cross-open-ts.mjs');
const defaultOut = path.join(tmpdir(), 'sqlite-cross-open-report.json');

function usage() {
  return 'usage: verify-sqlite-cross-open.mjs [--out report.json] [--keep]';
}

function parseArgs(argv) {
  const options = { out: defaultOut, keep: false };
  for (let index = 0; index < argv.length; index += 1) {
    if (argv[index] === '--keep') {
      options.keep = true;
    } else if (argv[index] === '--out' && index + 1 < argv.length) {
      options.out = path.resolve(argv[index + 1]);
      index += 1;
    } else {
      throw new Error(usage());
    }
  }
  return options;
}

function run(command, args, cwd) {
  const result = spawnSync(command, args, { cwd, encoding: 'utf8', env: process.env });
  if (result.error !== undefined) throw result.error;
  if (result.status !== 0) {
    throw new Error(`${command} ${args.join(' ')} exited ${result.status}\nstdout:\n${result.stdout}\nstderr:\n${result.stderr}`);
  }
  return result;
}

function readJson(file) {
  return JSON.parse(readFileSync(file, 'utf8'));
}

function assertCondition(condition, message) {
  if (!condition) throw new Error(message);
}

function compareDirection(name, producer, consumer) {
  assertCondition(producer.mode === 'provision', `${name}: producer evidence is not provision mode`);
  assertCondition(consumer.mode === 'verify', `${name}: consumer evidence is not verify mode`);
  for (const key of [
    'tenantId', 'tenantKey', 'databaseId', 'databasePath', 'shardId', 'namespaceId', 'isolation',
    'lifecycleGeneration', 'schemaUnitId', 'targetSchemaVersion', 'appliedSchemaVersion', 'schemaState', 'schemaFingerprint',
  ]) {
    assertCondition(consumer[key] === producer[key], `${name}: consumer ${key}=${consumer[key]} does not match producer ${producer[key]}`);
  }
  assertCondition(/^[0-9a-f]{64}$/.test(producer.schemaFingerprint), `${name}: fingerprint is not sha256 hex`);
  assertCondition(consumer.verifyOutcome === 'verified', `${name}: consumer verify outcome ${consumer.verifyOutcome}`);
  assertCondition(consumer.verifyDifferenceCount === 0, `${name}: consumer difference count ${consumer.verifyDifferenceCount}`);
  assertCondition(consumer.verifyFingerprint === producer.schemaFingerprint, `${name}: consumer verified fingerprint differs from producer metadata fingerprint`);
  assertCondition(existsSync(producer.registryPath), `${name}: registry file missing`);
  assertCondition(existsSync(producer.databasePath), `${name}: tenant database file missing`);
}

try {
  const options = parseArgs(process.argv.slice(2));
  const work = mkdtempSync(path.join(tmpdir(), 'tenant-db-cross-open-'));
  try {
    const tsRoot = path.join(work, 'typescript-produced');
    const goRoot = path.join(work, 'go-produced');
    mkdirSync(tsRoot, { recursive: true, mode: 0o700 });
    mkdirSync(goRoot, { recursive: true, mode: 0o700 });
    const files = {
      tsProducer: path.join(work, 'ts-producer.json'),
      goVerifyTs: path.join(work, 'go-verify-ts.json'),
      goProducer: path.join(work, 'go-producer.json'),
      tsVerifyGo: path.join(work, 'ts-verify-go.json'),
    };

    run(process.execPath, [tsHelper, 'provision', '--root', tsRoot, '--tenant-id', 'cross-ts-producer', '--out', files.tsProducer], repoRoot);
    run('go', ['run', './tck/cmd/sqliteexchange', 'verify', '-root', tsRoot, '-tenant-key', readJson(files.tsProducer).tenantKey, '-out', files.goVerifyTs], path.join(repoRoot, 'go'));

    run('go', ['run', './tck/cmd/sqliteexchange', 'provision', '-root', goRoot, '-tenant-id', 'cross-go-producer', '-out', files.goProducer], path.join(repoRoot, 'go'));
    run(process.execPath, [tsHelper, 'verify', '--root', goRoot, '--tenant-key', readJson(files.goProducer).tenantKey, '--out', files.tsVerifyGo], repoRoot);

    const evidence = {
      typescriptToGo: { producer: readJson(files.tsProducer), consumer: readJson(files.goVerifyTs) },
      goToTypescript: { producer: readJson(files.goProducer), consumer: readJson(files.tsVerifyGo) },
    };
    assertCondition(evidence.typescriptToGo.producer.language === 'typescript' && evidence.typescriptToGo.consumer.language === 'go', 'typescript→go language evidence mismatch');
    assertCondition(evidence.goToTypescript.producer.language === 'go' && evidence.goToTypescript.consumer.language === 'typescript', 'go→typescript language evidence mismatch');
    compareDirection('typescript→go', evidence.typescriptToGo.producer, evidence.typescriptToGo.consumer);
    compareDirection('go→typescript', evidence.goToTypescript.producer, evidence.goToTypescript.consumer);

    const report = {
      schemaVersion: 1,
      check: 'sqlite-cross-open-artifact-exchange',
      status: 'passed',
      directions: evidence,
    };
    mkdirSync(path.dirname(options.out), { recursive: true, mode: 0o700 });
    writeFileSync(options.out, `${JSON.stringify(report, null, 2)}\n`, { mode: 0o600 });
    console.log(`sqlite cross-open artifact exchange passed: typescript→go and go→typescript; report=${options.out}`);
    if (options.keep) console.log(`retained exchange workspaces: ${work}`);
  } finally {
    if (!options.keep) rmSync(work, { recursive: true, force: true });
  }
} catch (error) {
  console.error(`verify-sqlite-cross-open: ${error instanceof Error ? error.stack ?? error.message : String(error)}`);
  process.exit(1);
}
