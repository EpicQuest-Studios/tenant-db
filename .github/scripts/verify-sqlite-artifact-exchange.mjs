#!/usr/bin/env node
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const repoRoot = fileURLToPath(new URL('../..', import.meta.url));
const tsHelper = path.join(repoRoot, '.github', 'scripts', 'sqlite-artifact-exchange-ts.mjs');
const defaultOut = path.join(tmpdir(), 'sqlite-tdba1-artifact-exchange-report.json');
const expectedRow = 'cross-language-row';

function usage() {
  return 'usage: verify-sqlite-artifact-exchange.mjs [--out report.json] [--keep]';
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

function assertProducer(producer, language, name) {
  assertCondition(producer.schemaVersion === 1, `${name}: producer schemaVersion mismatch`);
  assertCondition(producer.language === language, `${name}: producer language ${producer.language}, want ${language}`);
  assertCondition(producer.mode === 'produce', `${name}: producer mode ${producer.mode}`);
  assertCondition(producer.manifest?.envelope === 'tdba1', `${name}: manifest envelope is not tdba1`);
  assertCondition(producer.manifest?.formatVersion === 1 || producer.manifest?.formatVersion === '1', `${name}: tdba1 formatVersion mismatch`);
  assertCondition(producer.manifest?.artifactKind === 'sqlite-database-image', `${name}: artifact kind ${producer.manifest?.artifactKind}`);
  assertCondition(producer.manifest?.purpose === 'export', `${name}: artifact purpose ${producer.manifest?.purpose}`);
  assertCondition(producer.manifest?.compression === 'zstd', `${name}: compression ${producer.manifest?.compression}`);
  assertCondition(producer.manifest?.encryption === undefined, `${name}: exchange artifact must be unencrypted`);
  assertCondition(producer.manifest?.artifactId === producer.artifactId, `${name}: manifest artifactId mismatch`);
  assertCondition(/^[0-9a-f]{64}$/.test(producer.manifestSha256 ?? ''), `${name}: manifestSha256 is not sha256 hex`);
}

function assertDirection(name, producer, consumer, producerLanguage, consumerLanguage) {
  assertProducer(producer, producerLanguage, name);
  assertCondition(consumer.schemaVersion === 1, `${name}: consumer schemaVersion mismatch`);
  assertCondition(consumer.language === consumerLanguage, `${name}: consumer language ${consumer.language}, want ${consumerLanguage}`);
  assertCondition(consumer.mode === 'restore', `${name}: consumer mode ${consumer.mode}`);
  assertCondition(consumer.producerLanguage === producerLanguage, `${name}: consumer producerLanguage mismatch`);
  assertCondition(consumer.artifactId === producer.artifactId, `${name}: consumer artifactId ${consumer.artifactId} != producer ${producer.artifactId}`);
  assertCondition(consumer.operation === 'completed', `${name}: restore operation ${consumer.operation}`);
  assertCondition(consumer.tenantState === 'active', `${name}: restored tenant state ${consumer.tenantState}`);
  assertCondition(Array.isArray(consumer.rows) && consumer.rows.length === 1 && consumer.rows[0] === expectedRow, `${name}: restored rows ${JSON.stringify(consumer.rows)}`);
}

try {
  const options = parseArgs(process.argv.slice(2));
  const work = mkdtempSync(path.join(tmpdir(), 'tenant-db-tdba1-exchange-'));
  try {
    const dirs = {
      tsProduceRoot: path.join(work, 'typescript-producer'),
      goConsumeTsRoot: path.join(work, 'go-consumer-of-ts'),
      goProduceRoot: path.join(work, 'go-producer'),
      tsConsumeGoRoot: path.join(work, 'typescript-consumer-of-go'),
    };
    for (const directory of Object.values(dirs)) mkdirSync(directory, { recursive: true, mode: 0o700 });
    const artifacts = {
      ts: path.join(work, 'typescript-produced.tdba'),
      go: path.join(work, 'go-produced.tdba'),
    };
    const files = {
      tsProducer: path.join(work, 'ts-producer.json'),
      goConsumeTs: path.join(work, 'go-consumer-of-ts.json'),
      goProducer: path.join(work, 'go-producer.json'),
      tsConsumeGo: path.join(work, 'ts-consumer-of-go.json'),
    };

    run(process.execPath, [tsHelper, 'produce', '--root', dirs.tsProduceRoot, '--tenant-id', 'tdba1-ts-producer', '--artifact-out', artifacts.ts, '--out', files.tsProducer], repoRoot);
    run('go', ['run', './tck/cmd/sqliteartifactexchange', 'restore', '-root', dirs.goConsumeTsRoot, '-tenant-id', 'tdba1-ts-imported', '-artifact', artifacts.ts, '-producer-evidence', files.tsProducer, '-out', files.goConsumeTs], path.join(repoRoot, 'go'));

    run('go', ['run', './tck/cmd/sqliteartifactexchange', 'produce', '-root', dirs.goProduceRoot, '-tenant-id', 'tdba1-go-producer', '-artifact-out', artifacts.go, '-out', files.goProducer], path.join(repoRoot, 'go'));
    run(process.execPath, [tsHelper, 'restore', '--root', dirs.tsConsumeGoRoot, '--tenant-id', 'tdba1-go-imported', '--artifact', artifacts.go, '--producer-evidence', files.goProducer, '--out', files.tsConsumeGo], repoRoot);

    const evidence = {
      typescriptToGo: { producer: readJson(files.tsProducer), consumer: readJson(files.goConsumeTs) },
      goToTypescript: { producer: readJson(files.goProducer), consumer: readJson(files.tsConsumeGo) },
    };
    assertCondition(existsSync(artifacts.ts) && existsSync(artifacts.go), 'artifact envelope files were not produced');
    assertDirection('typescript→go', evidence.typescriptToGo.producer, evidence.typescriptToGo.consumer, 'typescript', 'go');
    assertDirection('go→typescript', evidence.goToTypescript.producer, evidence.goToTypescript.consumer, 'go', 'typescript');

    const report = {
      schemaVersion: 1,
      check: 'sqlite-tdba1-artifact-exchange',
      status: 'passed',
      directions: evidence,
    };
    mkdirSync(path.dirname(options.out), { recursive: true, mode: 0o700 });
    writeFileSync(options.out, `${JSON.stringify(report, null, 2)}\n`, { mode: 0o600 });
    console.log(`sqlite tdba1 artifact exchange passed: typescript→go and go→typescript; report=${options.out}`);
    if (options.keep) console.log(`retained exchange workspaces: ${work}`);
  } finally {
    if (!options.keep) rmSync(work, { recursive: true, force: true });
  }
} catch (error) {
  console.error(`verify-sqlite-artifact-exchange: ${error instanceof Error ? error.stack ?? error.message : String(error)}`);
  process.exit(1);
}
