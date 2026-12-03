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
const expectedLogicalRow = '<null>||NULL|-9223372036854775808|9223372036854775807|1.5|0|4';
const encryptionKeyId = 'artifact-exchange-key';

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

function assertProducer(producer, language, name, encrypted, logical = false) {
  assertCondition(producer.schemaVersion === 1, `${name}: producer schemaVersion mismatch`);
  assertCondition(producer.language === language, `${name}: producer language ${producer.language}, want ${language}`);
  assertCondition(producer.mode === 'produce', `${name}: producer mode ${producer.mode}`);
  assertCondition(producer.manifest?.envelope === 'tdba1', `${name}: manifest envelope is not tdba1`);
  assertCondition(producer.manifest?.formatVersion === 1 || producer.manifest?.formatVersion === '1', `${name}: tdba1 formatVersion mismatch`);
  assertCondition(producer.manifest?.artifactKind === (logical ? 'sqlite-logical-export' : 'sqlite-database-image'), `${name}: artifact kind ${producer.manifest?.artifactKind}`);
  assertCondition(producer.manifest?.purpose === 'export', `${name}: artifact purpose ${producer.manifest?.purpose}`);
  assertCondition(producer.manifest?.compression === (logical ? 'none' : 'zstd'), `${name}: compression ${producer.manifest?.compression}`);
  assertCondition(producer.manifest?.artifactId === producer.artifactId, `${name}: manifest artifactId mismatch`);
  assertCondition(/^[0-9a-f]{64}$/.test(producer.manifestSha256 ?? ''), `${name}: manifestSha256 is not sha256 hex`);
  if (encrypted) {
    const encryption = producer.manifest?.encryption;
    assertCondition(encryption !== undefined, `${name}: encrypted exchange artifact lacks encryption metadata`);
    assertCondition(encryption?.algorithm === 'AES-256-GCM', `${name}: encryption algorithm ${encryption?.algorithm}`);
    assertCondition(encryption?.keyId === encryptionKeyId, `${name}: encryption keyId ${encryption?.keyId}`);
    assertCondition(encryption?.aadProfile === 'tdba1-v1', `${name}: encryption aadProfile ${encryption?.aadProfile}`);
    const wrapped = Buffer.from(encryption?.wrappedDataKey ?? '', 'base64url');
    assertCondition(wrapped.subarray(0, 5).toString('utf8') === 'TDKW1', `${name}: wrappedDataKey does not use the TDKW1 wire format`);
    assertCondition(producer.manifest?.payloadSha256 === undefined, `${name}: encrypted manifest must omit cleartext payloadSha256`);
  } else {
    assertCondition(producer.manifest?.encryption === undefined, `${name}: unencrypted exchange artifact has encryption metadata`);
    assertCondition(/^[0-9a-f]{64}$/.test(producer.manifest?.payloadSha256 ?? ''), `${name}: unencrypted manifest lacks payloadSha256`);
  }
}

function assertDirection(name, producer, consumer, producerLanguage, consumerLanguage, encrypted, logical = false) {
  assertProducer(producer, producerLanguage, name, encrypted, logical);
  assertCondition(consumer.schemaVersion === 1, `${name}: consumer schemaVersion mismatch`);
  assertCondition(consumer.language === consumerLanguage, `${name}: consumer language ${consumer.language}, want ${consumerLanguage}`);
  assertCondition(consumer.mode === 'restore', `${name}: consumer mode ${consumer.mode}`);
  assertCondition(consumer.producerLanguage === producerLanguage, `${name}: consumer producerLanguage mismatch`);
  assertCondition(consumer.artifactId === producer.artifactId, `${name}: consumer artifactId ${consumer.artifactId} != producer ${producer.artifactId}`);
  assertCondition(consumer.operation === 'completed', `${name}: restore operation ${consumer.operation}`);
  assertCondition(consumer.tenantState === 'active', `${name}: restored tenant state ${consumer.tenantState}`);
  const rowExpectation = logical ? expectedLogicalRow : expectedRow;
  assertCondition(Array.isArray(consumer.rows) && consumer.rows.length === 1 && consumer.rows[0] === rowExpectation, `${name}: restored rows ${JSON.stringify(consumer.rows)}`);
}

function runProduce(exchange, paths) {
  const encryptedArgs = ['--encrypted', String(exchange.encrypted), '--key-id', encryptionKeyId];
  const logicalArgs = exchange.logical ? ['--logical', 'true'] : [];
  if (exchange.producerLanguage === 'typescript') {
    run(process.execPath, [tsHelper, 'produce', '--root', paths.producerRoot, '--tenant-id', exchange.producerTenant, '--artifact-out', paths.artifact, '--out', paths.producerEvidence, ...encryptedArgs, ...logicalArgs], repoRoot);
    return;
  }
  run('go', ['run', './tck/cmd/sqliteartifactexchange', 'produce', '-root', paths.producerRoot, '-tenant-id', exchange.producerTenant, '-artifact-out', paths.artifact, '-out', paths.producerEvidence, `-encrypted=${exchange.encrypted}`, '-key-id', encryptionKeyId, ...(exchange.logical ? ['-logical=true'] : [])], path.join(repoRoot, 'go'));
}

function runRestore(exchange, paths) {
  const encryptedArgs = ['--encrypted', String(exchange.encrypted), '--key-id', encryptionKeyId];
  const logicalArgs = exchange.logical ? ['--logical', 'true'] : [];
  if (exchange.consumerLanguage === 'typescript') {
    run(process.execPath, [tsHelper, 'restore', '--root', paths.consumerRoot, '--tenant-id', exchange.consumerTenant, '--artifact', paths.artifact, '--producer-evidence', paths.producerEvidence, '--out', paths.consumerEvidence, ...encryptedArgs, ...logicalArgs], repoRoot);
    return;
  }
  run('go', ['run', './tck/cmd/sqliteartifactexchange', 'restore', '-root', paths.consumerRoot, '-tenant-id', exchange.consumerTenant, '-artifact', paths.artifact, '-producer-evidence', paths.producerEvidence, '-out', paths.consumerEvidence, `-encrypted=${exchange.encrypted}`, '-key-id', encryptionKeyId, ...(exchange.logical ? ['-logical=true'] : [])], path.join(repoRoot, 'go'));
}

try {
  const options = parseArgs(process.argv.slice(2));
  const work = mkdtempSync(path.join(tmpdir(), 'tenant-db-tdba1-exchange-'));
  try {
    const exchanges = [
      { key: 'typescriptToGo', name: 'typescript→go', producerLanguage: 'typescript', consumerLanguage: 'go', encrypted: false, producerTenant: 'tdba1-ts-producer', consumerTenant: 'tdba1-ts-imported', artifactName: 'typescript-produced.tdba' },
      { key: 'goToTypescript', name: 'go→typescript', producerLanguage: 'go', consumerLanguage: 'typescript', encrypted: false, producerTenant: 'tdba1-go-producer', consumerTenant: 'tdba1-go-imported', artifactName: 'go-produced.tdba' },
      { key: 'encryptedTypescriptToGo', name: 'encrypted typescript→go', producerLanguage: 'typescript', consumerLanguage: 'go', encrypted: true, producerTenant: 'tdba1-ts-producer-encrypted', consumerTenant: 'tdba1-ts-imported-encrypted', artifactName: 'typescript-produced-encrypted.tdba' },
      { key: 'encryptedGoToTypescript', name: 'encrypted go→typescript', producerLanguage: 'go', consumerLanguage: 'typescript', encrypted: true, producerTenant: 'tdba1-go-producer-encrypted', consumerTenant: 'tdba1-go-imported-encrypted', artifactName: 'go-produced-encrypted.tdba' },
      { key: 'logicalTypescriptToGo', name: 'logical typescript→go', producerLanguage: 'typescript', consumerLanguage: 'go', encrypted: false, logical: true, producerTenant: 'logical-ts-producer', consumerTenant: 'logical-ts-imported', artifactName: 'typescript-produced-logical.tdba' },
      { key: 'logicalGoToTypescript', name: 'logical go→typescript', producerLanguage: 'go', consumerLanguage: 'typescript', encrypted: false, logical: true, producerTenant: 'logical-go-producer', consumerTenant: 'logical-go-imported', artifactName: 'go-produced-logical.tdba' },
    ];
    const evidence = {};
    const artifactFiles = [];
    for (const exchange of exchanges) {
      const paths = {
        producerRoot: path.join(work, `${exchange.key}-producer`),
        consumerRoot: path.join(work, `${exchange.key}-consumer`),
        artifact: path.join(work, exchange.artifactName),
        producerEvidence: path.join(work, `${exchange.key}-producer.json`),
        consumerEvidence: path.join(work, `${exchange.key}-consumer.json`),
      };
      mkdirSync(paths.producerRoot, { recursive: true, mode: 0o700 });
      mkdirSync(paths.consumerRoot, { recursive: true, mode: 0o700 });
      runProduce(exchange, paths);
      runRestore(exchange, paths);
      artifactFiles.push(paths.artifact);
      evidence[exchange.key] = { producer: readJson(paths.producerEvidence), consumer: readJson(paths.consumerEvidence) };
      assertDirection(exchange.name, evidence[exchange.key].producer, evidence[exchange.key].consumer, exchange.producerLanguage, exchange.consumerLanguage, exchange.encrypted, exchange.logical === true);
    }
    assertCondition(artifactFiles.every((file) => existsSync(file)), 'artifact envelope files were not produced');

    const report = {
      schemaVersion: 1,
      check: 'sqlite-tdba1-artifact-exchange',
      status: 'passed',
      directions: evidence,
    };
    mkdirSync(path.dirname(options.out), { recursive: true, mode: 0o700 });
    writeFileSync(options.out, `${JSON.stringify(report, null, 2)}\n`, { mode: 0o600 });
    console.log(`sqlite tdba1 artifact exchange passed: database-image and QUERY logical-export typescript↔go; report=${options.out}`);
    if (options.keep) console.log(`retained exchange workspaces: ${work}`);
  } finally {
    if (!options.keep) rmSync(work, { recursive: true, force: true });
  }
} catch (error) {
  console.error(`verify-sqlite-artifact-exchange: ${error instanceof Error ? error.stack ?? error.message : String(error)}`);
  process.exit(1);
}
