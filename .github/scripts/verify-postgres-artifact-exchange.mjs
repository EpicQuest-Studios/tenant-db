#!/usr/bin/env node
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { decodeTdba1Envelope, deserializeTdba1Header, parseCanonicalJsonBytes, validateTdbtar1Archive } from '../../typescript/dist/core/index.js';
import { DeterministicKeyProvider } from '../../typescript/dist/transfer/key-provider.js';

const repoRoot = fileURLToPath(new URL('../..', import.meta.url));
const tsHelper = path.join(repoRoot, '.github', 'scripts', 'postgres-artifact-exchange-ts.mjs');
const defaultOut = path.join(tmpdir(), 'postgres-tdba1-artifact-exchange-report.json');
const encryptionKeyId = 'artifact-exchange-key';
const expectedProof = 'cross,"language\n-row|<null>|NULL|-9223372036854775808|9223372036854775807|1.5|4|000102ff';
const expectedSchemaRows = ['alpha|draft|000102ff', 'beta|published|fffefdfc'];
const expectedSchemaEnumLabels = ['draft', 'published'];
const expectedSchemaFunctionConfig = 'search_path=public';
const expectedPortableSchemaDependencyKeys = ['function:schema_exchange_answer', 'type:schema_exchange_status', 'type:schema_exchange_subject'].sort();

function usage() { return 'usage: verify-postgres-artifact-exchange.mjs [--out report.json] [--keep]'; }
function parseArgs(argv) {
  const options = { out: defaultOut, keep: false };
  for (let index = 0; index < argv.length; index += 1) {
    if (argv[index] === '--keep') options.keep = true;
    else if (argv[index] === '--out' && index + 1 < argv.length) options.out = path.resolve(argv[++index]);
    else throw new Error(usage());
  }
  return options;
}
function spawnResult(command, args, cwd = repoRoot) {
  const result = spawnSync(command, args, { cwd, encoding: 'utf8', env: process.env, maxBuffer: 16 * 1024 * 1024 });
  if (result.error) throw result.error;
  return result;
}
function run(command, args, cwd = repoRoot) {
  const result = spawnResult(command, args, cwd);
  if (result.status !== 0) throw new Error(`${command} ${args.join(' ')} exited ${result.status}\nstdout:\n${result.stdout}\nstderr:\n${result.stderr}`);
  return result;
}
function runExpectFailure(command, args, cwd = repoRoot) {
  const result = spawnResult(command, args, cwd);
  assertCondition(result.status !== 0, `${command} ${args.join(' ')} unexpectedly accepted a tampered artifact`);
  return result;
}
function readJson(file) { return JSON.parse(readFileSync(file, 'utf8')); }
function assertCondition(condition, message) { if (!condition) throw new Error(message); }
function sha256(bytes) { return createHash('sha256').update(bytes).digest('hex'); }

function portableDependencyKeys(dependencies, name) {
  return dependencies.dependencies.map((entry, index) => {
    assertCondition(typeof entry?.kind === 'string' && entry.kind.length !== 0, `${name}: portable dependency ${index} lacks a kind`);
    assertCondition(typeof entry?.name === 'string' && entry.name.length !== 0, `${name}: portable dependency ${index} lacks a name`);
    return `${entry.kind}:${entry.name}`;
  }).sort();
}

function assertPortableDependencySetEquality(reference, actual) {
  const referenceSet = new Set(reference.keys);
  const actualSet = new Set(actual.keys);
  const missing = [...referenceSet].filter((key) => !actualSet.has(key));
  const unexpected = [...actualSet].filter((key) => !referenceSet.has(key));
  assertCondition(missing.length === 0 && unexpected.length === 0, `${actual.name}: portable dependency set mismatch against ${reference.name}; missing ${JSON.stringify(missing)}; unexpected ${JSON.stringify(unexpected)}`);
}

async function decodeArtifact(file) {
  const bytes = new Uint8Array(readFileSync(file));
  if (bytes.length < 10) throw new Error(`${file}: artifact is too short`);
  const headerLength = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint32(6, false);
  const header = deserializeTdba1Header(parseCanonicalJsonBytes(bytes.slice(10, 10 + headerLength)));
  let encryptionMaterial;
  if (header.encryption !== undefined) {
    const provider = new DeterministicKeyProvider();
    const wrapped = new Uint8Array(Buffer.from(header.encryption.wrappedDataKey, 'base64url'));
    const dataKey = await provider.unwrapDataKey(header.encryption.keyId, wrapped);
    const nonce = new Uint8Array(Buffer.from(header.encryption.nonce, 'base64url'));
    encryptionMaterial = { dataKey, nonce };
  }
  return decodeTdba1Envelope(bytes, encryptionMaterial === undefined ? {} : { encryptionMaterial });
}

async function assertPortableBundle(file, producer, name) {
  const decoded = await decodeArtifact(file);
  assertCondition(decoded.header.artifactId === producer.artifactId, `${name}: decoded artifact id mismatch`);
  const validation = validateTdbtar1Archive(decoded.payload);
  const entries = new Map(validation.entries.map((entry) => [entry.name, entry]));
  const manifestEntry = entries.get('manifest.json');
  assertCondition(manifestEntry !== undefined, `${name}: tdbtar1 payload lacks manifest.json`);
  const manifestBytes = decoded.payload.slice(manifestEntry.dataOffset, manifestEntry.dataOffset + manifestEntry.byteLength);
  const embedded = parseCanonicalJsonBytes(manifestBytes);
  assertCondition(embedded.format === 'postgres-copy-bundle/v1', `${name}: embedded format ${embedded.format}`);
  assertCondition(embedded.formatVersion === 1, `${name}: embedded formatVersion mismatch`);
  assertCondition(embedded.artifactId === producer.artifactId, `${name}: embedded artifact id mismatch`);
  assertCondition(embedded.artifactKind === 'postgres-copy-bundle', `${name}: embedded artifact kind mismatch`);
  assertCondition(embedded.tenantKey === producer.tenantKey, `${name}: embedded tenant key mismatch`);
  assertCondition(embedded.isolation === 'postgres-query', `${name}: embedded isolation mismatch`);
  assertCondition(typeof embedded.inventoryVersion === 'string' && embedded.inventoryVersion.length !== 0, `${name}: embedded inventoryVersion missing`);
  assertCondition(typeof embedded.snapshotId === 'string' && embedded.snapshotId.length !== 0, `${name}: embedded snapshotId missing`);
  assertCondition(embedded.csv?.format === 'postgres-copy-csv' && embedded.csv.header === true && embedded.csv.null === '\\N' && embedded.csv.quote === 'all', `${name}: embedded CSV profile mismatch`);
  assertCondition(Array.isArray(embedded.tables) && embedded.tables.length === 1, `${name}: embedded table list mismatch`);
  assertCondition(validation.entries.length === embedded.tables.length + 1, `${name}: tdbtar member count ${validation.entries.length}`);
  for (const [index, table] of embedded.tables.entries()) {
    const member = `tables/${String(index + 1).padStart(6, '0')}.csv`;
    assertCondition(table.member === member, `${name}: table member ${table.member}, want ${member}`);
    assertCondition(table.schema === 'public' && table.table === 'artifact_exchange_items', `${name}: embedded table identity mismatch`);
    assertCondition(Array.isArray(table.columns) && table.columns.length === 9, `${name}: embedded columns mismatch`);
    assertCondition(table.tenantKeyColumn === 'tenant_id', `${name}: tenant key column mismatch`);
    const info = entries.get(member);
    assertCondition(info !== undefined, `${name}: member ${member} absent`);
    const data = decoded.payload.slice(info.dataOffset, info.dataOffset + info.byteLength);
    assertCondition(Number(table.byteLength) === data.length, `${name}: member byteLength mismatch`);
    assertCondition(table.sha256 === sha256(data), `${name}: member sha256 mismatch`);
  }
}


async function assertPortableSchemaArtifact(file, producer, name) {
  const decoded = await decodeArtifact(file);
  assertCondition(decoded.header.artifactId === producer.artifactId, `${name}: decoded schema artifact id mismatch`);
  assertCondition(decoded.header.artifactKind === 'postgres-schema-dump', `${name}: schema artifact kind mismatch`);
  assertCondition(decoded.header.purpose === 'archive', `${name}: schema artifact purpose mismatch`);
  assertCondition(decoded.header.isolation === 'postgres-schema', `${name}: schema artifact isolation mismatch`);
  assertCondition(decoded.header.schemaName === producer.schemaName, `${name}: schema artifact schemaName mismatch`);
  assertCondition(decoded.header.tenantKey === producer.tenantKey, `${name}: schema artifact tenant key mismatch`);
  assertCondition(Array.isArray(decoded.header.sharedDependencyManifest), `${name}: schema envelope lacks sharedDependencyManifest`);
  const validation = validateTdbtar1Archive(decoded.payload);
  assertCondition(validation.entries.length === 2, `${name}: schema artifact member count ${validation.entries.length}`);
  const entries = new Map(validation.entries.map((entry) => [entry.name, entry]));
  const dumpEntry = entries.get('schema.dump');
  const dependencyEntry = entries.get('shared-dependencies.json');
  assertCondition(dumpEntry !== undefined && dependencyEntry !== undefined, `${name}: schema artifact does not contain exactly schema.dump and shared-dependencies.json`);
  const dump = decoded.payload.slice(dumpEntry.dataOffset, dumpEntry.dataOffset + dumpEntry.byteLength);
  assertCondition(Buffer.from(dump.slice(0, 5)).toString('latin1') === 'PGDMP', `${name}: schema.dump is not PostgreSQL custom format`);
  const depBytes = decoded.payload.slice(dependencyEntry.dataOffset, dependencyEntry.dataOffset + dependencyEntry.byteLength);
  const dependencies = JSON.parse(new TextDecoder().decode(depBytes));
  assertCondition(dependencies.format === 'postgres-shared-dependencies/v1', `${name}: shared dependency format mismatch`);
  assertCondition(dependencies.schemaName === producer.schemaName, `${name}: shared dependency schemaName mismatch`);
  assertCondition(Array.isArray(dependencies.dependencies), `${name}: shared dependencies are not an array`);
  const tableEvidence = Array.isArray(dependencies.tables) ? dependencies.tables.find((entry) => entry.table === 'schema_exchange_items') : undefined;
  assertCondition(tableEvidence !== undefined && Number(tableEvidence.rowCount ?? tableEvidence.artifactRowCount ?? 0) > 0, `${name}: schema artifact lacks non-empty table row evidence`);
  const enumEvidence = Array.isArray(dependencies.types) ? dependencies.types.find((entry) => entry.name === 'schema_exchange_status') : undefined;
  assertCondition(Array.isArray(enumEvidence?.enumLabels) && JSON.stringify(enumEvidence.enumLabels) === JSON.stringify(expectedSchemaEnumLabels), `${name}: schema artifact lacks camelCase enumLabels evidence`);
  assertCondition(enumEvidence?.enum_labels === undefined, `${name}: schema artifact uses forbidden snake_case enum_labels`);
  const domainEvidence = Array.isArray(dependencies.types) ? dependencies.types.find((entry) => entry.name === 'schema_exchange_subject' && entry.kind === 'd') : undefined;
  assertCondition(domainEvidence !== undefined, `${name}: schema artifact lacks schema-local domain evidence`);
  const functionEvidence = Array.isArray(dependencies.functions) ? dependencies.functions.find((entry) => entry.name === 'schema_exchange_answer') : undefined;
  assertCondition(functionEvidence !== undefined, `${name}: schema artifact lacks schema-local function evidence`);
  assertCondition(Array.isArray(functionEvidence?.config) && functionEvidence.config.includes(expectedSchemaFunctionConfig), `${name}: schema function config evidence ${JSON.stringify(functionEvidence?.config)}`);
  assertCondition(functionEvidence?.configuration === undefined, `${name}: schema artifact uses non-portable function configuration key`);
  const allPortableKeys = portableDependencyKeys(dependencies, name);
  const tenantPortableKeys = dependencies.dependencies.filter((entry) => entry?.ownership === 'tenant').map((entry) => `${entry.kind}:${entry.name}`).sort();
  assertPortableDependencySetEquality({ name: 'expected schema fixture portable dependencies', keys: expectedPortableSchemaDependencyKeys }, { name: `${name} tenant portable dependencies`, keys: tenantPortableKeys });
  const portableKinds = new Map(dependencies.dependencies.filter((entry) => entry?.ownership === 'tenant').map((entry) => [`${entry.kind}:${entry.name}`, entry]));
  assertCondition(portableKinds.has('type:schema_exchange_status'), `${name}: portable dependency manifest lacks schema-local enum`);
  assertCondition(portableKinds.has('type:schema_exchange_subject'), `${name}: portable dependency manifest lacks schema-local domain`);
  assertCondition(portableKinds.has('function:schema_exchange_answer'), `${name}: portable dependency manifest lacks schema-local function`);
  return allPortableKeys;
}

function assertSchemaProducer(producer, language, name, encrypted) {
  assertCondition(producer.schemaVersion === 1, `${name}: producer schemaVersion mismatch`);
  assertCondition(producer.language === language, `${name}: producer language ${producer.language}`);
  assertCondition(producer.mode === 'produce', `${name}: producer mode ${producer.mode}`);
  assertCondition(/^t_[0-9a-f]{32}$/.test(producer.schemaName ?? ''), `${name}: producer schemaName mismatch`);
  assertCondition(producer.manifest?.envelope === 'tdba1', `${name}: schema manifest envelope mismatch`);
  assertCondition(producer.manifest?.artifactKind === 'postgres-schema-dump', `${name}: schema manifest artifact kind mismatch`);
  assertCondition(producer.manifest?.purpose === 'archive', `${name}: schema manifest purpose mismatch`);
  assertCondition(producer.manifest?.schemaName === producer.schemaName, `${name}: schema manifest schemaName mismatch`);
  assertCondition(producer.manifest?.artifactId === producer.artifactId, `${name}: schema manifest artifact id mismatch`);
  if (encrypted) {
    const encryption = producer.manifest?.encryption;
    assertCondition(encryption?.algorithm === 'AES-256-GCM', `${name}: schema encryption algorithm mismatch`);
    assertCondition(encryption?.keyId === encryptionKeyId, `${name}: schema encryption key id mismatch`);
    assertCondition(encryption?.aadProfile === 'tdba1-v1', `${name}: schema encryption aad profile mismatch`);
    assertCondition(Buffer.from(encryption?.wrappedDataKey ?? '', 'base64url').subarray(0, 5).toString('utf8') === 'TDKW1', `${name}: schema wrapped key is not TDKW1`);
    assertCondition(producer.manifest?.payloadSha256 === undefined, `${name}: encrypted schema manifest has cleartext payloadSha256`);
  } else {
    assertCondition(producer.manifest?.encryption === undefined, `${name}: unencrypted schema manifest has encryption`);
    assertCondition(/^[0-9a-f]{64}$/.test(producer.manifest?.payloadSha256 ?? ''), `${name}: unencrypted schema manifest lacks payloadSha256`);
  }
  assertCondition(Array.isArray(producer.manifest?.sharedDependencyManifest), `${name}: schema producer manifest lacks dependency manifest`);
  assertCondition(/^[0-9a-f]{64}$/.test(producer.manifestSha256 ?? ''), `${name}: schema manifestSha256 is not hex sha256`);
}

async function assertSchemaDirection(name, paths, producerLanguage, consumerLanguage, encrypted) {
  const producer = readJson(paths.producerEvidence);
  const consumer = readJson(paths.consumerEvidence);
  assertSchemaProducer(producer, producerLanguage, name, encrypted);
  assertCondition(consumer.schemaVersion === 1, `${name}: consumer schemaVersion mismatch`);
  assertCondition(consumer.language === consumerLanguage, `${name}: consumer language ${consumer.language}`);
  assertCondition(consumer.mode === 'restore', `${name}: consumer mode ${consumer.mode}`);
  assertCondition(consumer.producerLanguage === producerLanguage, `${name}: consumer producer language mismatch`);
  assertCondition(consumer.artifactId === producer.artifactId, `${name}: consumer artifact id mismatch`);
  assertCondition(consumer.operation === 'completed', `${name}: schema restore operation ${consumer.operation}`);
  assertCondition(consumer.schemaName === producer.schemaName, `${name}: consumer schemaName mismatch`);
  assertCondition(consumer.tablesRestored === 1 || consumer.tablesRestored === '1', `${name}: tablesRestored ${consumer.tablesRestored}`);
  assertCondition(consumer.schemaRestored === true, `${name}: schemaRestored ${consumer.schemaRestored}`);
  assertCondition(consumer.rowsRestored === 2 || consumer.rowsRestored === '2', `${name}: schema rowsRestored ${consumer.rowsRestored}`);
  assertCondition(Array.isArray(consumer.rows) && JSON.stringify(consumer.rows) === JSON.stringify(expectedSchemaRows), `${name}: schema rows ${JSON.stringify(consumer.rows)}`);
  assertCondition(Array.isArray(consumer.enumLabels) && JSON.stringify(consumer.enumLabels) === JSON.stringify(expectedSchemaEnumLabels), `${name}: schema enumLabels ${JSON.stringify(consumer.enumLabels)}`);
  assertCondition(consumer.functionResult === 42 || consumer.functionResult === '42', `${name}: schema functionResult ${consumer.functionResult}`);
  assertCondition(consumer.functionConfig === expectedSchemaFunctionConfig, `${name}: schema functionConfig ${consumer.functionConfig}`);
  assertCondition(consumer.subjectUsesDomain === true, `${name}: restored subject column does not use schema-local domain`);
  assertCondition(consumer.domainConstraintEnforced === true, `${name}: restored schema-local domain constraint is not enforced`);
  const portableKeys = await assertPortableSchemaArtifact(paths.artifact, producer, name);
  return { outcome: { name, artifactKind: 'postgres-schema-dump', producerLanguage, consumerLanguage, encrypted, artifactId: producer.artifactId, tablesRestored: 1, rowsRestored: 2, enumLabels: expectedSchemaEnumLabels, functionResult: 42, functionConfig: expectedSchemaFunctionConfig, domainConstraintEnforced: true, portableSchemaArtifact: true }, portableDependencyKeys: portableKeys };
}

function assertProducer(producer, language, name, encrypted) {
  assertCondition(producer.schemaVersion === 1, `${name}: producer schemaVersion mismatch`);
  assertCondition(producer.language === language, `${name}: producer language ${producer.language}`);
  assertCondition(producer.mode === 'produce', `${name}: producer mode ${producer.mode}`);
  assertCondition(producer.manifest?.envelope === 'tdba1', `${name}: manifest envelope mismatch`);
  assertCondition(producer.manifest?.formatVersion === 1 || producer.manifest?.formatVersion === '1', `${name}: manifest formatVersion mismatch`);
  assertCondition(producer.manifest?.artifactKind === 'postgres-copy-bundle', `${name}: artifact kind mismatch`);
  assertCondition(producer.manifest?.purpose === 'export', `${name}: artifact purpose mismatch`);
  assertCondition(producer.manifest?.compression === 'none', `${name}: compression mismatch`);
  assertCondition(producer.manifest?.artifactId === producer.artifactId, `${name}: manifest artifact id mismatch`);
  assertCondition(/^[0-9a-f]{64}$/.test(producer.manifestSha256 ?? ''), `${name}: manifestSha256 is not hex sha256`);
  if (encrypted) {
    const encryption = producer.manifest?.encryption;
    assertCondition(encryption?.algorithm === 'AES-256-GCM', `${name}: encryption algorithm mismatch`);
    assertCondition(encryption?.keyId === encryptionKeyId, `${name}: encryption key id mismatch`);
    assertCondition(encryption?.aadProfile === 'tdba1-v1', `${name}: encryption aad profile mismatch`);
    assertCondition(Buffer.from(encryption?.wrappedDataKey ?? '', 'base64url').subarray(0, 5).toString('utf8') === 'TDKW1', `${name}: wrapped key is not TDKW1`);
    assertCondition(producer.manifest?.payloadSha256 === undefined, `${name}: encrypted manifest has cleartext payloadSha256`);
  } else {
    assertCondition(producer.manifest?.encryption === undefined, `${name}: unencrypted manifest has encryption`);
    assertCondition(/^[0-9a-f]{64}$/.test(producer.manifest?.payloadSha256 ?? ''), `${name}: unencrypted manifest lacks payloadSha256`);
  }
}

async function assertDirection(name, paths, producerLanguage, consumerLanguage, encrypted) {
  const producer = readJson(paths.producerEvidence);
  const consumer = readJson(paths.consumerEvidence);
  assertProducer(producer, producerLanguage, name, encrypted);
  assertCondition(consumer.schemaVersion === 1, `${name}: consumer schemaVersion mismatch`);
  assertCondition(consumer.language === consumerLanguage, `${name}: consumer language ${consumer.language}`);
  assertCondition(consumer.mode === 'restore', `${name}: consumer mode ${consumer.mode}`);
  assertCondition(consumer.producerLanguage === producerLanguage, `${name}: consumer producer language mismatch`);
  assertCondition(consumer.artifactId === producer.artifactId, `${name}: consumer artifact id mismatch`);
  assertCondition(consumer.operation === 'completed', `${name}: restore operation ${consumer.operation}`);
  assertCondition(consumer.tenantState === 'active', `${name}: tenant state ${consumer.tenantState}`);
  assertCondition(consumer.rowsRestored === '1' || consumer.rowsRestored === 1, `${name}: rowsRestored ${consumer.rowsRestored}`);
  assertCondition(Array.isArray(consumer.rows) && consumer.rows.length === 1 && consumer.rows[0] === expectedProof, `${name}: restored rows ${JSON.stringify(consumer.rows)}`);
  await assertPortableBundle(paths.artifact, producer, name);
  return { name, producerLanguage, consumerLanguage, encrypted, artifactId: producer.artifactId, rowsRestored: '1', portableBundle: true };
}

function produceArgs(exchange, paths) {
  return ['produce', '--database-url', process.env.TENANTDB_PG_URL, '--tenant-id', exchange.producerTenant, '--artifact-kind', exchange.artifactKind ?? 'query', '--artifact-out', paths.artifact, '--out', paths.producerEvidence, '--encrypted', String(exchange.encrypted), '--key-id', encryptionKeyId];
}
function restoreArgs(exchange, paths) {
  return ['restore', '--database-url', process.env.TENANTDB_PG_URL, '--tenant-id', exchange.producerTenant, '--artifact-kind', exchange.artifactKind ?? 'query', '--artifact', paths.artifact, '--producer-evidence', paths.producerEvidence, '--out', paths.consumerEvidence, '--encrypted', String(exchange.encrypted), '--key-id', encryptionKeyId];
}
function goArgs(args) {
  const converted = [];
  for (let index = 0; index < args.length; index += 1) {
    if (args[index] === '--encrypted' && index + 1 < args.length) {
      converted.push(`--encrypted=${args[++index]}`);
    } else {
      converted.push(args[index]);
    }
  }
  return converted;
}
function runGo(goBin, args, cwd) {
  run(goBin, goArgs(args), cwd);
}

async function main() {
  const options = parseArgs(process.argv.slice(2));
  if (!process.env.TENANTDB_PG_URL) throw new Error('TENANTDB_PG_URL is required');
  if (!existsSync(path.join(repoRoot, 'typescript', 'dist', 'postgres', 'artifacts.js'))) throw new Error('typescript/dist is missing; run npm run build in typescript first');
  const work = mkdtempSync(path.join(tmpdir(), 'postgres-artifact-exchange-'));
  let cleanupError;
  try {
    const goBin = path.join(work, 'postgresartifactexchange');
    run('go', ['build', '-o', goBin, './tck/cmd/postgresartifactexchange'], path.join(repoRoot, 'go'));
    const stamp = `${Date.now()}-${process.pid}`;
    const directions = [
      { name: 'typescript-to-go-plain', producerLanguage: 'typescript', consumerLanguage: 'go', encrypted: false, producerTenant: `pgx-ts-plain-${stamp}` },
      { name: 'go-to-typescript-plain', producerLanguage: 'go', consumerLanguage: 'typescript', encrypted: false, producerTenant: `pgx-go-plain-${stamp}` },
      { name: 'typescript-to-go-encrypted', producerLanguage: 'typescript', consumerLanguage: 'go', encrypted: true, producerTenant: `pgx-ts-enc-${stamp}` },
      { name: 'go-to-typescript-encrypted', producerLanguage: 'go', consumerLanguage: 'typescript', encrypted: true, producerTenant: `pgx-go-enc-${stamp}` },
    ];
    const outcomes = [];
    for (const exchange of directions) {
      const dir = path.join(work, exchange.name);
      mkdirSync(dir, { recursive: true, mode: 0o700 });
      const paths = { artifact: path.join(dir, 'artifact.tdba'), producerEvidence: path.join(dir, 'producer.json'), consumerEvidence: path.join(dir, 'consumer.json') };
      if (exchange.producerLanguage === 'typescript') run(process.execPath, [tsHelper, ...produceArgs(exchange, paths)], repoRoot);
      else runGo(goBin, produceArgs(exchange, paths), path.join(repoRoot, 'go'));
      if (exchange.consumerLanguage === 'typescript') run(process.execPath, [tsHelper, ...restoreArgs(exchange, paths)], repoRoot);
      else runGo(goBin, restoreArgs(exchange, paths), path.join(repoRoot, 'go'));
      outcomes.push(await assertDirection(exchange.name, paths, exchange.producerLanguage, exchange.consumerLanguage, exchange.encrypted));
    }
    const schemaDirections = [
      { name: 'schema-typescript-to-go-plain', artifactKind: 'schema', producerLanguage: 'typescript', consumerLanguage: 'go', encrypted: false, producerTenant: `pgs-ts-plain-${stamp}` },
      { name: 'schema-go-to-typescript-plain', artifactKind: 'schema', producerLanguage: 'go', consumerLanguage: 'typescript', encrypted: false, producerTenant: `pgs-go-plain-${stamp}` },
      { name: 'schema-typescript-to-go-encrypted', artifactKind: 'schema', producerLanguage: 'typescript', consumerLanguage: 'go', encrypted: true, producerTenant: `pgs-ts-enc-${stamp}` },
      { name: 'schema-go-to-typescript-encrypted', artifactKind: 'schema', producerLanguage: 'go', consumerLanguage: 'typescript', encrypted: true, producerTenant: `pgs-go-enc-${stamp}` },
    ];
    const schemaDependencySets = new Map();
    for (const exchange of schemaDirections) {
      const dir = path.join(work, exchange.name);
      mkdirSync(dir, { recursive: true, mode: 0o700 });
      const paths = { artifact: path.join(dir, 'artifact.tdba'), producerEvidence: path.join(dir, 'producer.json'), consumerEvidence: path.join(dir, 'consumer.json') };
      if (exchange.producerLanguage === 'typescript') run(process.execPath, [tsHelper, ...produceArgs(exchange, paths)], repoRoot);
      else runGo(goBin, produceArgs(exchange, paths), path.join(repoRoot, 'go'));
      const tamperedArtifact = path.join(dir, 'artifact-tampered.tdba');
      const originalBytes = Buffer.from(readFileSync(paths.artifact));
      originalBytes[originalBytes.length - 1] ^= 0x01;
      writeFileSync(tamperedArtifact, originalBytes, { mode: 0o600 });
      const tamperedPaths = { ...paths, artifact: tamperedArtifact, consumerEvidence: path.join(dir, 'tampered-consumer.json') };
      const tamperedArgs = restoreArgs(exchange, tamperedPaths);
      if (exchange.consumerLanguage === 'typescript') runExpectFailure(process.execPath, [tsHelper, ...tamperedArgs], repoRoot);
      else {
        const converted = goArgs(tamperedArgs);
        runExpectFailure(goBin, converted, path.join(repoRoot, 'go'));
      }
      if (exchange.consumerLanguage === 'typescript') run(process.execPath, [tsHelper, ...restoreArgs(exchange, paths)], repoRoot);
      else runGo(goBin, restoreArgs(exchange, paths), path.join(repoRoot, 'go'));
      const result = await assertSchemaDirection(exchange.name, paths, exchange.producerLanguage, exchange.consumerLanguage, exchange.encrypted);
      const currentDependencies = { name: exchange.name, keys: result.portableDependencyKeys };
      const priorDependencies = schemaDependencySets.get(exchange.producerLanguage);
      if (priorDependencies === undefined) schemaDependencySets.set(exchange.producerLanguage, currentDependencies);
      else assertPortableDependencySetEquality(priorDependencies, currentDependencies);
      outcomes.push(result.outcome);
    }
    const typescriptDependencies = schemaDependencySets.get('typescript');
    const goDependencies = schemaDependencySets.get('go');
    assertCondition(typescriptDependencies !== undefined && goDependencies !== undefined, 'schema exchange did not produce both TypeScript and Go portable dependency sets');
    assertPortableDependencySetEquality({ name: 'typescript schema producer', keys: typescriptDependencies.keys }, { name: 'go schema producer', keys: goDependencies.keys });
    const report = { schemaVersion: 1, status: 'pass', queryArtifactKind: 'postgres-copy-bundle', schemaArtifactKind: 'postgres-schema-dump', directions: outcomes };
    mkdirSync(path.dirname(options.out), { recursive: true, mode: 0o700 });
    writeFileSync(options.out, `${JSON.stringify(report, null, 2)}\n`, { mode: 0o600 });
    console.log(`postgres artifact exchange pass: 4/4 query directions, 4/4 schema directions with tamper refusal`);
  } finally {
    try {
      const cleanupResult = run(process.execPath, [tsHelper, 'cleanup', '--database-url', process.env.TENANTDB_PG_URL], repoRoot);
      const cleanupEvidence = JSON.parse(cleanupResult.stdout);
      assertCondition(cleanupEvidence.operation === 'completed', `cleanup operation ${cleanupEvidence.operation}`);
      assertCondition((cleanupEvidence.schemaArtifactsCleaned ?? 0) >= 2, `schema artifact cleanup count ${cleanupEvidence.schemaArtifactsCleaned}`);
    } catch (error) {
      cleanupError = error;
      console.error(`postgres artifact exchange cleanup failed: ${error instanceof Error ? error.message : String(error)}`);
    }
    if (!options.keep) rmSync(work, { recursive: true, force: true });
    else console.log(`kept exchange workspace ${work}`);
  }
  if (cleanupError !== undefined) throw cleanupError;
}

main().catch((error) => { console.error(error instanceof Error ? error.stack ?? error.message : String(error)); process.exit(1); });
