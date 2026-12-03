#!/usr/bin/env node
import { copyFileSync, mkdirSync, readFileSync, realpathSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { createStandaloneSqliteRuntime } from '../../typescript/dist/controlplane/index.js';
import { artifactRecordCodec, canonicalJson, createUuidV7, epochMillisecondsToTimestamp, parseVirtualShardId, sqliteQueryDatabaseId, tenantArtifactManifestCodec } from '../../typescript/dist/core/index.js';
import { canonicalDatabaseFileSet, prepareCanonicalFileSet } from '../../typescript/dist/sqlite/index.js';
import { DeterministicKeyProvider } from '../../typescript/dist/transfer/key-provider.js';

const schemaSQL = 'CREATE TABLE exchange_items(id INTEGER PRIMARY KEY, v TEXT);';
const rowValue = 'cross-language-row';
const logicalParentSchemaSQL = 'CREATE TABLE logical_parents(tenant_key TEXT NOT NULL, id INTEGER PRIMARY KEY, note TEXT);';
const logicalChildSchemaSQL = 'CREATE TABLE logical_children(tenant_key TEXT NOT NULL, id INTEGER PRIMARY KEY, parent_id INTEGER NOT NULL REFERENCES logical_parents(id), nullable TEXT, empty_text TEXT NOT NULL, null_literal TEXT NOT NULL, int64_min INTEGER NOT NULL, int64_max INTEGER NOT NULL, real_value REAL NOT NULL, blob_empty BLOB NOT NULL, blob_value BLOB NOT NULL);';
const logicalInventory = { inventoryVersion: 'logical-exchange-v1', tables: [
  { table: 'logical_parents', tenantKeyColumn: 'tenant_key', ownership: 'tenant', includeInTenantExport: true, exportOrder: 1, eraseOrder: 1, foreignKeys: [] },
  { table: 'logical_children', tenantKeyColumn: 'tenant_key', ownership: 'tenant', includeInTenantExport: true, exportOrder: 2, eraseOrder: 2, foreignKeys: [{ table: 'logical_parents', from: 'parent_id', to: 'id' }] },
] };

function usage() {
  return 'usage: sqlite-artifact-exchange-ts.mjs produce|restore --root DIR --tenant-id ID [--artifact-out FILE | --artifact FILE --producer-evidence FILE] [--out FILE]';
}

function parseArgs(argv) {
  const [mode, ...rest] = argv;
  if (mode !== 'produce' && mode !== 'restore') throw new Error(usage());
  const options = { mode, out: '' };
  for (let index = 0; index < rest.length; index += 1) {
    const key = rest[index];
    if (!key.startsWith('--') || index + 1 >= rest.length) throw new Error(usage());
    const value = rest[index + 1];
    index += 1;
    options[key.slice(2).replace(/-([a-z])/g, (_, letter) => letter.toUpperCase())] = value;
  }
  if (!options.root || !options.tenantId) throw new Error('--root and --tenant-id are required');
  if (mode === 'produce' && !options.artifactOut) throw new Error('--artifact-out is required in produce mode');
  if (mode === 'restore' && (!options.artifact || !options.producerEvidence)) throw new Error('--artifact and --producer-evidence are required in restore mode');
  return options;
}

function encryptionEnabled(options) {
  return options.encrypted === 'true' || options.encrypted === true;
}

function logicalEnabled(options) {
  return options.logical === 'true' || options.logical === true;
}

async function seedLogicalQueryTenant(standalone, tenantId) {
  const runtime = standalone.runtime;
  await runtime.start();
  const databaseId = sqliteQueryDatabaseId(0);
  const shardId = parseVirtualShardId(0);
  const paths = canonicalDatabaseFileSet(runtime.options.storageRoot, databaseId, shardId);
  prepareCanonicalFileSet(paths, runtime.options.storageRoot);
  const schemaUnitId = `sqlite-shard/${databaseId}`;
  const generation = await runtime.openHandle(databaseId, paths, shardId, {
    initializeMetadata: {
      namespaceId: 'default',
      expectation: { databaseId, shardId, isolation: 'sqlite-query', physicalShardIndex: 0 },
      schemaUnitId, targetSchemaVersion: 1n, minimumToleratedSchemaVersion: 0n, createdAtUnixMs: BigInt(Date.now()),
    },
  });
  const tenantKey = createUuidV7();
  const now = epochMillisecondsToTimestamp(Date.now());
  await standalone.tenantDirectory.createTenant({
    tenantId, tenantKey, isolation: 'sqlite-query', state: 'active', shardId, physicalShardIndex: 0,
    schemaUnitId, lifecycleGeneration: 1n, createdAt: now, updatedAt: now, recordVersion: 1n,
  }, `artifact-exchange-query-${tenantId}`);
  const execute = (sql, params = []) => runtime.backend.invoke({ kind: 'execute', databaseId, generation, sql, params });
  await execute(logicalParentSchemaSQL);
  await execute(logicalChildSchemaSQL);
  await execute('INSERT INTO logical_parents(tenant_key,id,note) VALUES(?,?,?)', [tenantKey, 1n, 'logical-parent']);
  await execute('INSERT INTO logical_children(tenant_key,id,parent_id,nullable,empty_text,null_literal,int64_min,int64_max,real_value,blob_empty,blob_value) VALUES(?,?,?,?,?,?,?,?,?,?,?)', [tenantKey, 1n, 1n, null, '', 'NULL', -(1n << 63n), (1n << 63n) - 1n, 1.5, new Uint8Array(), new Uint8Array([0, 1, 2, 255])]);
  await execute('INSERT INTO logical_parents(tenant_key,id,note) VALUES(?,?,?)', ['tenant-other', 99n, 'other-tenant']);
}

function encryptionKeyId(options) {
  return options.keyId ?? 'artifact-exchange-key';
}

function openRuntime(root, encrypted) {
  return createStandaloneSqliteRuntime({
    storageRoot: root,
    instanceId: 'artifact-exchange',
    executionMode: 'direct',
    ...(encrypted ? { keyProvider: new DeterministicKeyProvider() } : {}),
  });
}

function emitEvidence(out, evidence) {
  const encoded = `${JSON.stringify(evidence, null, 2)}\n`;
  if (out === '') {
    process.stdout.write(encoded);
    return;
  }
  mkdirSync(path.dirname(out), { recursive: true, mode: 0o700 });
  writeFileSync(out, encoded, { mode: 0o600 });
}

function lifecycle(standalone) {
  const service = standalone.runtime.lifecycle;
  if (service === undefined) throw new Error('sqlite lifecycle service is unavailable');
  return service;
}

async function produce(options) {
  const encrypted = encryptionEnabled(options);
  const standalone = openRuntime(options.root, encrypted);
  try {
    const logical = logicalEnabled(options);
    if (logical) {
      await seedLogicalQueryTenant(standalone, options.tenantId);
    } else {
      await standalone.runtime.provisionTenant({
        tenantId: options.tenantId, actorRef: 'artifact-exchange', reason: 'cross-language tdba1 exchange',
        targetSchemaVersion: 1n, desiredSchemaSql: schemaSQL,
      }, `artifact-exchange-provision-${options.tenantId}`);
      await standalone.runtime.withTenant(options.tenantId, async (db) => {
        await db.execute('INSERT INTO exchange_items(id,v) VALUES(?,?)', [1n, rowValue]);
      });
    }
    const exported = await lifecycle(standalone).exportTenant(options.tenantId, {
      actorRef: 'artifact-exchange', reason: 'cross-language logical/database exchange',
      ...(logical ? { compression: 'none', inventory: logicalInventory } : {}),
      ...(encrypted ? { encryptionKeyId: encryptionKeyId(options) } : {}),
    }, `artifact-exchange-export-${options.tenantId}`);
    const artifact = exported.artifact;
    if (artifact === undefined) throw new Error('export did not catalog an artifact');
    const sourcePath = fileURLToPath(artifact.locator.uri);
    mkdirSync(path.dirname(options.artifactOut), { recursive: true, mode: 0o700 });
    copyFileSync(sourcePath, options.artifactOut);
    const { manifest } = await standalone.runtime.options.artifactTransport.getArtifact(artifact.locator);
    return {
      schemaVersion: 1,
      language: 'typescript',
      mode: 'produce',
      tenantId: options.tenantId,
      tenantKey: artifact.tenantKey,
      artifactId: artifact.artifactId,
      artifactFile: path.basename(options.artifactOut),
      rowValue,
      manifestSha256: artifact.manifestSha256,
      manifest: tenantArtifactManifestCodec.serialize(manifest),
      artifactRecord: artifactRecordCodec.serialize(artifact),
    };
  } finally {
    await standalone.runtime.close();
  }
}

async function restore(options) {
  const producer = JSON.parse(readFileSync(options.producerEvidence, 'utf8'));
  const manifest = tenantArtifactManifestCodec.deserialize(producer.manifest);
  const expectedKind = logicalEnabled(options) ? 'sqlite-logical-export' : 'sqlite-database-image';
  if (manifest.artifactId !== producer.artifactId || manifest.envelope !== 'tdba1' || manifest.artifactKind !== expectedKind) {
    throw new Error('producer evidence does not describe the expected sqlite exchange artifact');
  }
  const objects = path.join(realpathSync(options.root), 'artifacts', 'objects');
  mkdirSync(objects, { recursive: true, mode: 0o700 });
  const objectPath = path.join(objects, `${manifest.artifactId}.tdba`);
  copyFileSync(options.artifact, objectPath);
  const serializedManifest = tenantArtifactManifestCodec.serialize(manifest);
  writeFileSync(path.join(objects, `${manifest.artifactId}.manifest.json`), canonicalJson(serializedManifest), { mode: 0o600 });
  const locator = {
    kind: 'local-file',
    uri: pathToFileURL(objectPath).href,
    metadata: { storedByteLength: String(manifest.storedByteLength), storedSha256: manifest.storedSha256 },
  };
  const artifactRecordEvidence = { ...producer.artifactRecord, locator };
  delete artifactRecordEvidence.storedByteLength;
  delete artifactRecordEvidence.storedSha256;
  const artifactRecord = artifactRecordCodec.deserialize(artifactRecordEvidence);
  const encrypted = encryptionEnabled(options);
  const standalone = openRuntime(options.root, encrypted);
  try {
    await standalone.tenantDirectory.putArtifactRecord(artifactRecord);
    const restored = await lifecycle(standalone).restoreArtifact({
      kind: 'export-import', artifactId: manifest.artifactId, tenantId: options.tenantId,
      actorRef: 'artifact-exchange', reason: 'cross-language tdba1 import',
    }, `artifact-exchange-import-${options.tenantId}`);
    const rows = await standalone.runtime.withTenant(options.tenantId, async (db) => {
      if (manifest.artifactKind === 'sqlite-logical-export') {
        return (await db.query("SELECT printf('%s|%s|%s|%d|%d|%g|%d|%d', coalesce(nullable,'<null>'), empty_text, null_literal, int64_min, int64_max, real_value, length(blob_empty), length(blob_value)) AS proof FROM logical_children ORDER BY id")).map((row) => String(row.proof));
      }
      return (await db.query('SELECT v FROM exchange_items ORDER BY id')).map((row) => String(row.v));
    });
    return {
      schemaVersion: 1,
      language: 'typescript',
      mode: 'restore',
      producerLanguage: producer.language,
      tenantId: options.tenantId,
      tenantKey: restored.tenant.tenantKey,
      databaseId: restored.tenant.databaseId,
      artifactId: manifest.artifactId,
      operation: restored.operation.state,
      tenantState: restored.tenant.state,
      rows,
    };
  } finally {
    await standalone.runtime.close();
  }
}

try {
  const options = parseArgs(process.argv.slice(2));
  const evidence = options.mode === 'produce' ? await produce(options) : await restore(options);
  emitEvidence(options.out, evidence);
} catch (error) {
  console.error(`sqlite-artifact-exchange-ts: ${error instanceof Error ? error.stack ?? error.message : String(error)}`);
  process.exit(1);
}
