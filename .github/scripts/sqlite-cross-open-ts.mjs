#!/usr/bin/env node
import { mkdirSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { createStandaloneSqliteRuntime } from '../../typescript/dist/controlplane/index.js';
import { canonicalDatabaseFileSet } from '../../typescript/dist/sqlite/index.js';

const crossSchemaSQL = 'CREATE TABLE cross_items(id INTEGER, name TEXT NOT NULL, payload BLOB, PRIMARY KEY(id));';

function usage() {
  return 'usage: sqlite-cross-open-ts.mjs provision|verify --root DIR [--tenant-id ID | --tenant-key KEY] [--namespace crosslang] [--instance cross-instance] [--out FILE]';
}

function parseArgs(argv) {
  const [mode, ...rest] = argv;
  if (mode !== 'provision' && mode !== 'verify') throw new Error(usage());
  const options = { mode, namespace: 'crosslang', instance: 'cross-instance', out: '' };
  for (let index = 0; index < rest.length; index += 1) {
    const key = rest[index];
    if (!key.startsWith('--') || index + 1 >= rest.length) throw new Error(usage());
    const value = rest[index + 1];
    index += 1;
    const name = key.slice(2).replace(/-([a-z])/g, (_, letter) => letter.toUpperCase());
    options[name] = value;
  }
  if (typeof options.root !== 'string' || options.root.length === 0) throw new Error('--root is required');
  return options;
}

function decimal(value) {
  return value === undefined || value === null ? undefined : String(value);
}

function integer(value, name) {
  const number = typeof value === 'bigint' ? Number(value) : value;
  if (!Number.isSafeInteger(number)) throw new Error(`${name} is not a safe integer`);
  return number;
}

function openRuntime(options) {
  return createStandaloneSqliteRuntime({
    storageRoot: options.root,
    instanceId: options.instance,
    namespaceId: options.namespace,
    executionMode: 'direct',
  });
}

function readEmbeddedMetadata(databasePath) {
  const database = new DatabaseSync(databasePath, { readOnly: true });
  try {
    const identity = database.prepare(`SELECT namespace_id, shard_id, database_id, tenant_key, isolation, physical_shard_index,
      lifecycle_generation, metadata_version, created_at_unix_ms FROM _tenant_db_identity WHERE singleton = 1`).get();
    const schemaState = database.prepare(`SELECT schema_unit_id, target_schema_version, applied_schema_version,
      minimum_tolerated_schema_version, schema_fingerprint, state, updated_at_unix_ms FROM _tenant_db_schema_state WHERE singleton = 1`).get();
    if (identity === undefined || schemaState === undefined) throw new Error('embedded tenant-db singleton metadata row is missing');
    return {
      identity: {
        namespaceId: String(identity.namespace_id),
        shardId: integer(identity.shard_id, 'identity shard_id'),
        databaseId: String(identity.database_id),
        tenantKey: identity.tenant_key === null ? undefined : String(identity.tenant_key),
        isolation: String(identity.isolation),
        lifecycleGeneration: decimal(identity.lifecycle_generation),
        metadataVersion: integer(identity.metadata_version, 'metadata_version'),
      },
      schemaState: {
        schemaUnitId: String(schemaState.schema_unit_id),
        targetSchemaVersion: decimal(schemaState.target_schema_version),
        appliedSchemaVersion: decimal(schemaState.applied_schema_version),
        minimumToleratedSchemaVersion: decimal(schemaState.minimum_tolerated_schema_version),
        schemaFingerprint: schemaState.schema_fingerprint === null ? undefined : String(schemaState.schema_fingerprint),
        state: String(schemaState.state),
      },
    };
  } finally {
    database.close();
  }
}

async function collectEvidence(standalone, options, mode, tenantKey, verification) {
  const tenant = await standalone.tenantDirectory.getTenantByKey(tenantKey);
  if (tenant.tenantId === undefined || tenant.databaseId === undefined || tenant.shardId === undefined || tenant.schemaUnitId === undefined) {
    throw new Error('tenant registry record is incomplete for cross-language exchange');
  }
  if (tenant.state !== 'active' || tenant.isolation !== 'sqlite-database') {
    throw new Error(`tenant registry state=${tenant.state} isolation=${tenant.isolation}, want active/sqlite-database`);
  }
  const placement = await standalone.ownershipStore.resolvePlacement(tenant.databaseId);
  if (placement.state !== 'active' || placement.ownerInstanceId !== options.instance || placement.tenantKey !== tenantKey) {
    throw new Error('placement evidence does not describe an active local owner for the tenant');
  }
  const unit = await standalone.tenantDirectory.getSchemaUnit(tenant.schemaUnitId);
  if (unit.state !== 'current' || unit.schemaFingerprint === undefined || unit.appliedSchemaVersion === undefined) {
    throw new Error(`schema unit registry evidence is incomplete: state=${unit.state}`);
  }
  const paths = canonicalDatabaseFileSet(options.root, tenant.databaseId, tenant.shardId);
  const { identity, schemaState } = readEmbeddedMetadata(paths.databasePath);
  if (identity.namespaceId !== options.namespace || identity.databaseId !== tenant.databaseId || identity.shardId !== tenant.shardId ||
      identity.tenantKey !== tenantKey || identity.isolation !== 'sqlite-database' ||
      identity.lifecycleGeneration !== decimal(tenant.lifecycleGeneration) || identity.metadataVersion !== 1) {
    throw new Error('embedded SQLite identity does not match registry tenant/placement identity');
  }
  if (placement.databaseId !== identity.databaseId || placement.shardId !== identity.shardId) {
    throw new Error('embedded SQLite identity does not match placement shard/database identity');
  }
  if (schemaState.schemaUnitId !== tenant.schemaUnitId || schemaState.state !== 'current' ||
      schemaState.schemaFingerprint !== unit.schemaFingerprint || schemaState.appliedSchemaVersion !== decimal(unit.targetSchemaVersion)) {
    throw new Error('embedded schema state does not match current registry schema-unit evidence');
  }
  if (!/^[0-9a-f]{64}$/.test(schemaState.schemaFingerprint ?? '')) {
    throw new Error('embedded schema fingerprint is not lowercase sha256 hex');
  }
  const evidence = {
    schemaVersion: 1,
    language: 'typescript',
    mode,
    storageRoot: options.root,
    registryPath: path.join(options.root, 'controlplane', 'registry.db'),
    tenantId: tenant.tenantId,
    tenantKey,
    databaseId: tenant.databaseId,
    databasePath: paths.databasePath,
    shardId: tenant.shardId,
    namespaceId: identity.namespaceId,
    isolation: identity.isolation,
    lifecycleGeneration: identity.lifecycleGeneration,
    schemaUnitId: tenant.schemaUnitId,
    targetSchemaVersion: schemaState.targetSchemaVersion,
    appliedSchemaVersion: schemaState.appliedSchemaVersion,
    schemaState: schemaState.state,
    schemaFingerprint: schemaState.schemaFingerprint,
  };
  if (verification !== undefined) {
    evidence.verifyOutcome = verification.outcome;
    evidence.verifyDifferenceCount = verification.differenceCount;
    evidence.verifyFingerprint = verification.desiredFingerprint;
    if (verification.desiredFingerprint !== schemaState.schemaFingerprint) {
      throw new Error(`verify-only desired fingerprint ${verification.desiredFingerprint} does not match embedded fingerprint ${schemaState.schemaFingerprint}`);
    }
  }
  return evidence;
}

async function provision(options) {
  if (typeof options.tenantId !== 'string' || options.tenantId.length === 0) throw new Error('--tenant-id is required in provision mode');
  const standalone = openRuntime(options);
  let evidence;
  try {
    const provisioned = await standalone.runtime.provisionTenant({
      tenantId: options.tenantId,
      actorRef: 'sqlite-exchange',
      reason: 'cross-language artifact exchange',
      targetSchemaVersion: 1n,
      desiredSchemaSql: crossSchemaSQL,
    }, `sqlite-exchange-${options.tenantId}`);
    evidence = await collectEvidence(standalone, options, 'provision', provisioned.tenant.tenantKey, undefined);
  } finally {
    await standalone.runtime.close();
  }
  return evidence;
}

async function verify(options) {
  if (typeof options.tenantKey !== 'string' || options.tenantKey.length === 0) throw new Error('--tenant-key is required in verify mode');
  const standalone = openRuntime(options);
  let evidence;
  try {
    const tenant = await standalone.tenantDirectory.getTenantByKey(options.tenantKey);
    if (tenant.tenantId === undefined) throw new Error('tenant registry record has no tenantId');
    await standalone.runtime.withTenant(tenant.tenantId, async (database) => {
      const rows = await database.query('SELECT 1 AS one');
      if (integer(rows[0]?.one, 'SELECT 1 result') !== 1) throw new Error('tenant database did not answer SELECT 1');
    });
    const verification = await standalone.runtime.reconcileTenantSchema(tenant.tenantId, {
      desiredSql: crossSchemaSQL,
      targetSchemaVersion: 1n,
      verifyOnly: true,
    });
    if (verification.outcome !== 'verified' || verification.differenceCount !== 0) {
      throw new Error(`verify-only reconciliation outcome=${verification.outcome} differences=${verification.differenceCount}, want verified/0`);
    }
    evidence = await collectEvidence(standalone, options, 'verify', options.tenantKey, verification);
  } finally {
    await standalone.runtime.close();
  }
  return evidence;
}

function emitEvidence(outPath, evidence) {
  const encoded = `${JSON.stringify(evidence, null, 2)}\n`;
  if (outPath === '') {
    process.stdout.write(encoded);
    return;
  }
  mkdirSync(path.dirname(outPath), { recursive: true, mode: 0o700 });
  writeFileSync(outPath, encoded, { mode: 0o600 });
}

try {
  const options = parseArgs(process.argv.slice(2));
  const evidence = options.mode === 'provision' ? await provision(options) : await verify(options);
  emitEvidence(options.out, evidence);
} catch (error) {
  console.error(`sqlite-cross-open-ts: ${error instanceof Error ? error.stack ?? error.message : String(error)}`);
  process.exit(1);
}
