#!/usr/bin/env node
import { createHash } from 'node:crypto';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { createPostgresJsPool } from '../../typescript/dist/postgres/driver.js';
import { PostgresPool } from '../../typescript/dist/postgres/pool.js';
import { activatePostgresTenant, bootstrapPostgresControlPlane, provisionPostgresTenant, readPostgresTenantLifecycle } from '../../typescript/dist/postgres/control.js';
import { applyPostgresRlsPolicy } from '../../typescript/dist/postgres/rls.js';
import { applyPostgresTenantTableGrants } from '../../typescript/dist/postgres/roles.js';
import { exportPostgresTenantBundle, preparePostgresTdba1Encryption, restorePostgresTenantBundle } from '../../typescript/dist/postgres/artifacts.js';
import { canonicalTdba1HeaderJson, parseCanonicalJsonBytes } from '../../typescript/dist/core/index.js';
import { DeterministicKeyProvider } from '../../typescript/dist/transfer/key-provider.js';

const tableSQL = `CREATE TABLE IF NOT EXISTS public.artifact_exchange_items(
  id integer NOT NULL,
  tenant_id uuid NOT NULL,
  payload text,
  nullable text,
  null_literal text NOT NULL,
  int64_min bigint NOT NULL,
  int64_max bigint NOT NULL,
  real_value double precision NOT NULL,
  blob_value bytea NOT NULL
)`;
const inventory = { inventoryVersion: 'postgres-artifact-exchange-v1', tables: [{ table: 'public.artifact_exchange_items', tenantKeyColumn: 'tenant_id', ownership: 'tenant', includeInTenantExport: true, exportOrder: 1, eraseOrder: 1, foreignKeys: [] }] };
const proofSQL = `SELECT payload || '|' || coalesce(nullable,'<null>') || '|' || null_literal || '|' || int64_min::text || '|' || int64_max::text || '|' || real_value::text || '|' || length(blob_value)::text || '|' || encode(blob_value,'hex') AS proof FROM public.artifact_exchange_items WHERE tenant_id=$1::uuid ORDER BY id`;

function usage() { return 'usage: postgres-artifact-exchange-ts.mjs produce|restore --database-url URL --tenant-id ID [--artifact-out FILE | --artifact FILE --producer-evidence FILE] [--out FILE] [--encrypted true|false] [--key-id ID]'; }
function parseArgs(argv) {
  const [mode, ...rest] = argv;
  if (mode !== 'produce' && mode !== 'restore' && mode !== 'cleanup') throw new Error(usage());
  const options = { mode, out: '', databaseUrl: process.env.TENANTDB_PG_URL ?? '', encrypted: 'false', keyId: 'artifact-exchange-key' };
  for (let index = 0; index < rest.length; index += 1) {
    const key = rest[index];
    if (!key?.startsWith('--') || index + 1 >= rest.length) throw new Error(usage());
    options[key.slice(2).replace(/-([a-z])/g, (_, letter) => letter.toUpperCase())] = rest[++index];
  }
  if (!options.databaseUrl) throw new Error('--database-url is required');
  if (mode !== 'cleanup' && !options.tenantId) throw new Error('--tenant-id is required');
  if (mode === 'produce' && !options.artifactOut) throw new Error('--artifact-out is required in produce mode');
  if (mode === 'restore' && (!options.artifact || !options.producerEvidence)) throw new Error('--artifact and --producer-evidence are required in restore mode');
  return options;
}
function encrypted(options) { return options.encrypted === 'true' || options.encrypted === true; }
function roleUrl(url, user, password) { const parsed = new URL(url); parsed.username = user; parsed.password = password; return parsed.toString(); }
function openPool(url, applicationName) { const config = { url, applicationName, maxConnections: 2 }; return new PostgresPool(createPostgresJsPool(config), config); }
function emit(out, evidence) { const encoded = `${JSON.stringify(evidence, null, 2)}\n`; if (out === '') process.stdout.write(encoded); else { mkdirSync(path.dirname(out), { recursive: true, mode: 0o700 }); writeFileSync(out, encoded, { mode: 0o600 }); } }

async function openContext(options) {
  const operator = openPool(options.databaseUrl, 'postgres-artifact-exchange-operator');
  const control = openPool(roleUrl(options.databaseUrl, 'tenantdb_control', 'controlpass'), 'postgres-artifact-exchange-control');
  await operator.withConnection(async (connection) => {
    await bootstrapPostgresControlPlane(connection, { tenantdbRuntime: 'runtimepass', tenantdbControl: 'controlpass', tenantdbMigrator: 'migratorpass', tenantdbAuditor: 'auditorpass' });
    await connection.execute(tableSQL);
    await connection.execute('ALTER TABLE public.artifact_exchange_items OWNER TO tenantdb_owner');
    await applyPostgresTenantTableGrants(connection, 'public', 'artifact_exchange_items');
    await applyPostgresRlsPolicy(connection, 'public', 'artifact_exchange_items');
    await connection.execute('CREATE INDEX IF NOT EXISTS artifact_exchange_items_tenant_id_idx ON public.artifact_exchange_items(tenant_id)');
  });
  return { operator, control, async close() { await control.end().catch(() => undefined); await operator.end().catch(() => undefined); } };
}

async function cleanup(options) {
  const operator = openPool(options.databaseUrl, 'postgres-artifact-exchange-cleanup');
  try {
    await operator.withConnection(async (connection) => {
      await connection.execute('DROP TABLE IF EXISTS public.artifact_exchange_items');
    });
    return { schemaVersion: 1, language: 'typescript', mode: 'cleanup', operation: 'completed' };
  } finally { await operator.end().catch(() => undefined); }
}

async function produce(options) {
  const context = await openContext(options);
  try {
    const provisioned = await context.control.withConnection(async (connection) => provisionPostgresTenant(connection, { tenantId: options.tenantId, isolation: 'postgres-query', activate: false, targetSchemaVersion: 1n }));
    await context.control.withConnection(async (connection) => activatePostgresTenant(connection, { tenantKey: provisioned.tenantKey, inventory }));
    await context.control.withConnection(async (connection) => {
      await connection.execute(`INSERT INTO public.artifact_exchange_items(id,tenant_id,payload,nullable,null_literal,int64_min,int64_max,real_value,blob_value)
        VALUES(1,$1::uuid,'cross,"language' || chr(10) || '-row',NULL,'NULL',(-9223372036854775807)::bigint - 1,(9223372036854775807)::bigint,1.5,decode('000102ff','hex'))`, [provisioned.tenantKey]);
    });
    const keyProvider = new DeterministicKeyProvider();
    const encryption = encrypted(options) ? await preparePostgresTdba1Encryption(keyProvider, options.keyId) : undefined;
    const exported = await context.control.withConnection(async (connection) => exportPostgresTenantBundle(connection, {
      tenantKey: provisioned.tenantKey, isolation: 'postgres-query', inventory,
      ...(encryption === undefined ? {} : { encryption: encryption.encryption, encryptionMaterial: encryption.material }),
    }));
    mkdirSync(path.dirname(options.artifactOut), { recursive: true, mode: 0o700 });
    writeFileSync(options.artifactOut, exported.artifact, { mode: 0o600 });
    const rows = await context.control.withConnection(async (connection) => connection.query(proofSQL, [provisioned.tenantKey]));
    const manifestJson = canonicalTdba1HeaderJson(exported.manifest);
    return {
      schemaVersion: 1, language: 'typescript', mode: 'produce', tenantId: options.tenantId, tenantKey: provisioned.tenantKey,
      artifactId: exported.manifest.artifactId, artifactFile: path.basename(options.artifactOut), rowProof: rows[0]?.proof,
      manifestSha256: createHash('sha256').update(manifestJson).digest('hex'), manifest: parseCanonicalJsonBytes(new TextEncoder().encode(manifestJson)),
    };
  } finally { await context.close(); }
}

async function restore(options) {
  const producer = JSON.parse(readFileSync(options.producerEvidence, 'utf8'));
  const context = await openContext(options);
  try {
    const artifact = new Uint8Array(readFileSync(options.artifact));
    const keyProvider = new DeterministicKeyProvider();
    const restored = await context.control.withConnection(async (connection) => restorePostgresTenantBundle(connection, {
      artifact, isolation: 'postgres-query', targetTenantKey: producer.tenantKey, keyProvider, inventory, conflictPolicy: 'replace-tenant-after-quiescence',
    }));
    const rows = await context.control.withConnection(async (connection) => connection.query(proofSQL, [producer.tenantKey]));
    const lifecycle = await context.control.withConnection(async (connection) => readPostgresTenantLifecycle(connection, producer.tenantKey));
    return {
      schemaVersion: 1, language: 'typescript', mode: 'restore', producerLanguage: producer.language, tenantId: producer.tenantId,
      tenantKey: producer.tenantKey, artifactId: producer.artifactId, operation: 'completed', tenantState: lifecycle?.state,
      rowsRestored: restored.rowsInserted.toString(), rows: rows.map((row) => String(row.proof)),
    };
  } finally { await context.close(); }
}

try {
  const options = parseArgs(process.argv.slice(2));
  const evidence = options.mode === 'produce' ? await produce(options) : options.mode === 'restore' ? await restore(options) : await cleanup(options);
  emit(options.out, evidence);
} catch (error) {
  console.error(`postgres-artifact-exchange-ts: ${error instanceof Error ? error.stack ?? error.message : String(error)}`);
  process.exit(1);
}
