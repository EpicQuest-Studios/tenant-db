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
import { exportPostgresSchemaDump, restorePostgresSchemaDump } from '../../typescript/dist/postgres/schema-artifacts.js';
import { PostgresReconciliationExecutor, PostgresSchemaFleetScheduler } from '../../typescript/dist/postgres/migration.js';
import { postgresSchemaSchemaUnitId } from '../../typescript/dist/postgres/keys.js';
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

function usage() { return 'usage: postgres-artifact-exchange-ts.mjs produce|restore --database-url URL --tenant-id ID [--artifact-kind query|schema] [--artifact-out FILE | --artifact FILE --producer-evidence FILE] [--out FILE] [--encrypted true|false] [--key-id ID]'; }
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
    let schemaArtifactsCleaned = 0;
    await operator.withConnection(async (connection) => {
      await connection.execute('DROP TABLE IF EXISTS public.artifact_exchange_items');
      const rows = await connection.query('SELECT i.tenant_key::text, l.schema_name FROM tenantdb_control.tenant_identity i JOIN tenantdb_control.tenant_lifecycle l ON l.tenant_key=i.tenant_key WHERE i.tenant_id LIKE $1', ['pgs-%']);
      for (const row of rows) {
        if (typeof row.schema_name === 'string' && /^t_[0-9a-f]{32}$/.test(row.schema_name)) {
          await connection.execute(`DROP SCHEMA IF EXISTS "${row.schema_name}" CASCADE`);
          await connection.execute('DELETE FROM tenantdb_control.tenant_schema_state WHERE schema_unit_id=$1', [`postgres-schema/${row.schema_name}`]);
          schemaArtifactsCleaned += 1;
        }
        await connection.execute('DELETE FROM tenantdb_control.tenant_identity WHERE tenant_key=$1::uuid', [row.tenant_key]);
        await connection.execute('DELETE FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid', [row.tenant_key]);
      }
    });
    return { schemaVersion: 1, language: 'typescript', mode: 'cleanup', operation: 'completed', schemaArtifactsCleaned };
  } finally { await operator.end().catch(() => undefined); }
}


const schemaInventory = (schemaName) => ({ inventoryVersion: 'postgres-schema-artifact-exchange-v1', tables: [{ table: `${schemaName}.schema_exchange_items`, tenantKeyColumn: '', ownership: 'tenant', includeInTenantExport: true, exportOrder: 1, eraseOrder: 1, foreignKeys: [] }] });

async function produceSchema(options) {
  const context = await openContext(options);
  try {
    const provisioned = await context.operator.withConnection(async (connection) => provisionPostgresTenant(connection, { tenantId: options.tenantId, isolation: 'postgres-schema', activate: false, targetSchemaVersion: 1n }));
    const schemaName = provisioned.schemaName;
    if (schemaName === undefined) throw new Error('schema provisioning did not return a schema name');
    const migratorConfig = { url: roleUrl(options.databaseUrl, 'tenantdb_migrator', 'migratorpass'), applicationName: 'postgres-schema-artifact-exchange-migrator', maxConnections: 2 };
    const migrator = new PostgresPool(createPostgresJsPool(migratorConfig), migratorConfig);
    try {
      const schemaUnitId = postgresSchemaSchemaUnitId(schemaName);
      const scheduler = new PostgresSchemaFleetScheduler(context.control, new PostgresReconciliationExecutor(migrator), 'postgres-schema-artifact-exchange-worker', 5000);
      const completions = await scheduler.runOnce({ scope: 'postgres-schema', desiredSchemaByUnit: { [schemaUnitId]: 'CREATE TABLE schema_exchange_items(id integer NOT NULL, tenant_id uuid, subject text NOT NULL, payload bytea NOT NULL);' } });
      if (completions.length !== 1) throw new Error('schema provisioning reconciliation did not complete');
    } finally { await migrator.end(); }
    await context.operator.withConnection(async (connection) => {
      await connection.execute(`CREATE TYPE "${schemaName}"."schema_exchange_status" AS ENUM ('draft','published')`);
      await connection.execute(`ALTER TYPE "${schemaName}"."schema_exchange_status" OWNER TO tenantdb_owner`);
      await connection.execute(`CREATE DOMAIN "${schemaName}"."schema_exchange_subject" AS text CHECK (VALUE <> '')`);
      await connection.execute(`ALTER DOMAIN "${schemaName}"."schema_exchange_subject" OWNER TO tenantdb_owner`);
      await connection.execute(`ALTER TABLE "${schemaName}"."schema_exchange_items" ADD COLUMN status "${schemaName}"."schema_exchange_status" NOT NULL`);
      await connection.execute(`ALTER TABLE "${schemaName}"."schema_exchange_items" ALTER COLUMN subject TYPE "${schemaName}"."schema_exchange_subject" USING subject::"${schemaName}"."schema_exchange_subject"`);
      await connection.execute(`CREATE FUNCTION "${schemaName}"."schema_exchange_answer"() RETURNS integer LANGUAGE sql IMMUTABLE SET search_path = public AS $$ SELECT 42 $$`);
      await connection.execute(`ALTER FUNCTION "${schemaName}"."schema_exchange_answer"() OWNER TO tenantdb_owner`);
      await connection.execute(`REVOKE ALL ON FUNCTION "${schemaName}"."schema_exchange_answer"() FROM PUBLIC`);
      await connection.execute(`ALTER TABLE "${schemaName}"."schema_exchange_items" OWNER TO tenantdb_owner`);
      await connection.execute(`INSERT INTO "${schemaName}"."schema_exchange_items"(id,tenant_id,subject,payload,status) VALUES(1,$1::uuid,'alpha',decode('000102ff','hex'),'draft'),(2,$1::uuid,'beta',decode('fffefdfc','hex'),'published')`, [provisioned.tenantKey]);
      await applyPostgresTenantTableGrants(connection, schemaName, 'schema_exchange_items');
      await applyPostgresRlsPolicy(connection, schemaName, 'schema_exchange_items');
    });
    await context.control.withConnection(async (connection) => activatePostgresTenant(connection, { tenantKey: provisioned.tenantKey, inventory: schemaInventory(schemaName) }));
    const keyProvider = new DeterministicKeyProvider();
    const encryption = encrypted(options) ? await preparePostgresTdba1Encryption(keyProvider, options.keyId) : undefined;
    const exported = await context.control.withConnection(async (connection) => exportPostgresSchemaDump(connection, { url: options.databaseUrl, applicationName: 'postgres-schema-artifact-exchange' }, {
      tenantKey: provisioned.tenantKey, schemaName, quiesce: false,
      ...(encryption === undefined ? {} : { encryption: encryption.encryption, encryptionMaterial: encryption.material }),
    }));
    mkdirSync(path.dirname(options.artifactOut), { recursive: true, mode: 0o700 });
    writeFileSync(options.artifactOut, exported.artifact, { mode: 0o600 });
    const manifestJson = canonicalTdba1HeaderJson(exported.manifest);
    return {
      schemaVersion: 1, language: 'typescript', mode: 'produce', artifactKind: 'postgres-schema-dump', tenantId: options.tenantId, tenantKey: provisioned.tenantKey,
      schemaName, artifactId: exported.manifest.artifactId, artifactFile: path.basename(options.artifactOut),
      manifestSha256: createHash('sha256').update(manifestJson).digest('hex'), manifest: parseCanonicalJsonBytes(new TextEncoder().encode(manifestJson)),
    };
  } finally { await context.close(); }
}

async function restoreSchema(options) {
  const producer = JSON.parse(readFileSync(options.producerEvidence, 'utf8'));
  const context = await openContext(options);
  try {
    const artifact = new Uint8Array(readFileSync(options.artifact));
    const restored = await context.operator.withConnection(async (connection) => restorePostgresSchemaDump(connection, { artifact, config: { url: options.databaseUrl, applicationName: 'postgres-schema-artifact-exchange-restore' }, targetTenantKey: producer.tenantKey, targetSchemaName: producer.schemaName, keyProvider: new DeterministicKeyProvider() }));
    const rows = await context.operator.withConnection(async (connection) => connection.query(`SELECT subject || '|' || status::text || '|' || encode(payload,'hex') AS proof FROM "${producer.schemaName}"."schema_exchange_items" ORDER BY id`));
    const enumLabels = await context.operator.withConnection(async (connection) => connection.query(`SELECT e.enumlabel AS label FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace JOIN pg_enum e ON e.enumtypid=t.oid WHERE n.nspname=$1 AND t.typname='schema_exchange_status' ORDER BY e.enumsortorder`, [producer.schemaName]));
    const functionRows = await context.operator.withConnection(async (connection) => connection.query(`SELECT "${producer.schemaName}"."schema_exchange_answer"() AS value`));
    const functionConfigRows = await context.operator.withConnection(async (connection) => connection.query(`SELECT array_to_string(coalesce(p.proconfig,'{}'::text[]),',') AS config FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname=$1 AND p.proname='schema_exchange_answer' AND pg_get_function_identity_arguments(p.oid)=''`, [producer.schemaName]));
    const subjectDomainRows = await context.operator.withConnection(async (connection) => connection.query(`SELECT EXISTS(SELECT 1 FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid JOIN pg_namespace rn ON rn.oid=c.relnamespace JOIN pg_type t ON t.oid=a.atttypid JOIN pg_namespace tn ON tn.oid=t.typnamespace WHERE rn.nspname=$1 AND c.relname='schema_exchange_items' AND a.attname='subject' AND tn.nspname=$1 AND t.typname='schema_exchange_subject') AS present`, [producer.schemaName]));
    let domainConstraintEnforced = false;
    await context.operator.withConnection(async (connection) => {
      try { await connection.query(`SELECT ''::"${producer.schemaName}"."schema_exchange_subject" AS value`); }
      catch { domainConstraintEnforced = true; }
    });
    const rowProofs = rows.map((row) => String(row.proof));
    const labels = enumLabels.map((row) => String(row.label));
    return {
      schemaVersion: 1, language: 'typescript', mode: 'restore', artifactKind: 'postgres-schema-dump', producerLanguage: producer.language, tenantId: producer.tenantId,
      tenantKey: producer.tenantKey, schemaName: producer.schemaName, artifactId: producer.artifactId, operation: 'completed', tenantState: '',
      tablesRestored: restored.tablesRestored, schemaRestored: restored.schemaName === producer.schemaName,
      rowsRestored: String(rowProofs.length), rows: rowProofs,
      enumLabels: labels, enumLabelsRestored: labels.join(','),
      functionResult: Number(functionRows[0]?.value ?? 0), functionConfig: String(functionConfigRows[0]?.config ?? ''),
      subjectUsesDomain: subjectDomainRows[0]?.present === true, domainConstraintEnforced,
    };
  } finally { await context.close(); }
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
  const artifactKind = options.artifactKind ?? 'query';
  if (artifactKind !== 'query' && artifactKind !== 'schema') throw new Error('--artifact-kind must be query or schema');
  const evidence = options.mode === 'produce' ? (artifactKind === 'schema' ? await produceSchema(options) : await produce(options)) : options.mode === 'restore' ? (artifactKind === 'schema' ? await restoreSchema(options) : await restore(options)) : await cleanup(options);
  emit(options.out, evidence);
} catch (error) {
  console.error(`postgres-artifact-exchange-ts: ${error instanceof Error ? error.stack ?? error.message : String(error)}`);
  process.exit(1);
}
