import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { MetadataSchemaSQL } from "../../src/sqlite/connection-state.js";
import { RegistrySchemaSQL } from "../../src/sqlite/embedded-registry.js";
import { SQLITE_DEFAULTS } from "../../src/sqlite/types.js";

type CompatibilityFixture = Record<string, string> & {
  metadataIdentityColumns: string[];
  metadataSchemaStateColumns: string[];
  registryMetadataColumns: string[];
  registryIdempotencyColumns: string[];
  registryRecordTables: string[];
  registryRecordColumns: string[];
};

const fixturePath = path.resolve(import.meta.dirname, "../../../../spec/conformance/schema/sqlite-v1.json");

function sha256(text: string): string {
  return createHash("sha256").update(text, "utf8").digest("hex");
}

function executeSchema(database: DatabaseSync, schemaSql: string): void {
  for (const statement of schemaSql.split(";")) if (statement.trim().length > 0) database.exec(statement);
}

function columnNames(database: DatabaseSync, table: string): string[] {
  return (database.prepare(`SELECT name FROM pragma_table_info('${table}')`).all() as {name:string}[]).map((row) => row.name);
}

test("sqlite metadata v1 and embedded registry schema bytes match the shared cross-language contract", async () => {
  const fixture = JSON.parse(await readFile(fixturePath, "utf8")) as CompatibilityFixture;
  assert.equal(sha256(MetadataSchemaSQL), fixture.metadataSchemaSqlSha256);
  assert.equal(sha256(RegistrySchemaSQL), fixture.registrySchemaSqlSha256);
  assert.equal(String(SQLITE_DEFAULTS.applicationId), fixture.applicationId);
  assert.equal(String(SQLITE_DEFAULTS.metadataVersion), fixture.metadataUserVersion);
  assert.equal(fixture.registrySchemaVersion, "1");
  assert.equal(fixture.registryUserVersion, "1");

  const database = new DatabaseSync(":memory:");
  try {
    executeSchema(database, MetadataSchemaSQL);
    assert.deepEqual(columnNames(database, "_tenant_db_identity"), fixture.metadataIdentityColumns);
    assert.deepEqual(columnNames(database, "_tenant_db_schema_state"), fixture.metadataSchemaStateColumns);
    executeSchema(database, RegistrySchemaSQL);
    assert.deepEqual(columnNames(database, "_tenant_registry_metadata"), fixture.registryMetadataColumns);
    assert.deepEqual(columnNames(database, "_tenant_registry_idempotency"), fixture.registryIdempotencyColumns);
    for (const table of fixture.registryRecordTables) assert.deepEqual(columnNames(database, table), fixture.registryRecordColumns);
  } finally {
    database.close();
  }
});
