import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { SqliteEmbeddedRegistryPersistence } from "../../src/sqlite/embedded-registry.js";

function registryFixture() {
  const storageRoot = mkdtempSync(path.join(tmpdir(), "tenant-db-registry-test-"));
  const registryPath = path.join(storageRoot, "registry.db");
  const persistence = new SqliteEmbeddedRegistryPersistence(registryPath);
  return {
    storageRoot,
    registryPath,
    persistence,
    cleanup() {
      persistence.close();
      rmSync(storageRoot, { recursive: true, force: true });
    },
  };
}

function writeRegistryRows(persistence: SqliteEmbeddedRegistryPersistence, key: string): void {
  persistence.transaction((transaction) => {
    transaction.insertRecord("tenant_records", key, { key, recordVersion: "1", state: "active" });
    transaction.insertIdempotency({ scope: "registry-test", idempotencyKey: key, recordTable: "tenant_records", recordKey: key, createdAtUnixMs: 1 });
  });
}

function instrumentExec(db: DatabaseSync): string[] {
  const events: string[] = [];
  const originalExec = db.exec.bind(db);
  db.exec = (sql: string): void => {
    events.push(sql);
    originalExec(sql);
  };
  return events;
}

test("embedded registry write after a BEGIN IMMEDIATE lock failure runs in a real transaction", () => {
  const fixture = registryFixture();
  const internal = fixture.persistence as unknown as { db: DatabaseSync };
  internal.db.exec("PRAGMA busy_timeout = 25");
  const blocker = new DatabaseSync(fixture.registryPath);
  const events = instrumentExec(internal.db);
  try {
    blocker.exec("PRAGMA busy_timeout = 0");
    blocker.exec("BEGIN IMMEDIATE");
    assert.throws(() => writeRegistryRows(fixture.persistence, "locked-write"), /database is locked/);
    assert.deepEqual(events, ["BEGIN IMMEDIATE"]);

    blocker.exec("ROLLBACK");
    events.length = 0;
    writeRegistryRows(fixture.persistence, "after-lock-release");
    assert.deepEqual(events, ["BEGIN IMMEDIATE", "COMMIT"]);
    assert.deepEqual(fixture.persistence.readTable("tenant_records").map((row) => row.key), ["after-lock-release"]);
    assert.equal(fixture.persistence.readIdempotency().length, 1);
  } finally {
    if (blocker.isTransaction) blocker.exec("ROLLBACK");
    blocker.close();
    fixture.cleanup();
  }
});

test("embedded registry recovers a later transactional write after a rollback failure", () => {
  const fixture = registryFixture();
  const internal = fixture.persistence as unknown as { db: DatabaseSync };
  const events: string[] = [];
  const originalExec = internal.db.exec.bind(internal.db);
  let failNextRollback = true;
  internal.db.exec = (sql: string): void => {
    events.push(sql);
    if (failNextRollback && sql === "ROLLBACK") {
      failNextRollback = false;
      throw new Error("injected rollback failure");
    }
    originalExec(sql);
  };
  try {
    assert.throws(() => fixture.persistence.transaction((transaction) => {
      transaction.insertRecord("tenant_records", "rolled-back-write", { key: "rolled-back-write", recordVersion: "1", state: "active" });
      throw new Error("transaction body failure");
    }), /transaction body failure/);
    assert.deepEqual(events, ["BEGIN IMMEDIATE", "ROLLBACK"]);
    assert.equal(internal.db.isTransaction, true);

    events.length = 0;
    writeRegistryRows(fixture.persistence, "after-rollback-failure");
    assert.deepEqual(events, ["ROLLBACK", "BEGIN IMMEDIATE", "COMMIT"]);
    assert.deepEqual(fixture.persistence.readTable("tenant_records").map((row) => row.key), ["after-rollback-failure"]);
  } finally {
    fixture.cleanup();
  }
});
