import assert from "node:assert/strict";
import path from "node:path";
import { writeFile } from "node:fs/promises";
import test from "node:test";
import { loadVectorDirectory } from "../../src/testing/tck-runner.js";
import { runSqliteVector, runSqliteVectorDirectory, sqlite1MachineReadableReportJson } from "../../src/testing/sqlite-tck.js";

const vectors = path.resolve(import.meta.dirname, "../../../../spec/conformance/vectors/sqlite");

test("sqlite-1 vector files use the executable top-level vector schema", async () => {
  const loaded = await loadVectorDirectory(vectors);
  assert.equal(loaded.length, 24);
  assert.equal(new Set(loaded.map((vector) => vector.phase)).has("sqlite-1"), true);
});

test("TDB-SQLITE1-TCK all executable sqlite-1 vectors pass", async () => {
  const report = await runSqliteVectorDirectory(vectors);
  if (process.env.TENANT_DB_SQLITE1_REPORT !== undefined) await writeFile(process.env.TENANT_DB_SQLITE1_REPORT, sqlite1MachineReadableReportJson(report));
  assert.equal(report.status, "pass");
  assert.equal(report.failed, 0);
  assert.equal(report.skipped, 0);
});

test("sqlite-1 machine report outcome shape is deterministic", async () => {
  const loaded = await loadVectorDirectory(vectors);
  const outcome = await runSqliteVector(loaded[0]!);
  assert.equal(outcome.vectorId, loaded[0]!.id);
  assert.equal(outcome.operations.every((operation) => operation.status === "pass"), true);
});
