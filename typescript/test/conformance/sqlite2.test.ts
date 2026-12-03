import assert from "node:assert/strict";
import path from "node:path";
import { writeFile } from "node:fs/promises";
import test from "node:test";
import { loadVectorDirectory } from "../../src/testing/tck-runner.js";
import { runSqlite2VectorDirectory, sqlite2MachineReadableReportJson } from "../../src/testing/sqlite2-tck.js";

const vectors = path.resolve(import.meta.dirname, "../../../../spec/conformance/vectors/sqlite2");

test("sqlite-2 vector files use the executable top-level vector schema", async () => {
  const loaded = await loadVectorDirectory(vectors);
  assert.equal(loaded.length, 14);
  assert.equal(loaded.every((vector) => vector.phase === "sqlite-2"), true);
});

test("TDB-SQLITE2-TCK all executable sqlite-2 vectors pass", async () => {
  const report = await runSqlite2VectorDirectory(vectors);
  if (process.env.TENANT_DB_SQLITE2_REPORT !== undefined) await writeFile(process.env.TENANT_DB_SQLITE2_REPORT, sqlite2MachineReadableReportJson(report));
  assert.equal(report.status, "pass");
  assert.equal(report.failed, 0);
  assert.equal(report.skipped, 0);
  const outcome = report.outcomes.find((candidate) => candidate.vectorId === "TDB-SQLITE2-ARCHIVE-RESTORE");
  assert.equal(outcome?.operations.every((operation) => operation.status === "pass"), true);
});
