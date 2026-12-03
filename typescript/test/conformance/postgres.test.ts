import assert from "node:assert/strict";
import path from "node:path";
import { writeFile } from "node:fs/promises";
import test from "node:test";
import { loadVectorDirectory } from "../../src/testing/tck-runner.js";
import { runPostgresVectorDirectory, postgresMachineReadableReportJson } from "../../src/testing/postgres-tck.js";

const vectors = path.resolve(import.meta.dirname, "../../../../spec/conformance/vectors/postgres");
const databaseUrl = process.env.TENANTDB_PG_URL;

test("postgres-3 vector files use the executable top-level vector schema", async () => {
  const loaded = await loadVectorDirectory(vectors);
  assert.equal(loaded.length, 25);
  assert.equal(loaded.every((vector) => vector.phase === "postgres-3" && vector.backend === "postgres"), true);
});

test("TDB-POSTGRES3-TCK all executable postgres-3 vectors pass", { skip: databaseUrl === undefined ? "TENANTDB_PG_URL is unset" : false, timeout: 120000 }, async () => {
  const report = await runPostgresVectorDirectory(vectors, databaseUrl!);
  if (process.env.TENANT_DB_POSTGRES_REPORT !== undefined) await writeFile(process.env.TENANT_DB_POSTGRES_REPORT, postgresMachineReadableReportJson(report));
  assert.equal(report.status, "pass");
  assert.equal(report.failed, 0);
  assert.equal(report.skipped, 0);
});
