import assert from "node:assert/strict";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import test from "node:test";
import { machineReadableReportJson, runVectorDirectory } from "../../src/testing/index.js";

const compiledTestDirectory = dirname(fileURLToPath(import.meta.url));
const repositoryRoot = resolve(compiledTestDirectory, "../../../../");
const coreVectorDirectory = resolve(repositoryRoot, "spec/conformance/vectors/core");

test("TDB-CORE0-TCK-001 all shared core-0 vectors produce identical machine-readable passing outcomes", async () => {
  const report = await runVectorDirectory(coreVectorDirectory, "core-0");
  if (report.status !== "pass") {
    console.error(machineReadableReportJson(report));
  }
  assert.equal(report.status, "pass");
  assert.equal(report.failed, 0);
  assert.equal(report.passed, report.vectorCount);
  assert.equal(report.vectorCount, 72);
  assert.equal(report.reportVersion, 1);
  assert.equal(report.phase, "core-0");
  assert.ok(report.outcomes.some((outcome) => outcome.vectorId === "TDB-CORE0-SER-001"));
  assert.ok(report.outcomes.some((outcome) => outcome.vectorId === "TDB-CORE0-ERR-048"));
  assert.ok(report.outcomes.some((outcome) => outcome.vectorId === "TDB-CORE0-TAR-002"));
  const serialized = machineReadableReportJson(report);
  assert.match(serialized, /"reportVersion": 1/);
  assert.match(serialized, /"status": "pass"/);
});
