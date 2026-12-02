import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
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
  assert.equal(report.vectorCount, 84);
  assert.equal(report.reportVersion, 1);
  assert.equal(report.phase, "core-0");
  assert.deepEqual(
    report.outcomes.map((outcome) => outcome.vectorId),
    [...report.outcomes.map((outcome) => outcome.vectorId)].sort(),
  );
  assert.equal("skippedOutcomes" in report, false);
  assert.ok(report.outcomes.some((outcome) => outcome.vectorId === "TDB-CORE0-SER-001"));
  assert.ok(report.outcomes.some((outcome) => outcome.vectorId === "TDB-CORE0-SER-016"));
  assert.ok(report.outcomes.some((outcome) => outcome.vectorId === "TDB-CORE0-ERR-050"));
  assert.ok(report.outcomes.some((outcome) => outcome.vectorId === "TDB-CORE0-ART-010"));
  assert.ok(report.outcomes.some((outcome) => outcome.vectorId === "TDB-CORE0-ART-012"));
  assert.ok(report.outcomes.some((outcome) => outcome.vectorId === "TDB-CORE0-TAR-003"));
  assert.deepEqual(new Set(Object.keys(report)), new Set(["reportVersion", "phase", "status", "vectorCount", "passed", "failed", "skipped", "outcomes"]));
  for (const outcome of report.outcomes) {
    assert.deepEqual(new Set(Object.keys(outcome)), new Set(["vectorId", "status", "operations"]));
    for (const operation of outcome.operations) {
      assert.deepEqual(new Set(Object.keys(operation)), new Set(["index", "operation", "status", "actual", "expected"]));
    }
  }
  const schema = JSON.parse(readFileSync(resolve(repositoryRoot, "spec/conformance/report-schema.json"), "utf8")) as { readonly reportVersion?: unknown; readonly additionalProperties?: unknown };
  assert.equal(schema.additionalProperties, false);
  const serialized = machineReadableReportJson(report);
  assert.match(serialized, /"reportVersion":1/);
  assert.match(serialized, /"status":"pass"/);
});
