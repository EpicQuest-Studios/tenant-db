import assert from "node:assert/strict";
import { writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import test from "node:test";
import { phase5MachineReadableReportJson, runPhase5VectorDirectory } from "../../src/testing/phase5-tck.js";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../../../../");
const vectors = path.join(root, "spec/conformance/vectors/phase5");

test("phase5 multi-machine distribution conformance vectors pass with zero failures and zero skips", async () => {
  const report = await runPhase5VectorDirectory(vectors);
  if (process.env.TENANT_DB_PHASE5_REPORT !== undefined) writeFileSync(process.env.TENANT_DB_PHASE5_REPORT, phase5MachineReadableReportJson(report));
  assert.equal(report.vectorCount, 8);
  assert.equal(report.failed, 0, JSON.stringify(report, null, 2));
  assert.equal(report.skipped, 0);
  assert.equal(report.status, "pass");
});
