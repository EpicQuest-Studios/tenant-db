import assert from "node:assert/strict";
import { writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import test from "node:test";
import { phase4MachineReadableReportJson, runPhase4VectorDirectory } from "../../src/testing/phase4-tck.js";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../../../../");
const vectors = path.join(root, "spec/conformance/vectors/phase4");

test("phase4 sqlite ownership movement redistribution conformance vectors pass with zero failures and zero skips", async () => {
  const report = await runPhase4VectorDirectory(vectors);
  if (process.env.TENANT_DB_PHASE4_REPORT !== undefined) writeFileSync(process.env.TENANT_DB_PHASE4_REPORT, phase4MachineReadableReportJson(report));
  assert.equal(report.vectorCount, 9);
  assert.equal(report.failed, 0, JSON.stringify(report, null, 2));
  assert.equal(report.skipped, 0);
  assert.equal(report.status, "pass");
});
