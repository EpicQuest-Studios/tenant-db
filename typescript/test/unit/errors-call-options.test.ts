import assert from "node:assert/strict";
import test from "node:test";
import {
  ERROR_CODES,
  OperationDeadline,
  TenantDbError,
  assertOperationCanStart,
  deserializeTenantDbError,
  normalizePageRequest,
  serializeTenantDbError,
  tenantDbErrorToWireJson,
} from "../../src/core/index.js";
import { FakeClock } from "../../src/testing/index.js";

test("error code inventory is exactly 48 unique stable codes", () => {
  assert.equal(ERROR_CODES.length, 48);
  assert.equal(new Set(ERROR_CODES).size, 48);
  assert.equal(ERROR_CODES.at(-1), "DEADLINE_EXCEEDED");
});

test("TenantDbError wire round-trip preserves stable fields and nested typed causes", () => {
  const cause = new TenantDbError("DATABASE_BUSY", {
    op: "test.cause",
    retryable: true,
    message: "safe cause",
  });
  const error = new TenantDbError("OWNER_MOVED", {
    op: "test.operation",
    backend: "registry",
    isolation: "sqlite-database",
    retryable: false,
    message: "safe owner movement diagnostic",
    details: { ownerInstance: "instance-a", sequence: 7 },
    ownerEpoch: 9223372036854775807n,
    recordVersion: -9223372036854775808n,
    cause,
  });
  const wire = serializeTenantDbError(error);
  assert.equal(wire.ownerEpoch, "9223372036854775807");
  assert.equal(wire.recordVersion, "-9223372036854775808");
  const decoded = deserializeTenantDbError(wire);
  assert.equal(decoded.code, "OWNER_MOVED");
  assert.equal(decoded.ownerEpoch, 9223372036854775807n);
  assert.equal((decoded.cause as TenantDbError).code, "DATABASE_BUSY");
  assert.match(tenantDbErrorToWireJson(error), /"code":"OWNER_MOVED"/);
});

test("error wire rejects unknown fields/codes, malformed int64 strings, and array-form causes", () => {
  const valid = { code: "DATABASE_BUSY", op: "x", retryable: false, message: "safe" };
  assert.throws(() => deserializeTenantDbError({ ...valid, code: "UNKNOWN" }), /stable tenant-db error code/);
  assert.throws(() => deserializeTenantDbError({ ...valid, extra: true }), /unknown TenantDbError wire field/);
  assert.throws(() => deserializeTenantDbError({ ...valid, ownerEpoch: "01" }), /signed-int64/);
  assert.throws(() => deserializeTenantDbError({ ...valid, ownerEpoch: "-0" }), /signed-int64/);
  assert.throws(
    () => deserializeTenantDbError({ ...valid, cause: [{ code: "TENANT_NOT_FOUND", op: "cause", retryable: false, message: "legacy" }] }),
    /cause/,
  );
});

test("pre-aborted AbortSignal prevents start and returns CANCELLED", () => {
  const controller = new AbortController();
  controller.abort();
  assert.throws(
    () => assertOperationCanStart({ signal: controller.signal }, "test.start"),
    (error: unknown) => error instanceof TenantDbError && error.code === "CANCELLED",
  );
});

test("zero and advanced deadlines return DEADLINE_EXCEEDED at operation enforcement points", () => {
  assert.throws(
    () => assertOperationCanStart({ deadlineMs: 0 }, "test.start"),
    (error: unknown) => error instanceof TenantDbError && error.code === "DEADLINE_EXCEEDED",
  );
  const clock = new FakeClock(1000);
  const deadline = new OperationDeadline(10, clock);
  clock.advance(9);
  deadline.check("test.deadline");
  clock.advance(1);
  assert.throws(
    () => deadline.check("test.deadline"),
    (error: unknown) => error instanceof TenantDbError && error.code === "DEADLINE_EXCEEDED",
  );
});

test("pagination normalization enforces default and bounds", () => {
  assert.deepEqual(normalizePageRequest(undefined), { limit: 100 });
  assert.deepEqual(normalizePageRequest({ cursor: "v1:abc", limit: 500 }), { cursor: "v1:abc", limit: 500 });
  for (const limit of [0, 501, 1.5]) {
    assert.throws(() => normalizePageRequest({ limit }), /page limit/);
  }
});

test("operationId invocation metadata requires canonical UUIDv7 text when present", () => {
  assert.doesNotThrow(() => assertOperationCanStart({ operationId: "019b8f3a-7c2d-7f3e-8a4b-1c2d3e4f5a6b" }, "test.operationId"));
  assert.throws(
    () => assertOperationCanStart({ operationId: "not-a-uuid" }, "test.operationId"),
    /operationId must be lowercase canonical UUIDv7/,
  );
});
