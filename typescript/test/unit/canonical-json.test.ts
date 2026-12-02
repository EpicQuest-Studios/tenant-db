import assert from "node:assert/strict";
import test from "node:test";
import {
  CanonicalJsonError,
  canonicalJson,
  parseCanonicalJson,
  parseJsonWithDuplicateDetection,
  tenantRecordCodec,
} from "../../src/core/index.js";

test("canonicalJson sorts object keys in UTF-8 byte order and emits compact JSON", () => {
  assert.equal(
    canonicalJson({ z: 1, a: { b: 2, a: 1 }, unicode: "π🙂", control: "\n" }),
    "{\"a\":{\"a\":1,\"b\":2},\"control\":\"\\n\",\"unicode\":\"π🙂\",\"z\":1}",
  );
});

test("canonicalJson object ordering is UTF-8 byte order rather than UTF-16 code-unit order", () => {
  assert.equal(
    canonicalJson({ "\u{10000}": 2, "\uE000": 1, z: 3 }),
    '{"z":3,"\uE000":1,"\u{10000}":2}',
  );
});

test("canonicalJson rejects undefined, bigint, unsafe integers, and negative zero", () => {
  assert.throws(() => canonicalJson({ x: undefined } as never), CanonicalJsonError);
  assert.throws(() => canonicalJson(1n as never), CanonicalJsonError);
  assert.equal(canonicalJson(1.5), "1.5");
  assert.throws(() => canonicalJson(Number.MAX_SAFE_INTEGER + 1), CanonicalJsonError);
  assert.throws(() => canonicalJson(-0), CanonicalJsonError);
});

test("canonicalJson preserves high-precision finite binary64 round-trip values", () => {
  const input = {
    precision: 0.30000000000000004,
    tiny: 5e-324,
    minNormal: 2.2250738585072014e-308,
  };
  const canonical = canonicalJson(input);
  assert.equal(canonical, "{\"minNormal\":2.2250738585072014e-308,\"precision\":0.30000000000000004,\"tiny\":5e-324}");
  assert.deepEqual(parseCanonicalJson(canonical), input);
});

test("parseCanonicalJson rejects duplicates before canonical comparison", () => {
  assert.throws(
    () => parseCanonicalJson("{\"a\":1,\"a\":2}"),
    (error: unknown) => error instanceof CanonicalJsonError && error.kind === "duplicate-key",
  );
  assert.throws(
    () => parseCanonicalJson("{\"outer\":{\"x\":1,\"x\":2}}"),
    (error: unknown) => error instanceof CanonicalJsonError && error.kind === "duplicate-key",
  );
});

test("parseCanonicalJson rejects noncanonical whitespace/order and invalid unicode", () => {
  for (const [input, kind] of [
    ["{ \"a\":1}", "non-canonical-json"],
    ["{\"z\":1,\"a\":2}", "non-canonical-json"],
    ["01", "invalid-json"],
    ["\"\\ud800\"", "invalid-unicode"],
  ] as const) {
    assert.throws(
      () => parseCanonicalJson(input),
      (error: unknown) => error instanceof CanonicalJsonError && error.kind === kind,
      input,
    );
  }
});

test("parseJsonWithDuplicateDetection accepts noncanonical order but not duplicates", () => {
  assert.deepEqual(parseJsonWithDuplicateDetection("{ \"z\":1, \"a\":2 }"), { z: 1, a: 2 });
  assert.throws(() => parseJsonWithDuplicateDetection("{\"a\":1,\"a\":2}"), CanonicalJsonError);
});

test("record codec rejects unknown fields and missing required fields", () => {
  const valid = {
    tenantKey: "019b8f3a-7c2d-7f3e-8a4b-1c2d3e4f5a6b",
    isolation: "sqlite-database",
    state: "active",
    lifecycleGeneration: "1",
    createdAt: "2026-01-02T03:04:05.006Z",
    updatedAt: "2026-01-02T03:04:05.006Z",
    recordVersion: "1",
  };
  assert.throws(
    () => tenantRecordCodec.deserialize({ ...valid, extra: true }),
    (error: unknown) => typeof error === "object" && error !== null && (error as { reason?: string }).reason === "unknown-field",
  );
  assert.throws(
    () => tenantRecordCodec.deserialize({ ...valid, lifecycleGeneration: "-0" }),
    (error: unknown) => typeof error === "object" && error !== null && (error as { reason?: string }).reason === "invalid-field-type",
  );
  assert.throws(
    () => tenantRecordCodec.deserialize({ ...valid, tenantKey: undefined }),
    (error: unknown) => typeof error === "object" && error !== null && (error as { reason?: string }).reason === "missing-field",
  );
});
