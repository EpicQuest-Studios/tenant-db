import assert from "node:assert/strict";
import test from "node:test";
import {
  TimestampValidationError,
  computePhysicalShardIndex,
  computeVirtualShard,
  deriveSqliteQueryPhysicalShard,
  isDatabaseId,
  isSchemaFingerprint,
  isSchemaUnitId,
  isTenantId,
  isTenantKey,
  parseDatabaseId,
  parseTenantId,
  parseTenantKey,
  parseUtcTimestamp,
  sha256First8beModV,
  epochMillisecondsToTimestamp,
} from "../../src/core/index.js";

test("TenantId parser enforces the opaque external identifier contract", () => {
  assert.equal(parseTenantId("tenant_alpha-123"), "tenant_alpha-123");
  assert.equal(isTenantId("a".repeat(64)), true);
  for (const invalid of ["", "a".repeat(65), "tenant/slash", "tenant.unicodeπ", "tenant id"]) {
    assert.equal(isTenantId(invalid), false, invalid);
    assert.throws(() => parseTenantId(invalid), /TenantId/);
  }
});

test("UUIDv7 TenantKey validation requires lowercase version and variant bits", () => {
  const valid = "019b8f3a-7c2d-7f3e-8a4b-1c2d3e4f5a6b";
  assert.equal(parseTenantKey(valid), valid);
  for (const invalid of [
    valid.toUpperCase(),
    valid.replace("-7f3e", "-6f3e"),
    valid.replace("-8a4b", "-ca4b"),
    "not-a-uuid",
  ]) {
    assert.equal(isTenantKey(invalid), false, invalid);
  }
});

test("DatabaseId and SchemaFingerprint validation is lexical", () => {
  assert.equal(isDatabaseId("dbt-0123456789abcdef0123456789abcdef"), true);
  assert.equal(isDatabaseId("sq-123"), true);
  assert.equal(isDatabaseId("Upper"), false);
  assert.throws(() => parseDatabaseId("0bad"), /DatabaseId/);
  assert.equal(isSchemaFingerprint("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"), true);
  assert.equal(isSchemaFingerprint("0123456789ABCDEF0123456789abcdef0123456789abcdef0123456789abcdef"), false);
});

test("SchemaUnitId rejects Unicode whitespace, control, and format characters exactly", () => {
  assert.equal(isSchemaUnitId("postgres-schema/tenant_schema_1"), true);
  for (const invalid of [
    "postgres-schema/a b",
    "postgres-schema/a\u0085b",
    "postgres-schema/a\ufeffb",
    "postgres-schema/a\u200bb",
    "postgres-schema/a\u2028b",
    "postgres-schema/a\u00adb",
    "postgres-schema/a\u0000b",
  ]) {
    assert.equal(isSchemaUnitId(invalid), false, JSON.stringify(invalid));
  }
});

test("sha256-first8be-mod-v tenant hash matches independently known goldens", () => {
  assert.equal(computeVirtualShard("tenant-alpha", 1024), 713);
  assert.equal(computeVirtualShard("tenant-beta", 1024), 250);
  assert.equal(computeVirtualShard("tenant-alpha", 256), 713 % 256);
  assert.equal(sha256First8beModV("123", 1024), 925);
});

test("physical shard derivation uses floor(shardId / G) and sq-N naming", () => {
  assert.equal(computePhysicalShardIndex(79, 16), 4);
  assert.deepEqual(deriveSqliteQueryPhysicalShard(80, 16), {
    physicalShardIndex: 5,
    databaseId: "sq-5",
    firstShardId: 80,
  });
});

test("timestamps require exact UTC millisecond form and valid calendar dates", () => {
  assert.equal(parseUtcTimestamp("2024-02-29T23:59:59.999Z"), "2024-02-29T23:59:59.999Z");
  assert.equal(epochMillisecondsToTimestamp(0), "1970-01-01T00:00:00.000Z");
  for (const invalid of [
    "2024-02-30T00:00:00.000Z",
    "2024-01-01T00:00:00Z",
    "2024-01-01T00:00:00.00Z",
    "2024-01-01T00:00:00.000+00:00",
  ]) {
    assert.throws(() => parseUtcTimestamp(invalid), TimestampValidationError, invalid);
  }
});
