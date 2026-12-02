import assert from "node:assert/strict";
import test from "node:test";
import {
  RecordValidationError,
  placementNamespaceCodec,
  retentionPolicyCodec,
  tenantDataInventoryCodec,
  tenantRecordCodec,
} from "../../src/core/index.js";

const tenantWireBase = {
  tenantId: "tenant-alpha",
  tenantKey: "019b8f3a-7c2d-7f3e-8a4b-1c2d3e4f5a6b",
  isolation: "sqlite-database",
  state: "active",
  namespaceId: "default",
  databaseId: "dbt-0123456789abcdef0123456789abcdef",
  shardId: 713,
  lifecycleGeneration: "1",
  createdAt: "2026-01-02T03:04:05.006Z",
  updatedAt: "2026-01-02T03:04:05.006Z",
  recordVersion: "1",
};

function omit<T extends Record<string, unknown>>(object: T, key: string): T {
  return Object.fromEntries(Object.entries(object).filter(([name]) => name !== key)) as T;
}

function validationReason(error: unknown): string | undefined {
  return error instanceof RecordValidationError ? error.reason : undefined;
}

test("TenantRecord cross-field post-validation enforces mode-specific required and forbidden fields", () => {
  const tenantBase = tenantRecordCodec.deserialize(tenantWireBase);
  assert.equal(tenantRecordCodec.deserialize(tenantRecordCodec.serialize(tenantBase)).databaseId, tenantBase.databaseId);
  const cases: Array<[Record<string, unknown>, string]> = [
    [omit(tenantWireBase, "tenantId"), "missing-field"],
    [{ ...tenantWireBase, shardId: 4096 }, "invalid-field-value"],
    [{ ...tenantWireBase, databaseId: "abc-def" }, "invalid-field-value"],
    [{ ...tenantWireBase, isolation: "postgres-query" }, "invalid-field-value"],
    [omit(tenantWireBase, "databaseId"), "missing-field"],
    [{ ...omit(tenantWireBase, "databaseId"), isolation: "sqlite-query" }, "missing-field"],
    [{ ...tenantWireBase, isolation: "postgres-schema", schemaName: "tenant_schema" }, "invalid-field-value"],
    [{ ...tenantWireBase, isolation: "sqlite-query", physicalShardIndex: 44 }, "invalid-field-value"],
    [{ ...tenantWireBase, isolation: "sqlite-database", physicalShardIndex: 44 }, "invalid-field-value"],
    [{ ...tenantWireBase, schemaName: "tenant_schema" }, "invalid-field-value"],
  ];
  for (const [wire, reason] of cases) {
    assert.throws(
      () => tenantRecordCodec.deserialize(wire),
      (error: unknown) => validationReason(error) === reason,
      JSON.stringify(wire),
    );
  }

  const erasedTombstone = tenantRecordCodec.deserialize({ ...omit(tenantWireBase, "tenantId"), state: "erased" });
  assert.equal(erasedTombstone.tenantId, undefined);
  assert.equal(tenantRecordCodec.serialize(erasedTombstone).state, "erased");
});

test("PlacementNamespace post-validation rejects non-power-of-two dimensions independently of range checks", () => {
  const validWire = {
    namespaceId: "default",
    virtualShardCount: 1024,
    queryPhysicalShardGroupSize: 16,
    hashAlgorithm: "sha256-first8be-mod-v",
    hashVersion: 1,
    state: "active",
    createdAt: "2026-01-02T03:04:05.006Z",
    recordVersion: "1",
  };
  const valid = placementNamespaceCodec.deserialize(validWire);
  assert.equal(placementNamespaceCodec.deserialize(placementNamespaceCodec.serialize(valid)).virtualShardCount, 1024);
  for (const dimensions of [
    { virtualShardCount: 768 },
    { virtualShardCount: 1000 },
    { queryPhysicalShardGroupSize: 3 },
    { queryPhysicalShardGroupSize: 48 },
  ]) {
    assert.throws(
      () => placementNamespaceCodec.deserialize({ ...validWire, ...dimensions }),
      (error: unknown) => validationReason(error) === "invalid-field-value",
    );
  }
});

test("TenantDataInventory codec enforces nested table member shape and types", () => {
  const validWire = {
    inventoryVersion: "inventory/v1",
    tables: [
      {
        table: "documents",
        tenantKeyColumn: "tenant_key",
        ownership: "tenant",
        includeInTenantExport: true,
        exportOrder: 0,
        eraseOrder: 1,
        foreignKeys: [],
        piiColumns: ["email_hash"],
      },
    ],
  };
  assert.deepEqual(tenantDataInventoryCodec.serialize(tenantDataInventoryCodec.deserialize(validWire)), validWire);
  const table = validWire.tables[0] as Record<string, unknown>;
  for (const [mutation, reason] of [
    ["missing", "missing-field"],
    ["empty", "invalid-field-value"],
    ["wrong-type", "invalid-field-type"],
  ] as const) {
    const mutatedTable = { ...table };
    if (mutation === "missing") delete mutatedTable.tenantKeyColumn;
    else if (mutation === "empty") mutatedTable.tenantKeyColumn = "";
    else mutatedTable.tenantKeyColumn = 0;
    assert.throws(
      () => tenantDataInventoryCodec.deserialize({ ...validWire, tables: [mutatedTable] }),
      (error: unknown) => validationReason(error) === reason,
      mutation,
    );
  }
  assert.throws(
    () => tenantDataInventoryCodec.deserialize({ ...validWire, tables: [{ ...table, ownership: "owner" }] }),
    (error: unknown) => validationReason(error) === "invalid-field-value",
  );
});

test("RetentionPolicy durations are typed and serialized as signed int64 nanosecond decimal strings", () => {
  const wirePolicy = {
    retentionClass: "standard",
    movementArtifactRetention: "86400000000000",
    quarantineRetention: "0",
    backupRetention: "9223372036854775807",
    archiveRetention: "-9223372036854775808",
    exportRetention: "1",
    downloadGrantTtl: "86400000000000",
    privacyTombstoneRetention: "0",
    requireExplicitProductionReview: true,
    recordVersion: "1",
  };
  const policy = retentionPolicyCodec.deserialize(wirePolicy);
  assert.equal(policy.movementArtifactRetention, 86400000000000n);
  assert.equal(typeof policy.downloadGrantTtl, "bigint");
  const wire = retentionPolicyCodec.serialize(policy);
  assert.equal(wire.movementArtifactRetention, "86400000000000");
  assert.equal(wire.backupRetention, "9223372036854775807");
  assert.equal(wire.archiveRetention, "-9223372036854775808");
  assert.throws(
    () => retentionPolicyCodec.deserialize({ ...wirePolicy, movementArtifactRetention: 86400000000000 }),
    (error: unknown) => validationReason(error) === "invalid-field-type",
  );
});
