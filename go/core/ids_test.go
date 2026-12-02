package core

import (
	"strings"
	"testing"
)

func TestParseTenantId(t *testing.T) {
	for _, valid := range []string{"a", "A-Z_09", strings.Repeat("x", 64)} {
		if _, err := ParseTenantId(valid); err != nil {
			t.Fatalf("%q: unexpected error %v", valid, err)
		}
	}
	for _, invalid := range []string{"", strings.Repeat("x", 65), "white space", "slash/tenant", "unicode-é", "."} {
		if _, err := ParseTenantId(invalid); err == nil {
			t.Fatalf("%q: expected rejection", invalid)
		}
	}
}

func TestUUIDv7AndDatabaseIdValidation(t *testing.T) {
	validUUID := "018f2f3a-7b1c-7d2e-8f4a-123456789abc"
	if _, err := ParseTenantKey(validUUID); err != nil {
		t.Fatalf("valid tenant key rejected: %v", err)
	}
	for _, invalid := range []string{
		"018F2F3A-7B1C-7D2E-8F4A-123456789ABC", // uppercase
		"018f2f3a-7b1c-6d2e-8f4a-123456789abc", // UUIDv6
		"018f2f3a-7b1c-7d2e-cf4a-123456789abc", // invalid variant
		"not-a-uuid",
	} {
		if _, err := ParseTenantKey(invalid); err == nil {
			t.Fatalf("%s: expected tenant key rejection", invalid)
		}
	}

	for _, valid := range []string{"sq-0", "sq-63", "dbt-0123456789abcdef0123456789abcdef"} {
		if err := ValidateDatabaseId(valid); err != nil {
			t.Fatalf("%s: unexpected database id rejection: %v", valid, err)
		}
	}
	if err := ValidateSQLiteDatabaseId("dbt-0123456789abcdef0123456789abcdef"); err != nil {
		t.Fatalf("valid sqlite database id rejected: %v", err)
	}
	for _, invalid := range []string{"Sq-1", "sq-", "sq-01", "dbt-0", "dbt-0123456789abcdef0123456789abcdeg"} {
		if err := ValidateSQLiteQueryDatabaseId(invalid); err == nil {
			t.Fatalf("%s: expected query id rejection", invalid)
		}
	}
}

func TestComputeVirtualShardVectors(t *testing.T) {
	vectors := []struct {
		tenant string
		shard  uint32
		phys   uint32
	}{
		{"tenant", 630, 39},
		{"Tenant_123", 520, 32},
		{"a", 458, 28},
	}
	for _, vector := range vectors {
		tenant, err := ParseTenantId(vector.tenant)
		if err != nil {
			t.Fatal(err)
		}
		shard, err := ComputeVirtualShard(tenant, 1024)
		if err != nil {
			t.Fatalf("ComputeVirtualShard(%q): %v", vector.tenant, err)
		}
		if shard != vector.shard {
			t.Fatalf("ComputeVirtualShard(%q)=%d want %d", vector.tenant, shard, vector.shard)
		}
		phys, err := ComputePhysicalShardIndex(shard, 16)
		if err != nil {
			t.Fatal(err)
		}
		if phys != vector.phys {
			t.Fatalf("ComputePhysicalShardIndex(%d)=%d want %d", shard, phys, vector.phys)
		}
		if got := SQLiteQueryDatabaseId(phys); got != DatabaseId("sq-"+decimalUint32(vector.phys)) {
			t.Fatalf("database id mismatch %s", got)
		}
	}
}

func TestComputeVirtualShardRejectsInvalidNamespaceShape(t *testing.T) {
	tenant, _ := ParseTenantId("tenant")
	for _, v := range []uint32{0, 255, 300, 4097, 8192} {
		if _, err := ComputeVirtualShard(tenant, v); err == nil {
			t.Fatalf("V=%d: expected rejection", v)
		}
	}
	for _, g := range []uint32{0, 3, 65} {
		if _, err := ComputePhysicalShardIndex(0, g); err == nil {
			t.Fatalf("G=%d: expected rejection", g)
		}
	}
}

func TestSchemaFingerprintValidation(t *testing.T) {
	valid := strings.Repeat("0123456789abcdef", 4)
	if err := ValidateSchemaFingerprint(valid); err != nil {
		t.Fatalf("valid fingerprint rejected: %v", err)
	}
	for _, invalid := range []string{"", strings.Repeat("a", 63), strings.Repeat("A", 64), strings.Repeat("g", 64)} {
		if err := ValidateSchemaFingerprint(invalid); err == nil {
			t.Fatalf("%q: expected rejection", invalid)
		}
	}
}

func TestValidateSchemaUnitIdStableForms(t *testing.T) {
	valid := []string{
		"sqlite-db/dbt-0123456789abcdef0123456789abcdef",
		"sqlite-shard/sq-39",
		"postgres-query/cluster-main",
		"postgres-schema/tenant_schema_1",
	}
	for _, value := range valid {
		if err := ValidateSchemaUnitId(value); err != nil {
			t.Errorf("valid schema unit id %q rejected: %v", value, err)
		}
	}
	invalid := []string{
		"", "random", "unknown/x", "sqlite-db/not-database-id", "sqlite-shard/sq-", "postgres-schema/", "postgres-query/has space",
		"postgres-schema/a\u0085b", "postgres-schema/a\ufeffb", "postgres-schema/a\u200bb", "postgres-schema/a\u2028b", "postgres-schema/a\u00adb", "postgres-schema/a\x00b",
	}
	for _, value := range invalid {
		if err := ValidateSchemaUnitId(value); err == nil {
			t.Errorf("invalid schema unit id %q accepted", value)
		}
	}
}
