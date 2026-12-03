package postgres

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

var postgresSchemaNamePattern = regexp.MustCompile(`^t_[0-9a-f]{32}$`)

// SchemaNameForTenantKey derives the central postgres-schema namespace. The
// input is already a pseudonymous canonical UUIDv7; raw external tenant input
// is never part of identifier construction.
func SchemaNameForTenantKey(key core.TenantKey) (string, error) {
	if err := key.Validate(); err != nil {
		return "", err
	}
	return "t_" + strings.ReplaceAll(string(key), "-", ""), nil
}

func ValidateSchemaName(name string) error {
	if !postgresSchemaNamePattern.MatchString(name) {
		return fmt.Errorf("postgres schema name must match ^t_[0-9a-f]{32}$")
	}
	return nil
}

// LifecycleAdvisoryLockKey is the canonical signed bigint key: first eight
// SHA-256 bytes over "tenantdb:lifecycle:"+tenantKey, interpreted big-endian.
func LifecycleAdvisoryLockKey(key core.TenantKey) (int64, error) {
	if err := key.Validate(); err != nil {
		return 0, err
	}
	digest := sha256.Sum256([]byte("tenantdb:lifecycle:" + string(key)))
	return int64(binary.BigEndian.Uint64(digest[:8])), nil
}

// QuoteIdentifier centrally quotes an already application-approved SQL
// identifier. It is deliberately not a tenant-input validator: NUL and empty
// identifiers are rejected and every double quote is doubled.
func QuoteIdentifier(identifier string) (string, error) {
	if identifier == "" || len(identifier) > 63 {
		return "", fmt.Errorf("SQL identifier length must be in [1,63] bytes")
	}
	if strings.IndexByte(identifier, 0) >= 0 {
		return "", fmt.Errorf("SQL identifier must not contain NUL")
	}
	return `"` + strings.ReplaceAll(identifier, `"`, `""`) + `"`, nil
}

func QuoteQualifiedIdentifier(schema, table string) (string, error) {
	qs, err := QuoteIdentifier(schema)
	if err != nil {
		return "", err
	}
	qt, err := QuoteIdentifier(table)
	if err != nil {
		return "", err
	}
	return qs + "." + qt, nil
}

// splitInventoryTable interprets inventory table names. Unqualified tenant
// tables live in the shared public schema in postgres-query mode; an explicitly
// qualified application schema is permitted only for application-managed SCHEMA
// inventory, never for attacker-controlled raw tenant input.
func splitInventoryTable(defaultSchema, table string) (string, string, error) {
	parts := strings.Split(table, ".")
	if len(parts) == 1 {
		if parts[0] == "" {
			return "", "", fmt.Errorf("inventory table must not be empty")
		}
		return defaultSchema, parts[0], nil
	}
	if len(parts) == 2 && parts[0] != "" && parts[1] != "" {
		return parts[0], parts[1], nil
	}
	return "", "", fmt.Errorf("inventory table %q is not a valid optionally-qualified identifier", table)
}

func deterministicIndexName(schema, table, tenantColumn string) string {
	base := "idx_" + table + "_" + tenantColumn
	if len(base) <= 55 {
		return base
	}
	sum := sha256.Sum256([]byte(schema + "." + table + "." + tenantColumn))
	return "idx_" + hex.EncodeToString(sum[:8]) + "_tenant"
}

func lifecycleStateError(op string, state core.TenantLifecycleState) error {
	switch state {
	case core.TenantProvisioning:
		return core.NewError(core.ErrorCodeTenantProvisioning, op, "tenant provisioning is incomplete", true)
	case core.TenantSuspended:
		return core.NewError(core.ErrorCodeTenantSuspended, op, "tenant is suspended", false)
	case core.TenantArchiving:
		return core.NewError(core.ErrorCodeTenantStateConflict, op, "tenant archive operation is in progress", true)
	case core.TenantArchived:
		return core.NewError(core.ErrorCodeTenantArchived, op, "tenant is archived", false)
	case core.TenantRestoring:
		return core.NewError(core.ErrorCodeTenantRestoring, op, "tenant restore is in progress", true)
	case core.TenantDeleting:
		return core.NewError(core.ErrorCodeTenantDeleting, op, "tenant deletion is in progress", false)
	case core.TenantDeleted, core.TenantPurging, core.TenantPurged:
		return core.NewError(core.ErrorCodeTenantDeleted, op, "tenant is deleted", false)
	case core.TenantErasing:
		return core.NewError(core.ErrorCodeTenantErasing, op, "tenant erasure is in progress", false)
	case core.TenantErased:
		return core.NewError(core.ErrorCodeTenantErased, op, "tenant is erased", false)
	case core.TenantActive:
		return nil
	default:
		return core.NewError(core.ErrorCodeTenantStateConflict, op, "tenant lifecycle state is invalid", false)
	}
}
