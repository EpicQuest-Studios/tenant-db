package core

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strings"
	"time"
	"unicode"
)

// TenantId is the external opaque tenant identity. It is deliberately not a
// path, object-key, SQL-identifier, or metric-label-safe value.
type TenantId string

// TenantID is an idiomatic-Go alias for TenantId.
type TenantID = TenantId

// TenantKey is the pseudonymous tenant-incarnation key. Its canonical text
// form is a lowercase UUIDv7.
type TenantKey string

// DatabaseId is the safe internal database identity.
type DatabaseId string

// DatabaseID is an idiomatic-Go alias for DatabaseId.
type DatabaseID = DatabaseId

type InstanceId string
type InstanceID = InstanceId
type IncarnationId string
type IncarnationID = IncarnationId
type OperationId string
type OperationID = OperationId
type ArtifactId string
type ArtifactID = ArtifactId
type MovementId string
type MovementID = MovementId
type BatchId string
type BatchID = BatchId
type PlanId string
type PlanID = PlanId
type ExportId = ArtifactId
type ExportID = ExportId
type ErasureId string
type ErasureID = ErasureId
type GrantId string
type GrantID = GrantId
type FenceId string
type FenceID = FenceId
type SchemaUnitId string
type SchemaUnitID = SchemaUnitId

// OwnerEpoch is a store-generated fencing token scoped to one PlacementRecord.
type OwnerEpoch int64

// RecordVersion is a store-generated mutation version used for compare-and-swap.
type RecordVersion int64

// SchemaFingerprint is the lowercase hexadecimal SHA-256 attested by
// schema-reconciler. tenant-db validates form but treats semantics as opaque.
type SchemaFingerprint string

const (
	DefaultVirtualShardCount           = 1024
	MinVirtualShardCount               = 256
	MaxVirtualShardCount               = 4096
	MaxPhysicalShardIndex              = MaxVirtualShardCount - 1
	DefaultQueryPhysicalShardGroupSize = 16
	MinQueryPhysicalShardGroupSize     = 1
	MaxQueryPhysicalShardGroupSize     = 64
)

// NewUUIDv7 generates a lowercase canonical UUIDv7 using crypto/rand.
func NewUUIDv7() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	ms := uint64(time.Now().UnixMilli())
	b[0] = byte(ms >> 40)
	b[1] = byte(ms >> 32)
	b[2] = byte(ms >> 24)
	b[3] = byte(ms >> 16)
	b[4] = byte(ms >> 8)
	b[5] = byte(ms)
	b[6] = (b[6] & 0x0f) | 0x70
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}

// MustNewUUIDv7 is NewUUIDv7 for initialization paths where crypto/rand
// failure is correctly treated as fatal process corruption.
func MustNewUUIDv7() string {
	value, err := NewUUIDv7()
	if err != nil {
		panic(err)
	}
	return value
}

// NewTenantKey generates a new tenant-incarnation key.
func NewTenantKey() (TenantKey, error) {
	value, err := NewUUIDv7()
	return TenantKey(value), err
}

// NewOperationId generates a lifecycle operation identifier.
func NewOperationId() (OperationId, error) {
	value, err := NewUUIDv7()
	return OperationId(value), err
}

// NewFenceId generates a write/schema fence identifier.
func NewFenceId() (FenceId, error) {
	value, err := NewUUIDv7()
	return FenceId(value), err
}

// NewSQLiteDatabaseId generates the mandatory dbt-<32 lowercase hex> form.
func NewSQLiteDatabaseId() (DatabaseId, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return DatabaseId("dbt-" + hex.EncodeToString(b[:])), nil
}

// ParseTenantId validates and returns an external tenant identity.
func ParseTenantId(value string) (TenantId, error) {
	if len(value) < 1 || len(value) > 64 {
		return "", fmt.Errorf("tenant id length must be in [1,64]")
	}
	for _, r := range value {
		if (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			continue
		}
		return "", fmt.Errorf("tenant id contains invalid character %q", r)
	}
	return TenantId(value), nil
}

// ParseTenantID is an idiomatic-Go spelling of ParseTenantId.
func ParseTenantID(value string) (TenantId, error) { return ParseTenantId(value) }

// Validate implements canonical validation for TenantId.
func (v TenantId) Validate() error {
	_, err := ParseTenantId(string(v))
	return err
}

// ValidateTenantKey validates lowercase canonical UUIDv7 text.
func ValidateTenantKey(value string) error { return validateUUIDv7("tenant key", value) }

// ParseTenantKey validates and returns a TenantKey.
func ParseTenantKey(value string) (TenantKey, error) {
	if err := ValidateTenantKey(value); err != nil {
		return "", err
	}
	return TenantKey(value), nil
}

// Validate implements canonical validation for TenantKey.
func (v TenantKey) Validate() error { return ValidateTenantKey(string(v)) }

// ValidateDatabaseId validates the safe lowercase database identifier form.
func ValidateDatabaseId(value string) error {
	if len(value) < 3 || len(value) > 64 {
		return fmt.Errorf("database id length must be in [3,64]")
	}
	if value[0] < 'a' || value[0] > 'z' {
		return fmt.Errorf("database id must start with a lowercase ASCII letter")
	}
	for i := 1; i < len(value); i++ {
		c := value[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' {
			continue
		}
		return fmt.Errorf("database id contains invalid character %q", c)
	}
	return nil
}

// ValidateSQLiteDatabaseId validates the SQLite DATABASE generated form:
// dbt- plus exactly 32 lowercase hexadecimal characters.
func ValidateSQLiteDatabaseId(value string) error {
	if len(value) != 36 || !strings.HasPrefix(value, "dbt-") {
		return fmt.Errorf("sqlite database id must be dbt- plus 32 lowercase hex characters")
	}
	for i := 4; i < len(value); i++ {
		c := value[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return fmt.Errorf("sqlite database id suffix must be lowercase hexadecimal")
		}
	}
	return nil
}

// ValidateSQLiteQueryDatabaseId validates sq-<canonical decimal physical index>.
func ValidateSQLiteQueryDatabaseId(value string) error {
	if !strings.HasPrefix(value, "sq-") || len(value) <= 3 {
		return fmt.Errorf("sqlite query database id must be sq- plus decimal index")
	}
	digits := value[3:]
	if len(digits) > 1 && digits[0] == '0' {
		return fmt.Errorf("sqlite query database index must not have leading zeros")
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return fmt.Errorf("sqlite query database index must be decimal")
		}
	}
	return nil
}

// ParseDatabaseId validates and returns a DatabaseId.
func ParseDatabaseId(value string) (DatabaseId, error) {
	if err := ValidateDatabaseId(value); err != nil {
		return "", err
	}
	return DatabaseId(value), nil
}

// Validate implements canonical validation for DatabaseId.
func (v DatabaseId) Validate() error { return ValidateDatabaseId(string(v)) }

// ValidateSchemaFingerprint validates lowercase hexadecimal SHA-256 form.
func ValidateSchemaFingerprint(value string) error {
	if len(value) != 64 {
		return fmt.Errorf("schema fingerprint must be 64 lowercase hexadecimal characters")
	}
	for _, r := range value {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return fmt.Errorf("schema fingerprint must be lowercase hexadecimal")
		}
	}
	return nil
}

// ParseSchemaFingerprint validates and returns a SchemaFingerprint.
func ParseSchemaFingerprint(value string) (SchemaFingerprint, error) {
	if err := ValidateSchemaFingerprint(value); err != nil {
		return "", err
	}
	return SchemaFingerprint(value), nil
}

// Validate implements canonical validation for SchemaFingerprint.
func (v SchemaFingerprint) Validate() error { return ValidateSchemaFingerprint(string(v)) }

// ValidateUUIDv7 validates lowercase canonical UUIDv7 text.
func ValidateUUIDv7(value string) error { return validateUUIDv7("uuidv7", value) }

// ValidateUUIDv7Value implements validation for identifiers specified as UUIDv7.
func ValidateUUIDv7Value(value string) error { return validateUUIDv7("uuidv7", value) }

func validateUUIDv7(label, value string) error {
	if len(value) != 36 {
		return fmt.Errorf("%s must be 36-character canonical UUIDv7 text", label)
	}
	for _, pos := range [...]int{8, 13, 18, 23} {
		if value[pos] != '-' {
			return fmt.Errorf("%s has misplaced UUID hyphen at byte %d", label, pos)
		}
	}
	for i := 0; i < len(value); i++ {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			continue
		}
		c := value[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return fmt.Errorf("%s must use lowercase hexadecimal digits", label)
		}
	}
	if value[14] != '7' {
		return fmt.Errorf("%s must be UUID version 7", label)
	}
	if value[19] < '8' || value[19] > 'b' {
		return fmt.Errorf("%s must use the RFC 4122 variant", label)
	}
	return nil
}

func validateUUIDv7Type[T ~string](v T) error { return validateUUIDv7("identifier", string(v)) }

// Validate implements canonical validation for UUIDv7-based operation identifiers.
func (v OperationId) Validate() error { return validateUUIDv7Type(v) }
func (v ArtifactId) Validate() error  { return validateUUIDv7Type(v) }
func (v MovementId) Validate() error  { return validateUUIDv7Type(v) }
func (v BatchId) Validate() error     { return validateUUIDv7Type(v) }
func (v PlanId) Validate() error      { return validateUUIDv7Type(v) }
func (v ErasureId) Validate() error   { return validateUUIDv7Type(v) }
func (v GrantId) Validate() error     { return validateUUIDv7Type(v) }
func (v FenceId) Validate() error     { return validateUUIDv7Type(v) }

// ValidateVirtualShardId validates the namespace-independent wire bound for a
// VirtualShardId. Namespace-specific placement code must additionally enforce
// the tighter [0,V) bound for the namespace being used.
func ValidateVirtualShardId(value uint32) error {
	if value >= MaxVirtualShardCount {
		return fmt.Errorf("virtual shard id must be in [0,%d)", MaxVirtualShardCount)
	}
	return nil
}

func validateVirtualShardIdInt(value int) error {
	if value < 0 || value >= int(MaxVirtualShardCount) {
		return fmt.Errorf("virtual shard id must be in [0,%d)", MaxVirtualShardCount)
	}
	return nil
}

// ValidatePhysicalShardIndex validates the namespace-independent wire bound
// for a SQLite QUERY physical shard index. Namespace-specific code may impose
// the tighter [0,V/G) bound for its configured namespace.
func ValidatePhysicalShardIndex(value uint32) error {
	if value > MaxPhysicalShardIndex {
		return fmt.Errorf("physical shard index must be in [0,%d]", MaxPhysicalShardIndex)
	}
	return nil
}

func validatePhysicalShardIndexInt(value int) error {
	if value < 0 || value > int(MaxPhysicalShardIndex) {
		return fmt.Errorf("physical shard index must be in [0,%d]", MaxPhysicalShardIndex)
	}
	return nil
}

func validateNonEmptyString(label, value string) error {
	if value == "" {
		return fmt.Errorf("%s must not be empty", label)
	}
	return nil
}

func validateOptionalNonEmptyString(label string, value *string) error {
	if value != nil {
		return validateNonEmptyString(label, *value)
	}
	return nil
}

// Validate implements canonical validation for stable instance identities.
func (v InstanceId) Validate() error { return validateNonEmptyString("instance id", string(v)) }

// Validate implements canonical validation for process incarnation identities.
func (v IncarnationId) Validate() error { return validateNonEmptyString("incarnation id", string(v)) }

// ValidateVirtualShardCount validates the immutable namespace shard count V.
func ValidateVirtualShardCount(v uint32) error {
	if v < MinVirtualShardCount || v > MaxVirtualShardCount || !isPowerOfTwo(v) {
		return fmt.Errorf("virtual shard count must be a power of two in [%d,%d]", MinVirtualShardCount, MaxVirtualShardCount)
	}
	return nil
}

// ValidateQueryPhysicalShardGroupSize validates the immutable shard group size G.
func ValidateQueryPhysicalShardGroupSize(g uint32) error {
	if g < MinQueryPhysicalShardGroupSize || g > MaxQueryPhysicalShardGroupSize || !isPowerOfTwo(g) {
		return fmt.Errorf("query physical shard group size must be a power of two in [%d,%d]", MinQueryPhysicalShardGroupSize, MaxQueryPhysicalShardGroupSize)
	}
	return nil
}

func isPowerOfTwo(v uint32) bool { return v != 0 && (v&(v-1)) == 0 }

// ComputeVirtualShard implements sha256-first8be-mod-v: SHA-256 over the UTF-8
// TenantId, first eight digest bytes as an unsigned big-endian integer, modulo V.
func ComputeVirtualShard(tenantId TenantId, virtualShardCount uint32) (uint32, error) {
	if err := tenantId.Validate(); err != nil {
		return 0, err
	}
	if err := ValidateVirtualShardCount(virtualShardCount); err != nil {
		return 0, err
	}
	digest := sha256.Sum256([]byte(string(tenantId)))
	value := binary.BigEndian.Uint64(digest[:8])
	return uint32(value % uint64(virtualShardCount)), nil
}

// MustComputeVirtualShard is a convenience for tests and static deployment
// wiring where tenantId and virtualShardCount are already known valid.
func MustComputeVirtualShard(tenantId TenantId, virtualShardCount uint32) uint32 {
	shard, err := ComputeVirtualShard(tenantId, virtualShardCount)
	if err != nil {
		panic(err)
	}
	return shard
}

// ComputePhysicalShardIndex computes floor(shardId/G) for SQLite QUERY.
func ComputePhysicalShardIndex(shardId uint32, groupSize uint32) (uint32, error) {
	if err := ValidateQueryPhysicalShardGroupSize(groupSize); err != nil {
		return 0, err
	}
	return shardId / groupSize, nil
}

// SQLiteQueryDatabaseId returns sq-<decimal physicalShardIndex>.
func SQLiteQueryDatabaseId(physicalShardIndex uint32) DatabaseId {
	return DatabaseId("sq-" + decimalUint32(physicalShardIndex))
}

func decimalUint32(v uint32) string {
	if v == 0 {
		return "0"
	}
	var buf [10]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}

// SHA256Hex returns lowercase hexadecimal SHA-256 for byte slices. It is a
// small utility used by artifact tests and adapters; schema fingerprints remain
// schema-reconciler-attested values.
func SHA256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// LowerHexSHA256 reports whether value is lowercase hexadecimal SHA-256 text.
func LowerHexSHA256(value string) bool { return ValidateSchemaFingerprint(value) == nil }

// ValidateSchemaUnitId validates the stable forms fixed by SPEC.md §5.11.
// PostgreSQL reference/name suffixes are opaque here beyond being non-empty and
// free of whitespace/control characters; engine bindings own their detailed
// identifier grammar.
func ValidateSchemaUnitId(value string) error {
	parts := strings.Split(value, "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return fmt.Errorf("schema unit id must be one of sqlite-db/<databaseId>, sqlite-shard/<databaseId>, postgres-query/<clusterDatabaseRef>, or postgres-schema/<schemaName>")
	}
	prefix, suffix := parts[0], parts[1]
	switch prefix {
	case "sqlite-db":
		if err := ValidateSQLiteDatabaseId(suffix); err != nil {
			return fmt.Errorf("sqlite-db schema unit suffix: %w", err)
		}
	case "sqlite-shard":
		if err := ValidateSQLiteQueryDatabaseId(suffix); err != nil {
			return fmt.Errorf("sqlite-shard schema unit suffix: %w", err)
		}
	case "postgres-query", "postgres-schema":
		// The detailed PostgreSQL cluster/schema identifier rules belong to the
		// PostgreSQL binding. Phase 0 still rejects empty, whitespace-trimmed,
		// and control-character-bearing references at the portable boundary.
	default:
		return fmt.Errorf("schema unit id has unknown stable prefix %q", prefix)
	}
	for _, r := range suffix {
		if unicode.IsSpace(r) || unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
			return fmt.Errorf("schema unit id suffix must not contain whitespace, control, or format characters")
		}
	}
	return nil
}

// Validate implements canonical validation for SchemaUnitId.
func (v SchemaUnitId) Validate() error { return ValidateSchemaUnitId(string(v)) }
