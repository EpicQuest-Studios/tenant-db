package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// MetadataSchemaSQL is the byte-exact tenant-db SQLite metadata schema v1
// shared with the TypeScript binding. It is intentionally internal-object only;
// application schema reconciliation never owns or migrates these objects.
const MetadataSchemaSQL = `CREATE TABLE IF NOT EXISTS _tenant_db_identity (
  singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
  namespace_id TEXT NOT NULL DEFAULT 'default',
  shard_id INTEGER NOT NULL,
  database_id TEXT NOT NULL,
  tenant_key TEXT,
  isolation TEXT NOT NULL CHECK (isolation IN ('sqlite-query','sqlite-database')),
  physical_shard_index INTEGER,
  lifecycle_generation INTEGER NOT NULL,
  metadata_version INTEGER NOT NULL CHECK (metadata_version = 1),
  created_at_unix_ms INTEGER NOT NULL,
  CHECK (
    (isolation = 'sqlite-database' AND tenant_key IS NOT NULL AND physical_shard_index IS NULL) OR
    (isolation = 'sqlite-query' AND tenant_key IS NULL AND physical_shard_index IS NOT NULL)
  )
);

CREATE TABLE IF NOT EXISTS _tenant_db_schema_state (
  singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
  schema_unit_id TEXT NOT NULL,
  target_schema_version INTEGER NOT NULL,
  applied_schema_version INTEGER,
  minimum_tolerated_schema_version INTEGER NOT NULL,
  schema_fingerprint TEXT,
  state TEXT NOT NULL CHECK (state IN (
    'pending','claimed','reconciling','verifying','current',
    'failed-retryable','failed-final','blocked'
  )),
  updated_at_unix_ms INTEGER NOT NULL
);`

// IdentityMetadata is the singleton owner identity embedded in every tenant-db
// SQLite image. All integer metadata is signed int64 in storage.
type IdentityMetadata struct {
	NamespaceID         string
	ShardID             uint32
	DatabaseID          core.DatabaseId
	TenantKey           *core.TenantKey
	Isolation           core.IsolationMode
	PhysicalShardIndex  *uint32
	LifecycleGeneration int64
	MetadataVersion     int64
	CreatedAtUnixMillis int64
}

// SchemaStateMetadata is the singleton schema-reconciliation state embedded in
// every tenant-db SQLite image.
type SchemaStateMetadata struct {
	SchemaUnitID                  core.SchemaUnitId
	TargetSchemaVersion           int64
	AppliedSchemaVersion          *int64
	MinimumToleratedSchemaVersion int64
	SchemaFingerprint             *core.SchemaFingerprint
	State                         string
	UpdatedAtUnixMillis           int64
}

func validateIdentityMetadata(identity IdentityMetadata) error {
	if strings.TrimSpace(identity.NamespaceID) == "" {
		return fmt.Errorf("namespace id must not be empty")
	}
	if err := core.ValidateVirtualShardId(identity.ShardID); err != nil {
		return err
	}
	if err := identity.DatabaseID.Validate(); err != nil {
		return err
	}
	if identity.MetadataVersion != TenantDBMetadataVersion {
		return fmt.Errorf("metadata version must be 1")
	}
	if identity.LifecycleGeneration < 1 {
		return fmt.Errorf("lifecycle generation must be positive")
	}
	switch identity.Isolation {
	case core.IsolationSQLiteDatabase:
		if identity.TenantKey == nil {
			return fmt.Errorf("tenant key is required for sqlite-database")
		}
		if err := identity.TenantKey.Validate(); err != nil {
			return err
		}
		if identity.PhysicalShardIndex != nil {
			return fmt.Errorf("physical shard index is forbidden for sqlite-database")
		}
	case core.IsolationSQLiteQuery:
		if identity.TenantKey != nil {
			return fmt.Errorf("tenant key is forbidden for sqlite-query")
		}
		if identity.PhysicalShardIndex == nil {
			return fmt.Errorf("physical shard index is required for sqlite-query")
		}
		if err := core.ValidatePhysicalShardIndex(*identity.PhysicalShardIndex); err != nil {
			return err
		}
	default:
		return fmt.Errorf("sqlite metadata isolation must be sqlite-query or sqlite-database")
	}
	return nil
}

// InitializeOrValidateMetadata creates metadata v1 exactly once or validates an
// existing matching incarnation. It never adopts a foreign or mismatched file.
func InitializeOrValidateMetadata(ctx context.Context, conn *sql.Conn, identity IdentityMetadata, schemaState SchemaStateMetadata) error {
	if err := validateIdentityMetadata(identity); err != nil {
		return err
	}
	if identity.CreatedAtUnixMillis == 0 {
		identity.CreatedAtUnixMillis = unixMillisNow()
	}
	if schemaState.State == "" {
		schemaState.State = "pending"
	}
	if schemaState.UpdatedAtUnixMillis == 0 {
		schemaState.UpdatedAtUnixMillis = identity.CreatedAtUnixMillis
	}
	existing, existingErr := ReadIdentityMetadata(ctx, conn)
	if existingErr == nil {
		if !identityMetadataEqual(existing, identity) {
			return metadataIdentityMismatchError("sqlite.metadata.initialize", existing, identity)
		}
		state, err := ReadSchemaStateMetadata(ctx, conn)
		if err != nil {
			return err
		}
		if state.SchemaUnitID != schemaState.SchemaUnitID {
			return fmt.Errorf("tenant-db schema unit mismatch")
		}
		return nil
	}
	if !errors.Is(existingErr, sql.ErrNoRows) && !isMissingMetadataTable(existingErr) {
		return existingErr
	}
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return classifyDriverError("sqlite.metadata.begin", err)
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
		}
	}()
	for _, statement := range strings.Split(MetadataSchemaSQL, ";") {
		statement = strings.TrimSpace(statement)
		if statement == "" {
			continue
		}
		if _, err := conn.ExecContext(ctx, statement); err != nil {
			return classifyDriverError("sqlite.metadata.create", err)
		}
	}
	var tenantKey any
	if identity.TenantKey != nil {
		tenantKey = string(*identity.TenantKey)
	}
	var physicalShard any
	if identity.PhysicalShardIndex != nil {
		physicalShard = int64(*identity.PhysicalShardIndex)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO _tenant_db_identity (
  singleton, namespace_id, shard_id, database_id, tenant_key, isolation,
  physical_shard_index, lifecycle_generation, metadata_version, created_at_unix_ms
) VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		identity.NamespaceID, int64(identity.ShardID), string(identity.DatabaseID), tenantKey,
		string(identity.Isolation), physicalShard, identity.LifecycleGeneration,
		identity.MetadataVersion, identity.CreatedAtUnixMillis); err != nil {
		return classifyDriverError("sqlite.metadata.identity.insert", err)
	}
	var applied any
	if schemaState.AppliedSchemaVersion != nil {
		applied = *schemaState.AppliedSchemaVersion
	}
	var fingerprint any
	if schemaState.SchemaFingerprint != nil {
		fingerprint = string(*schemaState.SchemaFingerprint)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO _tenant_db_schema_state (
  singleton, schema_unit_id, target_schema_version, applied_schema_version,
  minimum_tolerated_schema_version, schema_fingerprint, state, updated_at_unix_ms
) VALUES (1, ?, ?, ?, ?, ?, ?, ?)`,
		string(schemaState.SchemaUnitID), schemaState.TargetSchemaVersion, applied,
		schemaState.MinimumToleratedSchemaVersion, fingerprint, schemaState.State,
		schemaState.UpdatedAtUnixMillis); err != nil {
		return classifyDriverError("sqlite.metadata.schema_state.insert", err)
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		return classifyDriverError("sqlite.metadata.commit", err)
	}
	committed = true
	return ValidateMetadata(ctx, conn, &identity)
}

func metadataIdentityMismatchError(op string, embedded, expected IdentityMetadata) *core.Error {
	if embedded.TenantKey != nil && expected.TenantKey != nil && *embedded.TenantKey == *expected.TenantKey {
		return core.NewError(core.ErrorCodeDatabaseCorrupt, op, "tenant-db metadata identity mismatch", false)
	}
	return core.NewError(core.ErrorCodeOwnerMoved, op, "tenant-db metadata identity mismatch", false)
}

func isMissingMetadataTable(err error) bool {
	return err != nil && strings.Contains(strings.ToLower(err.Error()), "no such table")
}

func identityMetadataEqual(a, b IdentityMetadata) bool {
	if a.NamespaceID != b.NamespaceID || a.ShardID != b.ShardID || a.DatabaseID != b.DatabaseID ||
		a.Isolation != b.Isolation || a.LifecycleGeneration != b.LifecycleGeneration ||
		a.MetadataVersion != b.MetadataVersion {
		return false
	}
	if (a.TenantKey == nil) != (b.TenantKey == nil) {
		return false
	}
	if a.TenantKey != nil && *a.TenantKey != *b.TenantKey {
		return false
	}
	if (a.PhysicalShardIndex == nil) != (b.PhysicalShardIndex == nil) {
		return false
	}
	if a.PhysicalShardIndex != nil && *a.PhysicalShardIndex != *b.PhysicalShardIndex {
		return false
	}
	return true
}

// ValidateMetadata verifies application-independent metadata invariants and,
// when expected is supplied, exact database incarnation identity.
func ValidateMetadata(ctx context.Context, conn *sql.Conn, expected *IdentityMetadata) error {
	identity, err := ReadIdentityMetadata(ctx, conn)
	if err != nil {
		return err
	}
	if _, err := ReadSchemaStateMetadata(ctx, conn); err != nil {
		return err
	}
	if expected != nil && !identityMetadataEqual(identity, *expected) {
		return metadataIdentityMismatchError("sqlite.metadata.validate", identity, *expected)
	}
	return nil
}

// ReadIdentityMetadata reads the exactly-one identity singleton row.
func ReadIdentityMetadata(ctx context.Context, conn *sql.Conn) (IdentityMetadata, error) {
	var count int64
	if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM _tenant_db_identity").Scan(&count); err != nil {
		return IdentityMetadata{}, err
	}
	if count != 1 {
		return IdentityMetadata{}, fmt.Errorf("_tenant_db_identity must contain exactly one row, got %d", count)
	}
	var out IdentityMetadata
	var tenantKey sql.NullString
	var physicalInt sql.NullInt64
	var shardID int64
	var isolation string
	err := conn.QueryRowContext(ctx, `SELECT namespace_id, shard_id, database_id, tenant_key, isolation,
  physical_shard_index, lifecycle_generation, metadata_version, created_at_unix_ms
FROM _tenant_db_identity WHERE singleton = 1`).Scan(
		&out.NamespaceID, &shardID, &out.DatabaseID, &tenantKey, &isolation,
		&physicalInt, &out.LifecycleGeneration, &out.MetadataVersion, &out.CreatedAtUnixMillis)
	if err != nil {
		return IdentityMetadata{}, err
	}
	if shardID < 0 || shardID > int64(^uint32(0)) {
		return IdentityMetadata{}, fmt.Errorf("metadata shard_id out of range")
	}
	out.ShardID = uint32(shardID)
	if tenantKey.Valid {
		key := core.TenantKey(tenantKey.String)
		out.TenantKey = &key
	}
	out.Isolation = core.IsolationMode(isolation)
	if physicalInt.Valid {
		if physicalInt.Int64 < 0 || physicalInt.Int64 > int64(^uint32(0)) {
			return IdentityMetadata{}, fmt.Errorf("metadata physical_shard_index out of range")
		}
		v := uint32(physicalInt.Int64)
		out.PhysicalShardIndex = &v
	}
	if err := validateIdentityMetadata(out); err != nil {
		return IdentityMetadata{}, err
	}
	return out, nil
}

// ReadSchemaStateMetadata reads the exactly-one schema state singleton row.
func ReadSchemaStateMetadata(ctx context.Context, conn *sql.Conn) (SchemaStateMetadata, error) {
	var count int64
	if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM _tenant_db_schema_state").Scan(&count); err != nil {
		return SchemaStateMetadata{}, err
	}
	if count != 1 {
		return SchemaStateMetadata{}, fmt.Errorf("_tenant_db_schema_state must contain exactly one row, got %d", count)
	}
	var out SchemaStateMetadata
	var applied sql.NullInt64
	var fingerprint sql.NullString
	var schemaUnit string
	err := conn.QueryRowContext(ctx, `SELECT schema_unit_id, target_schema_version, applied_schema_version,
  minimum_tolerated_schema_version, schema_fingerprint, state, updated_at_unix_ms
FROM _tenant_db_schema_state WHERE singleton = 1`).Scan(
		&schemaUnit, &out.TargetSchemaVersion, &applied,
		&out.MinimumToleratedSchemaVersion, &fingerprint, &out.State, &out.UpdatedAtUnixMillis)
	if err != nil {
		return SchemaStateMetadata{}, err
	}
	out.SchemaUnitID = core.SchemaUnitId(schemaUnit)
	if applied.Valid {
		out.AppliedSchemaVersion = &applied.Int64
	}
	if fingerprint.Valid {
		fp := core.SchemaFingerprint(fingerprint.String)
		out.SchemaFingerprint = &fp
	}
	switch out.State {
	case "pending", "claimed", "reconciling", "verifying", "current", "failed-retryable", "failed-final", "blocked":
	default:
		return SchemaStateMetadata{}, fmt.Errorf("invalid schema state %q", out.State)
	}
	return out, nil
}

// WriteSchemaStateMetadata updates version state in one owner-scoped write
// transaction. It is intentionally separate from application DDL so a crash can
// distinguish applied-but-unrecorded convergence and safely rerun reconciliation.
func WriteSchemaStateMetadata(ctx context.Context, conn *sql.Conn, state SchemaStateMetadata) error {
	if state.UpdatedAtUnixMillis == 0 {
		state.UpdatedAtUnixMillis = unixMillisNow()
	}
	var applied any
	if state.AppliedSchemaVersion != nil {
		applied = *state.AppliedSchemaVersion
	}
	var fingerprint any
	if state.SchemaFingerprint != nil {
		fingerprint = string(*state.SchemaFingerprint)
	}
	result, err := conn.ExecContext(ctx, `UPDATE _tenant_db_schema_state SET
  target_schema_version = ?, applied_schema_version = ?, minimum_tolerated_schema_version = ?,
  schema_fingerprint = ?, state = ?, updated_at_unix_ms = ?
WHERE singleton = 1 AND schema_unit_id = ?`,
		state.TargetSchemaVersion, applied, state.MinimumToleratedSchemaVersion,
		fingerprint, state.State, state.UpdatedAtUnixMillis, string(state.SchemaUnitID))
	if err != nil {
		return classifyDriverError("sqlite.metadata.schema_state.update", err)
	}
	rows, err := result.RowsAffected()
	if err == nil && rows != 1 {
		return fmt.Errorf("schema state update affected %d rows", rows)
	}
	return nil
}

// OpenInitializedFile opens one tenant database file through the correctness
// profile and initializes/validates metadata before returning. Callers own the
// returned database handle; this helper is used by provisioning lanes rather
// than the serving handle cache.
func OpenInitializedFile(ctx context.Context, path string, cfg Config, identity IdentityMetadata, schemaState SchemaStateMetadata) (*sql.DB, error) {
	cfg = cfg.withDefaults()
	if err := prepareDatabaseDirectories(path); err != nil {
		return nil, err
	}
	db, err := openSQLDB(path, cfg)
	if err != nil {
		return nil, err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return nil, classifyDriverError("sqlite.open.conn", err)
	}
	if err := applyRequiredPragmas(ctx, conn, cfg, true); err != nil {
		_ = conn.Close()
		_ = db.Close()
		return nil, err
	}
	if err := InitializeOrValidateMetadata(ctx, conn, identity, schemaState); err != nil {
		_ = conn.Close()
		_ = db.Close()
		return nil, err
	}
	if err := conn.Close(); err != nil {
		_ = db.Close()
		return nil, err
	}
	for _, file := range sidecarPaths(path) {
		if st, err := os.Stat(file); err == nil && !st.IsDir() {
			_ = chmodRestrictive(file)
		}
	}
	return db, nil
}

func metadataTimeUnixMS(t time.Time) int64 { return t.UTC().UnixMilli() }
