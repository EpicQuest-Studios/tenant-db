package sqlite

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

const RegistrySchemaVersion int64 = 1

// RegistrySchemaSQL is the canonical embedded control-plane registry migration v1.
// Rows carry canonical record JSON; key/state columns are indexes only and never
// a second authority. The same bytes are intended for the TypeScript binding.
const RegistrySchemaSQL = `CREATE TABLE IF NOT EXISTS _tenant_registry_metadata (
  singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
  registry_schema_version INTEGER NOT NULL CHECK (registry_schema_version = 1),
  created_at_unix_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS _tenant_registry_idempotency (
  scope TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  record_table TEXT NOT NULL,
  record_key TEXT NOT NULL,
  created_at_unix_ms INTEGER NOT NULL,
  PRIMARY KEY (scope, idempotency_key)
);
CREATE TABLE IF NOT EXISTS tenant_records (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_tenant_records_state ON tenant_records(state, record_key);
CREATE TABLE IF NOT EXISTS lifecycle_operations (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_lifecycle_operations_state ON lifecycle_operations(state, record_key);
CREATE TABLE IF NOT EXISTS artifact_records (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_artifact_records_state ON artifact_records(state, record_key);
CREATE TABLE IF NOT EXISTS download_grants (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_download_grants_state ON download_grants(state, record_key);
CREATE TABLE IF NOT EXISTS erasure_records (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_erasure_records_state ON erasure_records(state, record_key);
CREATE TABLE IF NOT EXISTS retention_policies (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS legal_holds (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_legal_holds_state ON legal_holds(state, record_key);
CREATE TABLE IF NOT EXISTS schema_units (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_schema_units_state ON schema_units(state, record_key);
CREATE TABLE IF NOT EXISTS placement_namespaces (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS shard_assignments (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_shard_assignments_state ON shard_assignments(state, record_key);
CREATE TABLE IF NOT EXISTS physical_shards (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_physical_shards_state ON physical_shards(state, record_key);
CREATE TABLE IF NOT EXISTS placements (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_placements_state ON placements(state, record_key);
CREATE TABLE IF NOT EXISTS movements (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_movements_state ON movements(state, record_key);
CREATE TABLE IF NOT EXISTS redistribution_plans (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS shard_movement_batches (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_shard_movement_batches_state ON shard_movement_batches(state, record_key);
CREATE TABLE IF NOT EXISTS instance_records (record_key TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_version INTEGER NOT NULL, state TEXT NOT NULL, updated_at_unix_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_instance_records_state ON instance_records(state, record_key);`

// EmbeddedStore is the single-process embedded/static TenantDirectory and
// OwnershipStore. It uses a local SQLite control-plane database, never tenant
// data tables, serialized BEGIN IMMEDIATE writes, WAL and synchronous=FULL.
type EmbeddedStore struct {
	db  *sql.DB
	mu  sync.Mutex
	cfg Config

	selfInstanceID  core.InstanceId
	selfIncarnation core.IncarnationId
}

// LocalRegistryConfig configures the durable local-multi-process control-plane
// registry. Self identity is optional for pure store use and required only by
// InstanceDirectory.Self. The registry file itself remains tenant-free local
// control-plane data.
type LocalRegistryConfig struct {
	Path            string
	SelfInstanceID  core.InstanceId
	SelfIncarnation core.IncarnationId
}

// OpenLocalRegistry opens the reference local SQLite registry used by the
// local-multi-process deployment profile. Independent processes may open the
// same path concurrently; SQLite BEGIN IMMEDIATE write transactions plus CAS
// versions provide cross-process serialization. It is never a tenant database.
func OpenLocalRegistry(ctx context.Context, cfg LocalRegistryConfig) (*EmbeddedStore, error) {
	store, err := openEmbeddedStore(ctx, cfg.Path)
	if err != nil {
		return nil, err
	}
	store.selfInstanceID = cfg.SelfInstanceID
	store.selfIncarnation = cfg.SelfIncarnation
	return store, nil
}

// LocalStore is a descriptive alias for the local SQLite control-plane registry.
// EmbeddedStore remains for source compatibility with the standalone profile.
type LocalStore = EmbeddedStore

func OpenEmbeddedStore(ctx context.Context, path string) (*EmbeddedStore, error) {
	return openEmbeddedStore(ctx, path)
}

func openEmbeddedStore(ctx context.Context, path string) (*EmbeddedStore, error) {
	ctx = contextOrBackground(ctx)
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("registry path must not be empty")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	cfg := DefaultConfig(filepath.Dir(path))
	db, err := openSQLDB(path, cfg)
	if err != nil {
		return nil, err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return nil, classifyDriverError("sqlite.registry.conn", err)
	}
	if err := execPragma(ctx, conn, "PRAGMA journal_mode = WAL"); err != nil {
		_ = conn.Close()
		_ = db.Close()
		return nil, err
	}
	if err := execPragma(ctx, conn, "PRAGMA synchronous = FULL"); err != nil {
		_ = conn.Close()
		_ = db.Close()
		return nil, err
	}
	if err := execPragma(ctx, conn, "PRAGMA busy_timeout = 5000"); err != nil {
		_ = conn.Close()
		_ = db.Close()
		return nil, err
	}
	for _, stmt := range strings.Split(RegistrySchemaSQL, ";") {
		if strings.TrimSpace(stmt) == "" {
			continue
		}
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			_ = conn.Close()
			_ = db.Close()
			return nil, err
		}
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO _tenant_registry_metadata(singleton,registry_schema_version,created_at_unix_ms)
 VALUES(1,1,?) ON CONFLICT(singleton) DO NOTHING`, time.Now().UnixMilli()); err != nil {
		_ = conn.Close()
		_ = db.Close()
		return nil, err
	}
	if err := execPragma(ctx, conn, "PRAGMA user_version = 1"); err != nil {
		_ = conn.Close()
		_ = db.Close()
		return nil, err
	}
	if err := conn.Close(); err != nil {
		_ = db.Close()
		return nil, err
	}
	_ = chmodRestrictive(path)
	return &EmbeddedStore{db: db, cfg: cfg}, nil
}

func (s *EmbeddedStore) Close(ctx context.Context) error {
	if err := core.ContextError("sqlite.registry.close", contextOrBackground(ctx).Err()); err != nil {
		return err
	}
	return s.db.Close()
}

func nowMS() time.Time { return time.Now().UTC().Truncate(time.Millisecond) }

func typedNotFound(code core.ErrorCode, op, message string) *core.Error {
	return core.WrapError(code, op, message, false, core.ErrRecordNotFound).WithBackend(core.ErrorBackendRegistry)
}

func casConflict(op string, version int64) *core.Error {
	return core.NewError(core.ErrorCodeRegistryConflict, op, "registry compare-and-swap conflict", true).
		WithBackend(core.ErrorBackendRegistry).WithRecordVersion(version)
}

func scanRecord[T any](rows *sql.Rows, out *[]T) error {
	for rows.Next() {
		var data string
		if err := rows.Scan(&data); err != nil {
			return err
		}
		var record T
		if err := json.Unmarshal([]byte(data), &record); err != nil {
			return err
		}
		*out = append(*out, record)
	}
	return rows.Err()
}

func loadRecord[T any](ctx context.Context, db *sql.DB, table, key string, notFound core.ErrorCode) (*T, error) {
	op := "sqlite.registry.load"
	var data string
	err := db.QueryRowContext(ctx, "SELECT record_json FROM "+table+" WHERE record_key = ?", key).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, typedNotFound(notFound, op, "registry record not found")
	}
	if err != nil {
		return nil, classifyDriverError(op, err)
	}
	var record T
	if err := json.Unmarshal([]byte(data), &record); err != nil {
		return nil, err
	}
	return &record, nil
}

func recordVersionOf(record any) int64 {
	v := reflect.ValueOf(record)
	if v.Kind() == reflect.Pointer {
		v = v.Elem()
	}
	if v.IsValid() {
		f := v.FieldByName("RecordVersion")
		if f.IsValid() && f.CanInt() {
			return f.Int()
		}
	}
	return 0
}

func stateOf(record any) string {
	v := reflect.ValueOf(record)
	if v.Kind() == reflect.Pointer {
		v = v.Elem()
	}
	if v.IsValid() {
		f := v.FieldByName("State")
		if f.IsValid() && f.Kind() == reflect.String {
			return f.String()
		}
	}
	return ""
}

func setRecordDefaults(record any) {
	v := reflect.ValueOf(record)
	if v.Kind() == reflect.Pointer {
		v = v.Elem()
	}
	if !v.IsValid() {
		return
	}
	now := nowMS()
	if f := v.FieldByName("RecordVersion"); f.IsValid() && f.CanSet() && f.Int() == 0 {
		f.SetInt(1)
	}
	if f := v.FieldByName("CreatedAt"); f.IsValid() && f.CanSet() && f.Type() == reflect.TypeOf(time.Time{}) && f.Interface().(time.Time).IsZero() {
		f.Set(reflect.ValueOf(now))
	}
	if f := v.FieldByName("UpdatedAt"); f.IsValid() && f.CanSet() && f.Type() == reflect.TypeOf(time.Time{}) {
		f.Set(reflect.ValueOf(now))
	}
}

func assignValue(field reflect.Value, value any) error {
	if !field.CanSet() {
		return fmt.Errorf("field is not assignable")
	}
	if value == nil {
		field.Set(reflect.Zero(field.Type()))
		return nil
	}
	if text, ok := value.(string); ok {
		switch field.Kind() {
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			parsed, err := strconv.ParseInt(text, 10, 64)
			if err != nil || field.OverflowInt(parsed) {
				return fmt.Errorf("integer evidence value is invalid")
			}
			field.SetInt(parsed)
			return nil
		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
			parsed, err := strconv.ParseUint(text, 10, 64)
			if err != nil || field.OverflowUint(parsed) {
				return fmt.Errorf("unsigned integer evidence value is invalid")
			}
			field.SetUint(parsed)
			return nil
		}
	}
	// Transition evidence is application-control-plane data represented through
	// canonical JSON. A JSON round-trip preserves alias types (ArtifactId,
	// TenantKey, copy-class strings), nested objects, string slices, pointers,
	// timestamps, and integer widths without duplicating the schema in
	// reflection code. Invalid/null canonical shapes fail closed here.
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	target := reflect.New(field.Type())
	if err := json.Unmarshal(data, target.Interface()); err != nil {
		return fmt.Errorf("evidence value does not match field type %s: %w", field.Type(), err)
	}
	field.Set(target.Elem())
	return nil
}

func applyTransition(record any, transition core.Transition) error {
	v := reflect.ValueOf(record)
	if v.Kind() != reflect.Pointer || v.IsNil() {
		return fmt.Errorf("record must be a non-nil pointer")
	}
	v = v.Elem()
	if f := v.FieldByName("State"); f.IsValid() && f.Kind() == reflect.String {
		if transition.ExpectedState != "" && f.String() != transition.ExpectedState {
			return core.NewError(core.ErrorCodeTenantStateConflict, "sqlite.registry.transition", "record state does not match transition expectation", true)
		}
		if transition.TargetState != "" {
			f.SetString(transition.TargetState)
		}
	}
	for i := 0; i < v.NumField(); i++ {
		fieldInfo := v.Type().Field(i)
		jsonName := strings.Split(fieldInfo.Tag.Get("json"), ",")[0]
		if jsonName == "" || jsonName == "-" {
			continue
		}
		if value, ok := transition.Evidence[jsonName]; ok {
			if err := assignValue(v.Field(i), value); err != nil {
				return fmt.Errorf("evidence.%s: %w", jsonName, err)
			}
		}
	}
	if f := v.FieldByName("UpdatedAt"); f.IsValid() && f.CanSet() && f.Type() == reflect.TypeOf(time.Time{}) {
		f.Set(reflect.ValueOf(nowMS()))
	}
	if f := v.FieldByName("RecordVersion"); f.IsValid() && f.CanInt() && f.CanSet() {
		f.SetInt(f.Int() + 1)
	}
	if op, ok := record.(*core.LifecycleOperationRecord); ok {
		switch op.State {
		case core.LifecycleOperationCompleted, core.LifecycleOperationFailed, core.LifecycleOperationCancelled:
			if op.CompletedAt == nil {
				now := nowMS()
				op.CompletedAt = &now
			}
		}
	}
	return nil
}

func encodeRecord(record any) (string, error) {
	data, err := json.Marshal(record)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func (s *EmbeddedStore) writeTx(ctx context.Context, fn func(*sql.Conn) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return classifyDriverError("sqlite.registry.tx.conn", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return classifyDriverError("sqlite.registry.tx.begin", err)
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
		}
	}()
	if err := fn(conn); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		return classifyDriverError("sqlite.registry.tx.commit", err)
	}
	committed = true
	return nil
}

func upsertSQL(table string) string {
	return "INSERT INTO " + table + "(record_key,record_json,record_version,state,updated_at_unix_ms) VALUES(?,?,?,?,?) " +
		"ON CONFLICT(record_key) DO UPDATE SET record_json=excluded.record_json,record_version=excluded.record_version,state=excluded.state,updated_at_unix_ms=excluded.updated_at_unix_ms"
}

func putRecord[T any](ctx context.Context, s *EmbeddedStore, table, key string, record *T) (*T, error) {
	setRecordDefaults(record)
	encoded, err := encodeRecord(record)
	if err != nil {
		return nil, err
	}
	err = s.writeTx(ctx, func(conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, upsertSQL(table), key, encoded, recordVersionOf(record), stateOf(record), time.Now().UnixMilli())
		return err
	})
	if err != nil {
		return nil, classifyDriverError("sqlite.registry.put", err)
	}
	return record, nil
}

func createRecord[T any](ctx context.Context, s *EmbeddedStore, table, key, scope, idempotencyKey string, record *T, validateUniqueness func(*sql.Conn, *T) error) (*T, error) {
	setRecordDefaults(record)
	encoded, err := encodeRecord(record)
	if err != nil {
		return nil, err
	}
	if idempotencyKey == "" {
		idempotencyKey = key
	}
	var result *T
	err = s.writeTx(ctx, func(conn *sql.Conn) error {
		var existingTable, existingKey string
		err := conn.QueryRowContext(ctx, "SELECT record_table,record_key FROM _tenant_registry_idempotency WHERE scope=? AND idempotency_key=?", scope, idempotencyKey).Scan(&existingTable, &existingKey)
		if err == nil {
			var data string
			if err := conn.QueryRowContext(ctx, "SELECT record_json FROM "+existingTable+" WHERE record_key=?", existingKey).Scan(&data); err != nil {
				return err
			}
			var existing T
			if err := json.Unmarshal([]byte(data), &existing); err != nil {
				return err
			}
			result = &existing
			return errIdempotentHit
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if validateUniqueness != nil {
			if err := validateUniqueness(conn, record); err != nil {
				return err
			}
		}
		if _, err := conn.ExecContext(ctx, "INSERT INTO "+table+"(record_key,record_json,record_version,state,updated_at_unix_ms) VALUES(?,?,?,?,?)",
			key, encoded, recordVersionOf(record), stateOf(record), time.Now().UnixMilli()); err != nil {
			return err
		}
		_, err = conn.ExecContext(ctx, "INSERT INTO _tenant_registry_idempotency(scope,idempotency_key,record_table,record_key,created_at_unix_ms) VALUES(?,?,?,?,?)",
			scope, idempotencyKey, table, key, time.Now().UnixMilli())
		return err
	})
	if errors.Is(err, errIdempotentHit) {
		return result, nil
	}
	if err != nil {
		return nil, classifyDriverError("sqlite.registry.create", err)
	}
	return record, nil
}

var errIdempotentHit = errors.New("idempotent registry hit")

func casRecord[T any](ctx context.Context, s *EmbeddedStore, table, key string, expected int64, transition core.Transition, notFound core.ErrorCode) (*T, error) {
	return casRecordWithValidation[T](ctx, s, table, key, expected, transition, notFound, nil)
}

func casRecordWithValidation[T any](ctx context.Context, s *EmbeddedStore, table, key string, expected int64, transition core.Transition, notFound core.ErrorCode, validate func(*T) error) (*T, error) {
	var updated *T
	err := s.writeTx(ctx, func(conn *sql.Conn) error {
		var data string
		err := conn.QueryRowContext(ctx, "SELECT record_json FROM "+table+" WHERE record_key=?", key).Scan(&data)
		if errors.Is(err, sql.ErrNoRows) {
			return typedNotFound(notFound, "sqlite.registry.cas", "registry record not found")
		}
		if err != nil {
			return err
		}
		var record T
		if err := json.Unmarshal([]byte(data), &record); err != nil {
			return err
		}
		if recordVersionOf(&record) != expected {
			return casConflict("sqlite.registry.cas", recordVersionOf(&record))
		}
		if err := applyTransition(&record, transition); err != nil {
			return err
		}
		if validate != nil {
			if err := validate(&record); err != nil {
				return err
			}
		}
		encoded, err := encodeRecord(&record)
		if err != nil {
			return err
		}
		result, err := conn.ExecContext(ctx, "UPDATE "+table+" SET record_json=?,record_version=?,state=?,updated_at_unix_ms=? WHERE record_key=? AND record_version=?",
			encoded, recordVersionOf(&record), stateOf(&record), time.Now().UnixMilli(), key, expected)
		if err != nil {
			return err
		}
		rows, _ := result.RowsAffected()
		if rows != 1 {
			return casConflict("sqlite.registry.cas", expected)
		}
		updated = &record
		return nil
	})
	if err != nil {
		return nil, err
	}
	return updated, nil
}

func listRecords[T any](ctx context.Context, db *sql.DB, table string, keep func(*T) bool, page core.PageRequest) (*core.Page[T], error) {
	page, err := core.NormalizePageRequest(page)
	if err != nil {
		return nil, err
	}
	query := "SELECT record_json FROM " + table + " ORDER BY record_key"
	args := []any{}
	if page.Cursor != "" {
		cursor, err := base64.RawURLEncoding.DecodeString(page.Cursor)
		if err != nil {
			return nil, fmt.Errorf("invalid opaque page cursor")
		}
		query = "SELECT record_json FROM " + table + " WHERE record_key > ? ORDER BY record_key"
		args = append(args, string(cursor))
	}
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, classifyDriverError("sqlite.registry.list", err)
	}
	defer rows.Close()
	var all []T
	if err := scanRecord(rows, &all); err != nil {
		return nil, err
	}
	matches := make([]T, 0, len(all))
	for i := range all {
		if keep == nil || keep(&all[i]) {
			matches = append(matches, all[i])
		}
	}
	items := matches
	next := ""
	if len(matches) > *page.Limit {
		items = matches[:*page.Limit]
		// Cursor construction is table-specific through recordKeyOf reflection.
		next = base64.RawURLEncoding.EncodeToString([]byte(recordKeyOf(table, &items[len(items)-1])))
	}
	return &core.Page[T]{Items: items, NextCursor: next}, nil
}

func recordKeyOf(table string, record any) string {
	v := reflect.ValueOf(record)
	if v.Kind() == reflect.Pointer {
		v = v.Elem()
	}
	if !v.IsValid() {
		return ""
	}
	name := map[string]string{
		"tenant_records":         "TenantKey",
		"lifecycle_operations":   "OperationId",
		"artifact_records":       "ArtifactId",
		"download_grants":        "GrantId",
		"erasure_records":        "ErasureId",
		"retention_policies":     "RetentionClass",
		"legal_holds":            "LegalHoldId",
		"schema_units":           "SchemaUnitId",
		"placement_namespaces":   "NamespaceId",
		"placements":             "DatabaseId",
		"movements":              "MovementId",
		"redistribution_plans":   "PlanId",
		"shard_movement_batches": "BatchId",
	}[table]
	if name != "" {
		if f := v.FieldByName(name); f.IsValid() {
			if f.Kind() == reflect.String {
				return f.String()
			}
			if f.Kind() == reflect.Pointer && !f.IsNil() && f.Elem().Kind() == reflect.String {
				return f.Elem().String()
			}
		}
	}
	if f := v.FieldByName("ShardId"); f.IsValid() {
		ns := v.FieldByName("NamespaceId")
		return ns.String() + "/" + strconv.FormatInt(f.Int(), 10)
	}
	if f := v.FieldByName("PhysicalShardIndex"); f.IsValid() {
		ns := v.FieldByName("NamespaceId")
		return ns.String() + "/" + strconv.FormatInt(f.Int(), 10)
	}
	return ""
}

func matchStrings[T ~string](value T, values []T) bool {
	if len(values) == 0 {
		return true
	}
	for _, candidate := range values {
		if value == candidate {
			return true
		}
	}
	return false
}

// --- TenantDirectory -------------------------------------------------------

func (s *EmbeddedStore) GetTenantByID(ctx context.Context, tenantID core.TenantId) (*core.TenantRecord, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT record_json FROM tenant_records ORDER BY record_key")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var records []core.TenantRecord
	if err := scanRecord(rows, &records); err != nil {
		return nil, err
	}
	for i := range records {
		if records[i].TenantId != nil && *records[i].TenantId == tenantID {
			return &records[i], nil
		}
	}
	return nil, typedNotFound(core.ErrorCodeTenantNotFound, "sqlite.registry.tenant.get", "tenant not found")
}

func (s *EmbeddedStore) GetTenantByKey(ctx context.Context, tenantKey core.TenantKey) (*core.TenantRecord, error) {
	return loadRecord[core.TenantRecord](ctx, s.db, "tenant_records", string(tenantKey), core.ErrorCodeTenantNotFound)
}

func (s *EmbeddedStore) CreateTenant(ctx context.Context, record core.TenantRecord, idempotencyKey string) (*core.TenantRecord, error) {
	if err := record.Validate(); err != nil {
		return nil, err
	}
	scope := "provision"
	if record.TenantId != nil {
		scope += ":" + string(*record.TenantId)
	}
	created, err := createRecord(ctx, s, "tenant_records", string(record.TenantKey), scope, idempotencyKey, &record, func(conn *sql.Conn, candidate *core.TenantRecord) error {
		if candidate.TenantId == nil {
			return fmt.Errorf("tenantId is required")
		}
		rows, err := conn.QueryContext(ctx, "SELECT record_json FROM tenant_records")
		if err != nil {
			return err
		}
		defer rows.Close()
		var records []core.TenantRecord
		if err := scanRecord(rows, &records); err != nil {
			return err
		}
		for _, existing := range records {
			if existing.TenantId != nil && *existing.TenantId == *candidate.TenantId && existing.State != core.TenantPurged && existing.State != core.TenantErased {
				return core.NewError(core.ErrorCodeTenantStateConflict, "sqlite.registry.tenant.create", "a nonterminal tenant incarnation already exists", false)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := core.FireCrashFaultPoint("store.createTenant.after"); err != nil {
		return nil, err
	}
	return created, nil
}

func (s *EmbeddedStore) CompareAndSwapTenant(ctx context.Context, tenantKey core.TenantKey, expected int64, transition core.Transition) (*core.TenantRecord, error) {
	if transition.TargetState == string(core.TenantDeleted) {
		if err := core.FireCrashFaultPoint("store.compareAndSwapTenant.before.deleted"); err != nil {
			return nil, err
		}
	}
	record, err := casRecord[core.TenantRecord](ctx, s, "tenant_records", string(tenantKey), expected, transition, core.ErrorCodeTenantNotFound)
	if err != nil {
		return nil, err
	}
	if transition.TargetState == string(core.TenantDeleted) {
		if err := core.FireCrashFaultPoint("store.compareAndSwapTenant.after.deleted"); err != nil {
			return nil, err
		}
	}
	return record, nil
}

func (s *EmbeddedStore) ListTenants(ctx context.Context, filter core.TenantFilter, page core.PageRequest) (*core.Page[core.TenantRecord], error) {
	return listRecords(ctx, s.db, "tenant_records", func(r *core.TenantRecord) bool {
		if filter.TenantKey != nil && r.TenantKey != *filter.TenantKey {
			return false
		}
		if filter.Isolation != nil && r.Isolation != *filter.Isolation {
			return false
		}
		if filter.NamespaceId != nil && (r.NamespaceId == nil || *r.NamespaceId != *filter.NamespaceId) {
			return false
		}
		if !filter.IncludeTombstones && (r.State == core.TenantPurged || r.State == core.TenantErased) {
			return false
		}
		return matchStrings(r.State, filter.States)
	}, page)
}

func (s *EmbeddedStore) CreateLifecycleOperation(ctx context.Context, record core.LifecycleOperationRecord, idem string) (*core.LifecycleOperationRecord, error) {
	created, err := createRecord(ctx, s, "lifecycle_operations", string(record.OperationId), string(record.Kind)+":"+string(record.TenantKey), idem, &record, nil)
	if err != nil {
		return nil, err
	}
	if record.Kind == core.LifecycleOperationProvision {
		if err := core.FireCrashFaultPoint("store.createLifecycleOperation.after.provision"); err != nil {
			return nil, err
		}
	}
	return created, nil
}
func (s *EmbeddedStore) GetLifecycleOperation(ctx context.Context, id core.OperationId) (*core.LifecycleOperationRecord, error) {
	return loadRecord[core.LifecycleOperationRecord](ctx, s.db, "lifecycle_operations", string(id), core.ErrorCodeTenantNotFound)
}
func (s *EmbeddedStore) CompareAndSwapLifecycleOperation(ctx context.Context, id core.OperationId, expected int64, tr core.Transition) (*core.LifecycleOperationRecord, error) {
	return casRecord[core.LifecycleOperationRecord](ctx, s, "lifecycle_operations", string(id), expected, tr, core.ErrorCodeTenantNotFound)
}
func (s *EmbeddedStore) ListLifecycleOperations(ctx context.Context, filter core.LifecycleOperationFilter, page core.PageRequest) (*core.Page[core.LifecycleOperationRecord], error) {
	return listRecords(ctx, s.db, "lifecycle_operations", func(r *core.LifecycleOperationRecord) bool {
		if filter.TenantKey != nil && r.TenantKey != *filter.TenantKey {
			return false
		}
		return matchStrings(r.Kind, filter.Kinds) && matchStrings(r.State, filter.States)
	}, page)
}

func (s *EmbeddedStore) PutArtifactRecord(ctx context.Context, record core.ArtifactRecord) (*core.ArtifactRecord, error) {
	if record.Purpose == core.ArtifactPurposeArchive {
		if err := core.FireCrashFaultPoint("store.putArtifactRecord.before.archive"); err != nil {
			return nil, err
		}
	}
	put, err := putRecord(ctx, s, "artifact_records", string(record.ArtifactId), &record)
	if err != nil {
		return nil, err
	}
	if record.Purpose == core.ArtifactPurposeArchive {
		if err := core.FireCrashFaultPoint("store.putArtifactRecord.after.archive"); err != nil {
			return nil, err
		}
	}
	return put, nil
}
func (s *EmbeddedStore) GetArtifactRecord(ctx context.Context, id core.ArtifactId) (*core.ArtifactRecord, error) {
	return loadRecord[core.ArtifactRecord](ctx, s.db, "artifact_records", string(id), core.ErrorCodeArtifactNotFound)
}
func (s *EmbeddedStore) CompareAndSwapArtifact(ctx context.Context, id core.ArtifactId, expected int64, tr core.Transition) (*core.ArtifactRecord, error) {
	return casRecord[core.ArtifactRecord](ctx, s, "artifact_records", string(id), expected, tr, core.ErrorCodeArtifactNotFound)
}
func (s *EmbeddedStore) ListArtifacts(ctx context.Context, filter core.ArtifactFilter, page core.PageRequest) (*core.Page[core.ArtifactRecord], error) {
	return listRecords(ctx, s.db, "artifact_records", func(r *core.ArtifactRecord) bool {
		if filter.TenantKey != nil && (r.TenantKey == nil || *r.TenantKey != *filter.TenantKey) {
			return false
		}
		if filter.DatabaseId != nil && (r.DatabaseId == nil || *r.DatabaseId != *filter.DatabaseId) {
			return false
		}
		return matchStrings(r.Purpose, filter.Purposes) && matchStrings(r.State, filter.States)
	}, page)
}

func (s *EmbeddedStore) CreateDownloadGrant(ctx context.Context, record core.DownloadGrant, idem string) (*core.DownloadGrant, error) {
	return createRecord(ctx, s, "download_grants", string(record.GrantId), "download-grant:"+string(record.TenantKey), idem, &record, nil)
}
func (s *EmbeddedStore) GetDownloadGrant(ctx context.Context, id core.GrantId) (*core.DownloadGrant, error) {
	return loadRecord[core.DownloadGrant](ctx, s.db, "download_grants", string(id), core.ErrorCodeExportNotFound)
}
func (s *EmbeddedStore) CompareAndSwapDownloadGrant(ctx context.Context, id core.GrantId, expected int64, tr core.Transition) (*core.DownloadGrant, error) {
	return casRecord[core.DownloadGrant](ctx, s, "download_grants", string(id), expected, tr, core.ErrorCodeExportNotFound)
}
func (s *EmbeddedStore) ListDownloadGrants(ctx context.Context, filter core.DownloadGrantFilter, page core.PageRequest) (*core.Page[core.DownloadGrant], error) {
	return listRecords(ctx, s.db, "download_grants", func(r *core.DownloadGrant) bool {
		if filter.TenantKey != nil && r.TenantKey != *filter.TenantKey {
			return false
		}
		if filter.ExportId != nil && r.ExportId != *filter.ExportId {
			return false
		}
		return matchStrings(r.State, filter.States)
	}, page)
}

func (s *EmbeddedStore) PutErasureRecord(ctx context.Context, record core.ErasureRecord, idem string) (*core.ErasureRecord, error) {
	if err := core.FireCrashFaultPoint("store.putErasureRecord.before"); err != nil {
		return nil, err
	}
	created, err := createRecord(ctx, s, "erasure_records", string(record.ErasureId), "erasure", idem, &record, nil)
	if err != nil {
		return nil, err
	}
	if err := core.FireCrashFaultPoint("store.putErasureRecord.after"); err != nil {
		return nil, err
	}
	return created, nil
}
func (s *EmbeddedStore) GetErasureRecord(ctx context.Context, id core.ErasureId) (*core.ErasureRecord, error) {
	return loadRecord[core.ErasureRecord](ctx, s.db, "erasure_records", string(id), core.ErrorCodeTenantNotFound)
}
func (s *EmbeddedStore) CompareAndSwapErasure(ctx context.Context, id core.ErasureId, expected int64, tr core.Transition) (*core.ErasureRecord, error) {
	return casRecord[core.ErasureRecord](ctx, s, "erasure_records", string(id), expected, tr, core.ErrorCodeTenantNotFound)
}
func (s *EmbeddedStore) ListErasureTombstones(ctx context.Context, filter core.ErasureFilter, page core.PageRequest) (*core.Page[core.ErasureRecord], error) {
	return listRecords(ctx, s.db, "erasure_records", func(r *core.ErasureRecord) bool {
		if filter.TenantKey != nil && (r.TenantKey == nil || *r.TenantKey != *filter.TenantKey) {
			return false
		}
		return matchStrings(r.Scope, filter.Scopes) && matchStrings(r.State, filter.States)
	}, page)
}

func (s *EmbeddedStore) GetRetentionPolicy(ctx context.Context, class string) (*core.RetentionPolicy, error) {
	return loadRecord[core.RetentionPolicy](ctx, s.db, "retention_policies", class, core.ErrorCodeTenantNotFound)
}
func (s *EmbeddedStore) PutRetentionPolicy(ctx context.Context, policy core.RetentionPolicy) (*core.RetentionPolicy, error) {
	return putRecord(ctx, s, "retention_policies", policy.RetentionClass, &policy)
}
func (s *EmbeddedStore) PutLegalHold(ctx context.Context, hold core.LegalHold) (*core.LegalHold, error) {
	return putRecord(ctx, s, "legal_holds", hold.LegalHoldId, &hold)
}
func (s *EmbeddedStore) GetLegalHold(ctx context.Context, id string) (*core.LegalHold, error) {
	return loadRecord[core.LegalHold](ctx, s.db, "legal_holds", id, core.ErrorCodeLegalHoldActive)
}
func (s *EmbeddedStore) ListLegalHolds(ctx context.Context, filter core.LegalHoldFilter, page core.PageRequest) (*core.Page[core.LegalHold], error) {
	return listRecords(ctx, s.db, "legal_holds", func(r *core.LegalHold) bool {
		if filter.TenantKey != nil && (r.TenantKey == nil || *r.TenantKey != *filter.TenantKey) {
			return false
		}
		return matchStrings(r.State, filter.States)
	}, page)
}
func (s *EmbeddedStore) CompareAndSwapLegalHold(ctx context.Context, id string, expected int64, tr core.Transition) (*core.LegalHold, error) {
	return casRecord[core.LegalHold](ctx, s, "legal_holds", id, expected, tr, core.ErrorCodeLegalHoldActive)
}

func (s *EmbeddedStore) GetSchemaUnit(ctx context.Context, id core.SchemaUnitId) (*core.SchemaUnitRecord, error) {
	return loadRecord[core.SchemaUnitRecord](ctx, s.db, "schema_units", string(id), core.ErrorCodeMigrationFailed)
}
func (s *EmbeddedStore) PutSchemaUnit(ctx context.Context, record core.SchemaUnitRecord) (*core.SchemaUnitRecord, error) {
	return putRecord(ctx, s, "schema_units", string(record.SchemaUnitId), &record)
}
func (s *EmbeddedStore) CompareAndSwapSchemaUnit(ctx context.Context, id core.SchemaUnitId, expected int64, tr core.Transition) (*core.SchemaUnitRecord, error) {
	return casRecord[core.SchemaUnitRecord](ctx, s, "schema_units", string(id), expected, tr, core.ErrorCodeMigrationFailed)
}
func (s *EmbeddedStore) ListSchemaUnits(ctx context.Context, filter core.SchemaUnitFilter, page core.PageRequest) (*core.Page[core.SchemaUnitRecord], error) {
	return listRecords(ctx, s.db, "schema_units", func(r *core.SchemaUnitRecord) bool {
		if filter.Engine != nil && r.Engine != *filter.Engine {
			return false
		}
		if filter.Scope != nil && r.Scope != *filter.Scope {
			return false
		}
		return matchStrings(r.State, filter.States)
	}, page)
}
