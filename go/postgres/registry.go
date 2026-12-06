package postgres

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// RegistrySchemaVersion is the canonical multi-machine control-plane registry
// schema contract shared byte-for-byte at the PostgreSQL storage boundary with
// the TypeScript reference implementation. Logical record types live in
// canonical_records; row locks plus SQL CAS provide cross-language atomicity.
const RegistrySchemaVersion int64 = 1
const RegistrySchemaName = "tenantdb_registry"

var registryTableNames = []string{
	"tenant_records", "lifecycle_operations", "artifact_records", "download_grants",
	"erasure_records", "retention_policies", "legal_holds", "schema_units",
	"placement_namespaces", "shard_assignments", "physical_shards", "placements",
	"movements", "redistribution_plans", "shard_movement_batches", "instance_records",
}

func registrySchemaDDL() []string {
	return []string{
		`CREATE SCHEMA IF NOT EXISTS tenantdb_registry`,
		`CREATE TABLE IF NOT EXISTS tenantdb_registry.registry_meta (
			singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
			schema_version integer NOT NULL,
			created_at timestamptz NOT NULL DEFAULT now(),
			updated_at timestamptz NOT NULL DEFAULT now()
		)`,
		`INSERT INTO tenantdb_registry.registry_meta(singleton,schema_version) VALUES(true,1)
			ON CONFLICT (singleton) DO NOTHING`,
		`CREATE TABLE IF NOT EXISTS tenantdb_registry.canonical_records (
			record_table text NOT NULL,
			record_key text NOT NULL,
			document jsonb NOT NULL,
			record_version bigint NOT NULL CHECK (record_version > 0),
			created_at timestamptz NOT NULL DEFAULT now(),
			updated_at timestamptz NOT NULL DEFAULT now(),
			PRIMARY KEY(record_table,record_key)
		)`,
		`CREATE TABLE IF NOT EXISTS tenantdb_registry.idempotency_keys (
			scope text NOT NULL,
			idempotency_key text NOT NULL,
			record_table text NOT NULL,
			record_key text NOT NULL,
			created_at_unix_ms bigint NOT NULL,
			created_at timestamptz NOT NULL DEFAULT now(),
			PRIMARY KEY(scope,idempotency_key)
		)`,
		// One tenantId may have many historical purged/erased incarnations, but at
		// most one nonterminal incarnation. This partial unique index is part of
		// the canonical cross-language registry contract, not a Go-local detail.
		`CREATE UNIQUE INDEX IF NOT EXISTS canonical_records_tenant_incarnation_idx
			ON tenantdb_registry.canonical_records ((document->>'tenantId'))
			WHERE record_table = 'tenant_records' AND document->>'tenantId' IS NOT NULL AND document->>'state' NOT IN ('purged','erased')`,
		`CREATE INDEX IF NOT EXISTS canonical_records_placements_barrier_idx
			ON tenantdb_registry.canonical_records ((document->>'activationBarrierBatchId'))
			WHERE record_table = 'placements' AND document->>'activationBarrierBatchId' IS NOT NULL`,
		`CREATE INDEX IF NOT EXISTS canonical_records_movements_database_idx
			ON tenantdb_registry.canonical_records ((document->>'databaseId'))
			WHERE record_table = 'movements' AND document->>'databaseId' IS NOT NULL`,
	}
}

// InstallRegistrySchema installs the canonical registry schema. It is safe to
// run repeatedly and never drops or rewrites existing control-plane records.
func InstallRegistrySchema(ctx context.Context, connURL string) error {
	conn, err := pgx.Connect(ctx, connURL)
	if err != nil {
		return classifyPGError("postgres.registry.connect", err)
	}
	defer conn.Close(context.Background())
	tx, err := conn.Begin(ctx)
	if err != nil {
		return classifyPGError("postgres.registry.schema.begin", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(context.Background())
		}
	}()
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, RegistrySchemaName); err != nil {
		return classifyPGError("postgres.registry.schema.lock", err)
	}
	for _, statement := range registrySchemaDDL() {
		if _, err := tx.Exec(ctx, statement); err != nil {
			return classifyPGError("postgres.registry.schema.install", err)
		}
	}
	// PostgreSQL treats IF NOT EXISTS as a no-op even when an older non-unique
	// index with the same name exists. Canonical schema installation repairs
	// that narrow drift under the advisory lock; it never drops user records.
	var uniqueIndex bool
	err = tx.QueryRow(ctx, `SELECT i.indisunique FROM pg_class c JOIN pg_index i ON i.indexrelid=c.oid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relname=$2`, RegistrySchemaName, "canonical_records_tenant_incarnation_idx").Scan(&uniqueIndex)
	if err != nil {
		return classifyPGError("postgres.registry.schema.index.inspect", err)
	}
	if !uniqueIndex {
		if _, err := tx.Exec(ctx, `DROP INDEX tenantdb_registry.canonical_records_tenant_incarnation_idx`); err != nil {
			return classifyPGError("postgres.registry.schema.index.drop", err)
		}
		if _, err := tx.Exec(ctx, `CREATE UNIQUE INDEX canonical_records_tenant_incarnation_idx ON tenantdb_registry.canonical_records ((document->>'tenantId')) WHERE record_table = 'tenant_records' AND document->>'tenantId' IS NOT NULL AND document->>'state' NOT IN ('purged','erased')`); err != nil {
			return classifyPGError("postgres.registry.schema.index.create", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return classifyPGError("postgres.registry.schema.commit", err)
	}
	committed = true
	return nil
}

// RegistryConfig configures the PostgreSQL distributed control-plane registry.
// Self identity is optional for pure store use and required only by
// InstanceDirectory.Self. The URL must be a privileged control-plane registry
// credential; it is never a tenant data-plane credential.
type RegistryConfig struct {
	URL               string
	SelfInstanceID    core.InstanceId
	SelfIncarnationID core.IncarnationId
	SkipSchemaInstall bool
	MaxConns          int32
}

// Registry is the PostgreSQL reference TenantDirectory, OwnershipStore, and
// InstanceDirectory. All multi-record authority changes are performed in one
// database transaction with row locks and record-version CAS.
type Registry struct {
	pool *pgxpool.Pool

	selfInstanceID  core.InstanceId
	selfIncarnation core.IncarnationId
}

func OpenRegistry(ctx context.Context, cfg RegistryConfig) (*Registry, error) {
	if strings.TrimSpace(cfg.URL) == "" {
		return nil, fmt.Errorf("postgres registry URL must not be empty")
	}
	if !cfg.SkipSchemaInstall {
		if err := InstallRegistrySchema(ctx, cfg.URL); err != nil {
			return nil, err
		}
	}
	poolConfig, err := pgxpool.ParseConfig(cfg.URL)
	if err != nil {
		return nil, classifyPGError("postgres.registry.config", err)
	}
	if poolConfig.ConnConfig.RuntimeParams == nil {
		poolConfig.ConnConfig.RuntimeParams = map[string]string{}
	}
	poolConfig.ConnConfig.RuntimeParams["application_name"] = "tenantdb-go-registry"
	poolConfig.ConnConfig.RuntimeParams["TimeZone"] = "UTC"
	if cfg.MaxConns > 0 {
		poolConfig.MaxConns = cfg.MaxConns
	}
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return nil, classifyPGError("postgres.registry.pool", err)
	}
	registry := &Registry{pool: pool, selfInstanceID: cfg.SelfInstanceID, selfIncarnation: cfg.SelfIncarnationID}
	if err := registry.validateSchemaVersion(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return registry, nil
}

func (s *Registry) validateSchemaVersion(ctx context.Context) error {
	var version int64
	err := s.pool.QueryRow(ctx, `SELECT schema_version FROM tenantdb_registry.registry_meta WHERE singleton=true`).Scan(&version)
	if err != nil {
		return classifyPGError("postgres.registry.schema.version", err)
	}
	if version != RegistrySchemaVersion {
		return core.NewError(core.ErrorCodeRegistryUnavailable, "postgres.registry.schema.version", "unsupported PostgreSQL registry schema version", false)
	}
	return nil
}

func (s *Registry) Close() {
	if s != nil && s.pool != nil {
		s.pool.Close()
	}
}

func registryNow() time.Time { return time.Now().UTC().Truncate(time.Millisecond) }

func registryTypedNotFound(code core.ErrorCode, op, message string) *core.Error {
	return core.WrapError(code, op, message, false, core.ErrRecordNotFound).WithBackend(core.ErrorBackendRegistry)
}

func registryCASConflict(op string, version int64) *core.Error {
	return core.NewError(core.ErrorCodeRegistryConflict, op, "registry compare-and-swap conflict", true).
		WithBackend(core.ErrorBackendRegistry).WithRecordVersion(version)
}

func registryRecordVersionOf(record any) int64 {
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

func registryStateOf(record any) string {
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

func registrySetRecordDefaults(record any) {
	v := reflect.ValueOf(record)
	if v.Kind() == reflect.Pointer {
		v = v.Elem()
	}
	if !v.IsValid() {
		return
	}
	now := registryNow()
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

func registryAssignValue(field reflect.Value, value any) error {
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

func registryApplyTransition(record any, transition core.Transition) error {
	v := reflect.ValueOf(record)
	if v.Kind() != reflect.Pointer || v.IsNil() {
		return fmt.Errorf("record must be a non-nil pointer")
	}
	v = v.Elem()
	if f := v.FieldByName("State"); f.IsValid() && f.Kind() == reflect.String {
		if transition.ExpectedState != "" && f.String() != transition.ExpectedState {
			return core.NewError(core.ErrorCodeTenantStateConflict, "postgres.registry.transition", "record state does not match transition expectation", true)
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
			if err := registryAssignValue(v.Field(i), value); err != nil {
				return fmt.Errorf("evidence.%s: %w", jsonName, err)
			}
		}
	}
	if f := v.FieldByName("UpdatedAt"); f.IsValid() && f.CanSet() && f.Type() == reflect.TypeOf(time.Time{}) {
		f.Set(reflect.ValueOf(registryNow()))
	}
	if f := v.FieldByName("RecordVersion"); f.IsValid() && f.CanInt() && f.CanSet() {
		f.SetInt(f.Int() + 1)
	}
	if op, ok := record.(*core.LifecycleOperationRecord); ok {
		switch op.State {
		case core.LifecycleOperationCompleted, core.LifecycleOperationFailed, core.LifecycleOperationCancelled:
			if op.CompletedAt == nil {
				now := registryNow()
				op.CompletedAt = &now
			}
		}
	}
	return nil
}

func registryEncodeRecord(record any) ([]byte, error) {
	return json.Marshal(record)
}

func registryDecodeRecord[T any](data []byte) (*T, error) {
	var record T
	if err := json.Unmarshal(data, &record); err != nil {
		return nil, err
	}
	return &record, nil
}

// registryConn adapts pgx.Tx to the small QueryRowContext/ExecContext shape
// shared by the SQLite and PostgreSQL registry authority logic. pgPlaceholders
// converts the canonical positional placeholders used by the portable store
// implementation into PostgreSQL bind ordinals.
type registryConn struct{ tx pgx.Tx }

func pgPlaceholders(query string) string {
	// Shared authority code uses database-neutral positional placeholders. The
	// SQL itself already addresses the canonical PostgreSQL tables.
	var b strings.Builder
	b.Grow(len(query) + 8)
	ordinal := 1
	for _, r := range query {
		if r == '?' {
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(ordinal))
			ordinal++
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func (c *registryConn) QueryRowContext(ctx context.Context, query string, args ...any) pgx.Row {
	return c.tx.QueryRow(ctx, pgPlaceholders(query), args...)
}
func (c *registryConn) ExecContext(ctx context.Context, query string, args ...any) (pgconn.CommandTag, error) {
	return c.tx.Exec(ctx, pgPlaceholders(query), args...)
}
func (c *registryConn) QueryContext(ctx context.Context, query string, args ...any) (pgx.Rows, error) {
	return c.tx.Query(ctx, pgPlaceholders(query), args...)
}

func isPgxSerializationRetry(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "40001"
}

// writeTx hides PostgreSQL serializable transaction retries as an implementation
// detail. Registry transactions contain only deterministic database reads/writes;
// in particular they do not perform network or filesystem side effects, so SQLSTATE
// 40001 may be retried until one competing CAS reaches its single terminal outcome.
func (s *Registry) writeTx(ctx context.Context, fn any) error {
	var err error
	for attempt := 0; attempt < 8; attempt++ {
		err = s.writeTxOnce(ctx, fn)
		if !isPgxSerializationRetry(err) {
			return err
		}
		if ctxErr := core.ContextError("postgres.registry.tx.retry", ctx.Err()); ctxErr != nil {
			return ctxErr
		}
		delay := time.Duration(1<<attempt) * time.Millisecond
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return core.ContextError("postgres.registry.tx.retry", ctx.Err())
		case <-timer.C:
		}
	}
	return classifyPGError("postgres.registry.tx", err)
}

func (s *Registry) writeTxOnce(ctx context.Context, fn any) error {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable, AccessMode: pgx.ReadWrite})
	if err != nil {
		return classifyPGError("postgres.registry.tx.begin", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(context.Background())
		}
	}()
	switch f := fn.(type) {
	case func(pgx.Tx) error:
		err = f(tx)
	case func(*registryConn) error:
		err = f(&registryConn{tx: tx})
	default:
		err = fmt.Errorf("unsupported registry transaction callback type %T", fn)
	}
	if err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		if isPgxSerializationRetry(err) {
			return err
		}
		return classifyPGError("postgres.registry.tx.commit", err)
	}
	committed = true
	return nil
}

func loadRegistryTxRecordRow[T any](ctx context.Context, tx pgx.Tx, table, key string) (*T, int64, error) {
	var data []byte
	var rowVersion int64
	err := tx.QueryRow(ctx, `SELECT document,record_version FROM tenantdb_registry.canonical_records WHERE record_table=$1 AND record_key=$2 FOR UPDATE`, table, key).Scan(&data, &rowVersion)
	if err != nil {
		return nil, 0, err
	}
	record, err := registryDecodeRecord[T](data)
	if err != nil {
		return nil, 0, err
	}
	return record, rowVersion, nil
}

func loadRegistryTxRecord[T any](ctx context.Context, tx pgx.Tx, table, key string) (*T, error) {
	record, _, err := loadRegistryTxRecordRow[T](ctx, tx, table, key)
	return record, err
}

func insertRegistryTxRecord(ctx context.Context, tx pgx.Tx, table, key string, encoded []byte, record any, op string) error {
	version := registryRecordVersionOf(record)
	if version < 1 {
		return fmt.Errorf("canonical registry record version must be positive")
	}
	_, err := tx.Exec(ctx, `INSERT INTO tenantdb_registry.canonical_records(record_table,record_key,document,record_version) VALUES($1,$2,$3,$4)`,
		table, key, encoded, version)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return registryCASConflict(op, version)
		}
	}
	return err
}

func updateRegistryTxRecordCas(ctx context.Context, tx pgx.Tx, table, key string, expected int64, encoded []byte, record any, op string) error {
	version := registryRecordVersionOf(record)
	if version != expected+1 {
		return registryCASConflict(op, version)
	}
	tag, err := tx.Exec(ctx, `UPDATE tenantdb_registry.canonical_records SET document=$3,record_version=$4,updated_at=now() WHERE record_table=$1 AND record_key=$2 AND record_version=$5`,
		table, key, encoded, version, expected)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return registryCASConflict(op, expected)
	}
	return nil
}

// putRegistryTxRecord is the canonical optimistic upsert primitive. Inserts
// start at version one; updates must advance the durable row version by exactly
// one and are protected by a SQL CAS. Blind overwrite upserts are deliberately
// impossible because Go and TypeScript share this database authority.
func putRegistryTxRecord(ctx context.Context, tx pgx.Tx, table, key string, record any) error {
	op := "postgres.registry.put"
	encoded, err := registryEncodeRecord(record)
	if err != nil {
		return err
	}
	version := registryRecordVersionOf(record)
	if version < 1 {
		return fmt.Errorf("canonical registry record version must be positive")
	}
	var existingVersion int64
	err = tx.QueryRow(ctx, `SELECT record_version FROM tenantdb_registry.canonical_records WHERE record_table=$1 AND record_key=$2 FOR UPDATE`, table, key).Scan(&existingVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return insertRegistryTxRecord(ctx, tx, table, key, encoded, record, op)
	}
	if err != nil {
		return err
	}
	if version != existingVersion+1 {
		return registryCASConflict(op, existingVersion)
	}
	return updateRegistryTxRecordCas(ctx, tx, table, key, existingVersion, encoded, record, op)
}

func scanRegistryRows[T any](rows pgx.Rows, out *[]T) error {
	defer rows.Close()
	for rows.Next() {
		var data []byte
		if err := rows.Scan(&data); err != nil {
			return err
		}
		record, err := registryDecodeRecord[T](data)
		if err != nil {
			return err
		}
		*out = append(*out, *record)
	}
	return rows.Err()
}

func scanRegistryTxRecords[T any](ctx context.Context, tx pgx.Tx, table string) ([]T, error) {
	rows, err := tx.Query(ctx, `SELECT document FROM tenantdb_registry.canonical_records WHERE record_table=$1 ORDER BY record_key`, table)
	if err != nil {
		return nil, err
	}
	out := make([]T, 0)
	if err := scanRegistryRows(rows, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func loadRegistryRecord[T any](ctx context.Context, pool *pgxpool.Pool, table, key string, notFound core.ErrorCode) (*T, error) {
	op := "postgres.registry.load"
	var data []byte
	err := pool.QueryRow(ctx, `SELECT document FROM tenantdb_registry.canonical_records WHERE record_table=$1 AND record_key=$2`, table, key).Scan(&data)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, registryTypedNotFound(notFound, op, "registry record not found")
	}
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	return registryDecodeRecord[T](data)
}

var errRegistryIdempotentHit = errors.New("idempotent registry hit")

func createRegistryRecord[T any](ctx context.Context, s *Registry, table, key, scope, idempotencyKey string, record *T, validateUniqueness func(pgx.Tx, *T) error) (*T, error) {
	registrySetRecordDefaults(record)
	encoded, err := registryEncodeRecord(record)
	if err != nil {
		return nil, err
	}
	if idempotencyKey == "" {
		idempotencyKey = key
	}
	var result *T
	err = s.writeTx(ctx, func(tx pgx.Tx) error {
		var existingTable, existingKey string
		err := tx.QueryRow(ctx, `SELECT record_table,record_key FROM tenantdb_registry.idempotency_keys WHERE scope=$1 AND idempotency_key=$2`, scope, idempotencyKey).Scan(&existingTable, &existingKey)
		if err == nil {
			var data []byte
			if err := tx.QueryRow(ctx, `SELECT document FROM tenantdb_registry.canonical_records WHERE record_table=$1 AND record_key=$2`, existingTable, existingKey).Scan(&data); err != nil {
				return err
			}
			existing, err := registryDecodeRecord[T](data)
			if err != nil {
				return err
			}
			result = existing
			return errRegistryIdempotentHit
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if validateUniqueness != nil {
			if err := validateUniqueness(tx, record); err != nil {
				return err
			}
		}
		if err := insertRegistryTxRecord(ctx, tx, table, key, encoded, record, "postgres.registry.create"); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO tenantdb_registry.idempotency_keys(scope,idempotency_key,record_table,record_key,created_at_unix_ms) VALUES($1,$2,$3,$4,$5)`,
			scope, idempotencyKey, table, key, time.Now().UnixMilli())
		return err
	})
	if errors.Is(err, errRegistryIdempotentHit) {
		return result, nil
	}
	if err != nil {
		return nil, classifyPGError("postgres.registry.create", err)
	}
	return record, nil
}

func putRegistryRecord[T any](ctx context.Context, s *Registry, table, key string, record *T) (*T, error) {
	registrySetRecordDefaults(record)
	err := s.writeTx(ctx, func(tx pgx.Tx) error {
		return putRegistryTxRecord(ctx, tx, table, key, record)
	})
	if err != nil {
		return nil, classifyPGError("postgres.registry.put", err)
	}
	return record, nil
}

func casRegistryRecord[T any](ctx context.Context, s *Registry, table, key string, expected int64, transition core.Transition, notFound core.ErrorCode) (*T, error) {
	return casRegistryRecordWithValidation[T](ctx, s, table, key, expected, transition, notFound, nil)
}

func casRegistryRecordWithValidation[T any](ctx context.Context, s *Registry, table, key string, expected int64, transition core.Transition, notFound core.ErrorCode, validate func(*T) error) (*T, error) {
	var updated *T
	err := s.writeTx(ctx, func(tx pgx.Tx) error {
		record, err := loadRegistryTxRecord[T](ctx, tx, table, key)
		if errors.Is(err, pgx.ErrNoRows) {
			return registryTypedNotFound(notFound, "postgres.registry.cas", "registry record not found")
		}
		if err != nil {
			return err
		}
		if registryRecordVersionOf(record) != expected {
			return registryCASConflict("postgres.registry.cas", registryRecordVersionOf(record))
		}
		if err := registryApplyTransition(record, transition); err != nil {
			return err
		}
		if validate != nil {
			if err := validate(record); err != nil {
				return err
			}
		}
		encoded, err := registryEncodeRecord(record)
		if err != nil {
			return err
		}
		if err := updateRegistryTxRecordCas(ctx, tx, table, key, expected, encoded, record, "postgres.registry.cas"); err != nil {
			return err
		}
		updated = record
		return nil
	})
	if err != nil {
		return nil, err
	}
	return updated, nil
}

func listRegistryRecords[T any](ctx context.Context, pool *pgxpool.Pool, table string, keep func(*T) bool, page core.PageRequest) (*core.Page[T], error) {
	page, err := core.NormalizePageRequest(page)
	if err != nil {
		return nil, err
	}
	query := `SELECT document FROM tenantdb_registry.canonical_records WHERE record_table=$1 ORDER BY record_key`
	args := []any{table}
	if page.Cursor != "" {
		cursor, err := base64.RawURLEncoding.DecodeString(page.Cursor)
		if err != nil {
			return nil, fmt.Errorf("invalid opaque page cursor")
		}
		query = `SELECT document FROM tenantdb_registry.canonical_records WHERE record_table=$1 AND record_key > $2 ORDER BY record_key`
		args = append(args, string(cursor))
	}
	rows, err := pool.Query(ctx, query, args...)
	if err != nil {
		return nil, classifyPGError("postgres.registry.list", err)
	}
	var all []T
	if err := scanRegistryRows(rows, &all); err != nil {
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
		next = base64.RawURLEncoding.EncodeToString([]byte(registryRecordKeyOf(table, &items[len(items)-1])))
	}
	return &core.Page[T]{Items: items, NextCursor: next}, nil
}

func registryRecordKeyOf(table string, record any) string {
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
		"instance_records":       "InstanceId",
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

func registryMatchStrings[T ~string](value T, values []T) bool {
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

func maxRegistryVersions(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

// Compatibility helpers keep the ownership authority implementation byte-for-byte
// aligned in control-flow with the local SQLite reference store while using the
// PostgreSQL transaction/row-lock primitives above.
func loadRecord[T any](ctx context.Context, pool *pgxpool.Pool, table, key string, notFound core.ErrorCode) (*T, error) {
	return loadRegistryRecord[T](ctx, pool, table, key, notFound)
}

func listRecords[T any](ctx context.Context, pool *pgxpool.Pool, table string, keep func(*T) bool, page core.PageRequest) (*core.Page[T], error) {
	return listRegistryRecords[T](ctx, pool, table, keep, page)
}

func createRecord[T any](ctx context.Context, s *Registry, table, key, scope, idempotencyKey string, record *T, validateUniqueness func(*registryConn, *T) error) (*T, error) {
	return createRegistryRecord(ctx, s, table, key, scope, idempotencyKey, record, func(tx pgx.Tx, candidate *T) error {
		if validateUniqueness == nil {
			return nil
		}
		return validateUniqueness(&registryConn{tx: tx}, candidate)
	})
}

func putRecord[T any](ctx context.Context, s *Registry, table, key string, record *T) (*T, error) {
	return putRegistryRecord(ctx, s, table, key, record)
}

func casRecord[T any](ctx context.Context, s *Registry, table, key string, expected int64, transition core.Transition, notFound core.ErrorCode) (*T, error) {
	return casRegistryRecord[T](ctx, s, table, key, expected, transition, notFound)
}

func casRecordWithValidation[T any](ctx context.Context, s *Registry, table, key string, expected int64, transition core.Transition, notFound core.ErrorCode, validate func(*T) error) (*T, error) {
	return casRegistryRecordWithValidation[T](ctx, s, table, key, expected, transition, notFound, validate)
}

func typedNotFound(code core.ErrorCode, op, message string) *core.Error {
	return registryTypedNotFound(code, op, message)
}
func casConflict(op string, version int64) *core.Error { return registryCASConflict(op, version) }
func nowMS() time.Time                                 { return registryNow() }
func encodeRecord(record any) ([]byte, error)          { return registryEncodeRecord(record) }
func recordVersionOf(record any) int64                 { return registryRecordVersionOf(record) }
func stateOf(record any) string                        { return registryStateOf(record) }
func setRecordDefaults(record any)                     { registrySetRecordDefaults(record) }
func matchStrings[T ~string](value T, values []T) bool { return registryMatchStrings(value, values) }
func scanRecord[T any](rows pgx.Rows, out *[]T) error  { return scanRegistryRows(rows, out) }

// --- TenantDirectory -------------------------------------------------------

func (s *Registry) GetTenantByID(ctx context.Context, tenantID core.TenantId) (*core.TenantRecord, error) {
	rows, err := s.pool.Query(ctx, `SELECT document FROM tenantdb_registry.canonical_records WHERE record_table='tenant_records' AND document->>'tenantId'=$1 AND document->>'state' NOT IN ('purged','erased') ORDER BY record_key`, string(tenantID))
	if err != nil {
		return nil, classifyPGError("postgres.registry.tenant.get", err)
	}
	var records []core.TenantRecord
	if err := scanRegistryRows(rows, &records); err != nil {
		return nil, err
	}
	for i := range records {
		if records[i].TenantId != nil && *records[i].TenantId == tenantID {
			return &records[i], nil
		}
	}
	return nil, registryTypedNotFound(core.ErrorCodeTenantNotFound, "postgres.registry.tenant.get", "tenant not found")
}

func (s *Registry) GetTenantByKey(ctx context.Context, tenantKey core.TenantKey) (*core.TenantRecord, error) {
	return loadRegistryRecord[core.TenantRecord](ctx, s.pool, "tenant_records", string(tenantKey), core.ErrorCodeTenantNotFound)
}

func (s *Registry) CreateTenant(ctx context.Context, record core.TenantRecord, idempotencyKey string) (*core.TenantRecord, error) {
	if err := record.Validate(); err != nil {
		return nil, err
	}
	scope := "provision"
	if record.TenantId != nil {
		scope += ":" + string(*record.TenantId)
	}
	return createRegistryRecord(ctx, s, "tenant_records", string(record.TenantKey), scope, idempotencyKey, &record, func(tx pgx.Tx, candidate *core.TenantRecord) error {
		if candidate.TenantId == nil {
			return fmt.Errorf("tenantId is required")
		}
		rows, err := tx.Query(ctx, `SELECT document FROM tenantdb_registry.canonical_records WHERE record_table='tenant_records' AND document->>'tenantId'=$1 AND document->>'state' NOT IN ('purged','erased') FOR UPDATE`, string(*candidate.TenantId))
		if err != nil {
			return err
		}
		var records []core.TenantRecord
		if err := scanRegistryRows(rows, &records); err != nil {
			return err
		}
		for _, existing := range records {
			if existing.TenantId != nil && *existing.TenantId == *candidate.TenantId && existing.State != core.TenantPurged && existing.State != core.TenantErased {
				return core.NewError(core.ErrorCodeTenantStateConflict, "postgres.registry.tenant.create", "a nonterminal tenant incarnation already exists", false)
			}
		}
		return nil
	})
}

func (s *Registry) CompareAndSwapTenant(ctx context.Context, tenantKey core.TenantKey, expected int64, transition core.Transition) (*core.TenantRecord, error) {
	return casRegistryRecord[core.TenantRecord](ctx, s, "tenant_records", string(tenantKey), expected, transition, core.ErrorCodeTenantNotFound)
}

func (s *Registry) ListTenants(ctx context.Context, filter core.TenantFilter, page core.PageRequest) (*core.Page[core.TenantRecord], error) {
	return listRegistryRecords(ctx, s.pool, "tenant_records", func(r *core.TenantRecord) bool {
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
		return registryMatchStrings(r.State, filter.States)
	}, page)
}

func (s *Registry) CreateLifecycleOperation(ctx context.Context, record core.LifecycleOperationRecord, idem string) (*core.LifecycleOperationRecord, error) {
	return createRegistryRecord(ctx, s, "lifecycle_operations", string(record.OperationId), string(record.Kind)+":"+string(record.TenantKey), idem, &record, nil)
}
func (s *Registry) GetLifecycleOperation(ctx context.Context, id core.OperationId) (*core.LifecycleOperationRecord, error) {
	return loadRegistryRecord[core.LifecycleOperationRecord](ctx, s.pool, "lifecycle_operations", string(id), core.ErrorCodeTenantNotFound)
}
func (s *Registry) CompareAndSwapLifecycleOperation(ctx context.Context, id core.OperationId, expected int64, tr core.Transition) (*core.LifecycleOperationRecord, error) {
	return casRegistryRecord[core.LifecycleOperationRecord](ctx, s, "lifecycle_operations", string(id), expected, tr, core.ErrorCodeTenantNotFound)
}
func (s *Registry) ListLifecycleOperations(ctx context.Context, filter core.LifecycleOperationFilter, page core.PageRequest) (*core.Page[core.LifecycleOperationRecord], error) {
	return listRegistryRecords(ctx, s.pool, "lifecycle_operations", func(r *core.LifecycleOperationRecord) bool {
		if filter.TenantKey != nil && r.TenantKey != *filter.TenantKey {
			return false
		}
		return registryMatchStrings(r.Kind, filter.Kinds) && registryMatchStrings(r.State, filter.States)
	}, page)
}

func (s *Registry) PutArtifactRecord(ctx context.Context, record core.ArtifactRecord) (*core.ArtifactRecord, error) {
	return putRegistryRecord(ctx, s, "artifact_records", string(record.ArtifactId), &record)
}
func (s *Registry) GetArtifactRecord(ctx context.Context, id core.ArtifactId) (*core.ArtifactRecord, error) {
	return loadRegistryRecord[core.ArtifactRecord](ctx, s.pool, "artifact_records", string(id), core.ErrorCodeArtifactNotFound)
}
func (s *Registry) CompareAndSwapArtifact(ctx context.Context, id core.ArtifactId, expected int64, tr core.Transition) (*core.ArtifactRecord, error) {
	return casRegistryRecord[core.ArtifactRecord](ctx, s, "artifact_records", string(id), expected, tr, core.ErrorCodeArtifactNotFound)
}
func (s *Registry) ListArtifacts(ctx context.Context, filter core.ArtifactFilter, page core.PageRequest) (*core.Page[core.ArtifactRecord], error) {
	return listRegistryRecords(ctx, s.pool, "artifact_records", func(r *core.ArtifactRecord) bool {
		if filter.TenantKey != nil && (r.TenantKey == nil || *r.TenantKey != *filter.TenantKey) {
			return false
		}
		if filter.DatabaseId != nil && (r.DatabaseId == nil || *r.DatabaseId != *filter.DatabaseId) {
			return false
		}
		return registryMatchStrings(r.Purpose, filter.Purposes) && registryMatchStrings(r.State, filter.States)
	}, page)
}

func (s *Registry) CreateDownloadGrant(ctx context.Context, record core.DownloadGrant, idem string) (*core.DownloadGrant, error) {
	return createRegistryRecord(ctx, s, "download_grants", string(record.GrantId), "download-grant:"+string(record.TenantKey), idem, &record, nil)
}
func (s *Registry) GetDownloadGrant(ctx context.Context, id core.GrantId) (*core.DownloadGrant, error) {
	return loadRegistryRecord[core.DownloadGrant](ctx, s.pool, "download_grants", string(id), core.ErrorCodeExportNotFound)
}
func (s *Registry) CompareAndSwapDownloadGrant(ctx context.Context, id core.GrantId, expected int64, tr core.Transition) (*core.DownloadGrant, error) {
	return casRegistryRecord[core.DownloadGrant](ctx, s, "download_grants", string(id), expected, tr, core.ErrorCodeExportNotFound)
}
func (s *Registry) ListDownloadGrants(ctx context.Context, filter core.DownloadGrantFilter, page core.PageRequest) (*core.Page[core.DownloadGrant], error) {
	return listRegistryRecords(ctx, s.pool, "download_grants", func(r *core.DownloadGrant) bool {
		if filter.TenantKey != nil && r.TenantKey != *filter.TenantKey {
			return false
		}
		if filter.ExportId != nil && r.ExportId != *filter.ExportId {
			return false
		}
		return registryMatchStrings(r.State, filter.States)
	}, page)
}

func (s *Registry) PutErasureRecord(ctx context.Context, record core.ErasureRecord, idem string) (*core.ErasureRecord, error) {
	return createRegistryRecord(ctx, s, "erasure_records", string(record.ErasureId), "erasure", idem, &record, nil)
}
func (s *Registry) GetErasureRecord(ctx context.Context, id core.ErasureId) (*core.ErasureRecord, error) {
	return loadRegistryRecord[core.ErasureRecord](ctx, s.pool, "erasure_records", string(id), core.ErrorCodeTenantNotFound)
}
func (s *Registry) CompareAndSwapErasure(ctx context.Context, id core.ErasureId, expected int64, tr core.Transition) (*core.ErasureRecord, error) {
	return casRegistryRecord[core.ErasureRecord](ctx, s, "erasure_records", string(id), expected, tr, core.ErrorCodeTenantNotFound)
}
func (s *Registry) ListErasureTombstones(ctx context.Context, filter core.ErasureFilter, page core.PageRequest) (*core.Page[core.ErasureRecord], error) {
	return listRegistryRecords(ctx, s.pool, "erasure_records", func(r *core.ErasureRecord) bool {
		if filter.TenantKey != nil && (r.TenantKey == nil || *r.TenantKey != *filter.TenantKey) {
			return false
		}
		return registryMatchStrings(r.Scope, filter.Scopes) && registryMatchStrings(r.State, filter.States)
	}, page)
}

func (s *Registry) GetRetentionPolicy(ctx context.Context, class string) (*core.RetentionPolicy, error) {
	return loadRegistryRecord[core.RetentionPolicy](ctx, s.pool, "retention_policies", class, core.ErrorCodeTenantNotFound)
}
func (s *Registry) PutRetentionPolicy(ctx context.Context, policy core.RetentionPolicy) (*core.RetentionPolicy, error) {
	return putRegistryRecord(ctx, s, "retention_policies", policy.RetentionClass, &policy)
}
func (s *Registry) PutLegalHold(ctx context.Context, hold core.LegalHold) (*core.LegalHold, error) {
	return putRegistryRecord(ctx, s, "legal_holds", hold.LegalHoldId, &hold)
}
func (s *Registry) GetLegalHold(ctx context.Context, id string) (*core.LegalHold, error) {
	return loadRegistryRecord[core.LegalHold](ctx, s.pool, "legal_holds", id, core.ErrorCodeLegalHoldActive)
}
func (s *Registry) ListLegalHolds(ctx context.Context, filter core.LegalHoldFilter, page core.PageRequest) (*core.Page[core.LegalHold], error) {
	return listRegistryRecords(ctx, s.pool, "legal_holds", func(r *core.LegalHold) bool {
		if filter.TenantKey != nil && (r.TenantKey == nil || *r.TenantKey != *filter.TenantKey) {
			return false
		}
		return registryMatchStrings(r.State, filter.States)
	}, page)
}
func (s *Registry) CompareAndSwapLegalHold(ctx context.Context, id string, expected int64, tr core.Transition) (*core.LegalHold, error) {
	return casRegistryRecord[core.LegalHold](ctx, s, "legal_holds", id, expected, tr, core.ErrorCodeLegalHoldActive)
}

func (s *Registry) GetSchemaUnit(ctx context.Context, id core.SchemaUnitId) (*core.SchemaUnitRecord, error) {
	return loadRegistryRecord[core.SchemaUnitRecord](ctx, s.pool, "schema_units", string(id), core.ErrorCodeMigrationFailed)
}
func (s *Registry) PutSchemaUnit(ctx context.Context, record core.SchemaUnitRecord) (*core.SchemaUnitRecord, error) {
	return putRegistryRecord(ctx, s, "schema_units", string(record.SchemaUnitId), &record)
}
func (s *Registry) CompareAndSwapSchemaUnit(ctx context.Context, id core.SchemaUnitId, expected int64, tr core.Transition) (*core.SchemaUnitRecord, error) {
	return casRegistryRecord[core.SchemaUnitRecord](ctx, s, "schema_units", string(id), expected, tr, core.ErrorCodeMigrationFailed)
}
func (s *Registry) ListSchemaUnits(ctx context.Context, filter core.SchemaUnitFilter, page core.PageRequest) (*core.Page[core.SchemaUnitRecord], error) {
	return listRegistryRecords(ctx, s.pool, "schema_units", func(r *core.SchemaUnitRecord) bool {
		if filter.Engine != nil && r.Engine != *filter.Engine {
			return false
		}
		if filter.Scope != nil && r.Scope != *filter.Scope {
			return false
		}
		return registryMatchStrings(r.State, filter.States)
	}, page)
}
