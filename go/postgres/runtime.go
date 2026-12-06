package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/jackc/pgx/v5"
	pgquery "github.com/pganalyze/pg_query_go/v6"
)

// TenantReference selects either an internal TenantKey or an external TenantId
// resolved through the control-plane identity mapping. Exactly one member must
// be set; raw external input is never concatenated into SQL.
type TenantReference struct {
	TenantID  core.TenantId
	TenantKey core.TenantKey
}

func (r TenantReference) Validate() error {
	hasID := r.TenantID != ""
	hasKey := r.TenantKey != ""
	if hasID == hasKey {
		return core.NewError(core.ErrorCodeTenantContextMissing, "postgres.tenant.reference", "exactly one of tenantID or tenantKey is required", false)
	}
	if hasID {
		return r.TenantID.Validate()
	}
	return r.TenantKey.Validate()
}

type TenantTxOptions struct {
	ReadOnly bool
	Timeout  time.Duration
}

// Runtime is the tenant-scoped data-plane facade. It pins one connection for
// every transaction, including single-statement reads, and exposes no raw pgx handles.
type Runtime struct {
	cluster *Cluster
}

func (c *Cluster) Runtime() *Runtime {
	return &Runtime{cluster: c}
}

func (r *Runtime) resolveTenantKey(ctx context.Context, ref TenantReference) (core.TenantKey, error) {
	if err := ref.Validate(); err != nil {
		return "", err
	}
	if ref.TenantKey != "" {
		return ref.TenantKey, nil
	}
	return r.cluster.ControlPlane().ResolveTenantKey(ctx, ref.TenantID)
}

type tenantAdmission struct {
	tenantKey           core.TenantKey
	state               core.TenantLifecycleState
	lifecycleGeneration int64
	schemaName          string
}

// admitStrict performs the mandatory SPEC.md §18.2.3 sequence inside the already
// started transaction. The lock is transaction-scoped and therefore cannot be
// released early by session-level pg_advisory_unlock_all().
func admitStrict(ctx context.Context, tx pgx.Tx, key core.TenantKey, isolation core.IsolationMode) (*tenantAdmission, error) {
	op := "postgres.tenant.admission"
	lockKey, err := LifecycleAdvisoryLockKey(key)
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock_shared($1::bigint)", lockKey); err != nil {
		return nil, classifyPGError(op, err)
	}
	var stateText string
	var generation int64
	var schemaName *string
	err = tx.QueryRow(ctx, `SELECT state, lifecycle_generation, schema_name
		FROM tenantdb_control.tenant_lifecycle
		WHERE tenant_key = $1::uuid`, string(key)).Scan(&stateText, &generation, &schemaName)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, core.NewError(core.ErrorCodeTenantNotFound, op, "tenant lifecycle row does not exist", false)
		}
		return nil, classifyPGError(op, err)
	}
	state := core.TenantLifecycleState(stateText)
	if err := state.Validate(); err != nil {
		return nil, core.NewError(core.ErrorCodeTenantStateConflict, op, "tenant lifecycle state is invalid", false)
	}
	if err := lifecycleStateError(op, state); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, "SELECT set_config('tenantdb.tenant_key', $1, true)", string(key)); err != nil {
		return nil, classifyPGError(op, err)
	}
	admission := &tenantAdmission{tenantKey: key, state: state, lifecycleGeneration: generation}
	if isolation == core.IsolationPostgresSchema {
		if schemaName == nil || ValidateSchemaName(*schemaName) != nil {
			return nil, core.NewError(core.ErrorCodeTenantStateConflict, op, "postgres-schema lifecycle row lacks a valid tenant schema name", false)
		}
		expectedSchema, schemaErr := SchemaNameForTenantKey(key)
		if schemaErr != nil {
			return nil, schemaErr
		}
		if *schemaName != expectedSchema {
			return nil, core.NewError(core.ErrorCodeTenantStateConflict, op, "postgres-schema lifecycle schema name is not bound to the tenant key", false)
		}
		quoted, err := QuoteIdentifier(*schemaName)
		if err != nil {
			return nil, err
		}
		if _, err := tx.Exec(ctx, "SET LOCAL search_path = pg_catalog, "+quoted); err != nil {
			return nil, classifyPGError(op, err)
		}
		admission.schemaName = *schemaName
	}
	return admission, nil
}

// Rows is the scoped tenant row iterator. It is valid only inside the owning
// query callback and is always closed before transaction completion.
type Rows struct {
	rows pgx.Rows
}

func (r *Rows) Next() bool             { return r.rows.Next() }
func (r *Rows) Scan(dest ...any) error { return r.rows.Scan(dest...) }
func (r *Rows) Err() error             { return r.rows.Err() }
func (r *Rows) Close()                 { r.rows.Close() }
func (r *Rows) Columns() ([]string, error) {
	fields := r.rows.FieldDescriptions()
	out := make([]string, len(fields))
	for i, field := range fields {
		out[i] = field.Name
	}
	return out, nil
}

type CommandTag struct {
	Tag          string
	RowsAffected int64
}

// Tx is a non-concurrent tenant transaction on one pinned PostgreSQL backend.
type Tx struct {
	tx          pgx.Tx
	admission   *tenantAdmission
	active      bool
	savepointID int
	allowUnsafe bool
	contextErr  error
}

// CurrentSearchPath exposes the transaction-local setting for conformance and
// operator verification. It is diagnostic only; changing it remains forbidden.
func (tx *Tx) CurrentSearchPath(ctx context.Context) (string, error) {
	var value string
	if err := tx.tx.QueryRow(ctx, "SELECT current_setting('search_path')").Scan(&value); err != nil {
		return "", classifyPGError("postgres.tx.search-path", err)
	}
	return value, nil
}

// SchemaIsolationDocumentation is intentionally explicit: SCHEMA mode provides
// strong namespace isolation for ordinary application SQL through provisioned
// tenant schemas and transaction-local hardened search_path. It is not a
// database boundary: a principal with CREATE anywhere, carefully crafted
// extension/operator objects, superuser access, or catalog-changing migration
// credentials can cross it. tenantdb_runtime receives no CREATE privilege on
// tenant schemas; pg_catalog remains first because PostgreSQL requires catalog
// resolution, and attacker-controlled public objects never appear in the path.
const SchemaIsolationDocumentation = "schema namespaces plus transaction-local hardened search_path; not a security boundary equivalent to separate databases"

func (tx *Tx) TenantKey() core.TenantKey {
	if tx == nil || tx.admission == nil {
		return ""
	}
	return tx.admission.tenantKey
}

func (tx *Tx) SchemaName() string {
	if tx == nil || tx.admission == nil {
		return ""
	}
	return tx.admission.schemaName
}

func (tx *Tx) validateActive() error {
	if tx == nil || !tx.active {
		return core.NewError(core.ErrorCodeDatabaseClosed, "postgres.tx", "tenant transaction is no longer active", false)
	}
	return nil
}

var errForbiddenTenantSQL = errors.New("SQL statement is outside the tenant-safe scoped profile")

// tenantSQLAdmissionError maps every closed-profile SQL rejection to the stable
// authorization contract. Callers must not be able to distinguish parser denial
// from database privilege denial, and conformance requires TENANT_UNAUTHORIZED.
func tenantSQLAdmissionError(op string, err error) error {
	if err == nil {
		return nil
	}
	return core.WrapError(core.ErrorCodeTenantUnauthorized, op, "SQL statement is outside the authorized tenant profile", false, err)
}

// validateTenantSQL parses SQL with the real PostgreSQL grammar and admits
// only one tenant data statement in the closed strong-isolation profile. This
// is deliberately not a handwritten lexer: comments, quoted strings,
// dollar-quoted bodies, and ambiguous spellings are tokenized and parsed by
// PostgreSQL itself before the node shape is inspected.
func validateTenantSQL(query string, allowUnsafe bool) error {
	if allowUnsafe {
		if strings.TrimSpace(query) == "" {
			return fmt.Errorf("SQL text must not be empty")
		}
		return nil
	}
	text, err := pgquery.ParseToJSON(query)
	if err != nil {
		return fmt.Errorf("%w: PostgreSQL parse failed: %v", errForbiddenTenantSQL, err)
	}
	var root struct {
		Statements []struct {
			Statement map[string]any `json:"stmt"`
		} `json:"stmts"`
	}
	if err := json.Unmarshal([]byte(text), &root); err != nil {
		return fmt.Errorf("%w: PostgreSQL parse tree is malformed", errForbiddenTenantSQL)
	}
	if len(root.Statements) != 1 {
		return fmt.Errorf("%w: exactly one SQL statement is required", errForbiddenTenantSQL)
	}
	stmt := unwrapPgNode(root.Statements[0].Statement)
	if len(stmt) != 1 {
		return fmt.Errorf("%w: malformed statement node", errForbiddenTenantSQL)
	}
	kind := ""
	for key := range stmt {
		kind = key
	}
	switch kind {
	case "SelectStmt", "InsertStmt", "UpdateStmt", "DeleteStmt":
	default:
		return fmt.Errorf("%w: %s statements are forbidden", errForbiddenTenantSQL, kind)
	}
	if selectStmt, ok := stmt[kind].(map[string]any); ok && kind == "SelectStmt" {
		if _, exists := selectStmt["intoClause"]; exists {
			return fmt.Errorf("%w: SELECT INTO is forbidden", errForbiddenTenantSQL)
		}
	}
	return inspectTenantSQLNode(stmt)
}

func unwrapPgNode(node map[string]any) map[string]any {
	if node == nil {
		return nil
	}
	if inner, ok := node["Node"].(map[string]any); ok {
		return inner
	}
	return node
}

var forbiddenTenantFunctions = map[string]bool{
	"set_config":       true,
	"pg_advisory_lock": true, "pg_advisory_lock_shared": true, "pg_advisory_unlock": true,
	"pg_advisory_unlock_all": true, "pg_advisory_unlock_shared": true, "pg_advisory_xact_lock": true,
	"pg_advisory_xact_lock_shared": true, "pg_try_advisory_lock": true, "pg_try_advisory_lock_shared": true,
	"pg_try_advisory_xact_lock": true, "pg_try_advisory_xact_lock_shared": true,
	"pg_cancel_backend": true, "pg_terminate_backend": true, "pg_reload_conf": true, "pg_rotate_logfile": true,
	"pg_read_file": true, "pg_read_binary_file": true, "pg_stat_file": true, "pg_ls_dir": true,
	"pg_ls_logdir": true, "pg_ls_waldir": true, "pg_ls_archive_statusdir": true, "pg_ls_tmpdir": true,
	"lo_import": true, "lo_export": true, "lo_unlink": true, "pg_sleep": true,
	"pg_notify": true, "pg_create_restore_point": true, "pg_switch_wal": true, "pg_backup_start": true,
	"pg_backup_stop": true, "pg_promote": true, "pg_log_backend_memory_contexts": true,
}

// reviewedTenantFunctions are ordinary built-in scalar/aggregate functions that
// cannot mutate session state, server files, roles, transactions, or process
// state. Unqualified names are safe because pg_catalog precedes application
// schemas in every tenant search path; explicitly schema-qualified calls outside
// pg_catalog remain unaudited and are rejected.
var reviewedTenantFunctions = map[string]bool{
	"abs": true, "acos": true, "acosd": true, "age": true, "array_agg": true, "array_append": true,
	"array_cat": true, "array_length": true, "array_lower": true, "array_ndims": true, "array_position": true,
	"array_positions": true, "array_prepend": true, "array_remove": true, "array_replace": true,
	"array_to_string": true, "array_upper": true, "ascii": true, "asin": true, "asind": true, "atan": true,
	"atan2": true, "atan2d": true, "atand": true, "avg": true, "bit_and": true, "bit_count": true,
	"bit_length": true, "bit_or": true, "bool_and": true, "bool_or": true, "boolxor_agg": true, "btrim": true,
	"cardinality": true, "cbrt": true, "ceil": true, "ceiling": true, "char_length": true, "character_length": true,
	"chr": true, "clock_timestamp": true, "coalesce": true, "concat": true, "concat_ws": true, "corr": true,
	"cos": true, "cosd": true, "cot": true, "cotd": true, "count": true, "covar_pop": true, "covar_samp": true,
	"current_database": true, "current_query": true, "current_schema": true, "current_schemas": true,
	"current_setting": true, "current_user": true, "date_bin": true, "date_part": true, "date_trunc": true,
	"degrees": true, "div": true, "encode": true, "decode": true, "every": true, "exp": true, "extract": true,
	"factorial": true, "floor": true, "format": true, "gcd": true, "gen_random_uuid": true, "greatest": true,
	"grouping": true, "initcap": true, "json_agg": true, "json_array_length": true, "json_build_array": true,
	"json_build_object": true, "json_extract_path": true, "json_extract_path_text": true, "json_object": true,
	"json_object_agg": true, "json_strip_nulls": true, "json_typeof": true, "jsonb_agg": true,
	"jsonb_array_length": true, "jsonb_build_array": true, "jsonb_build_object": true, "jsonb_extract_path": true,
	"jsonb_extract_path_text": true, "jsonb_object": true, "jsonb_object_agg": true, "jsonb_path_exists": true,
	"jsonb_path_match": true, "jsonb_path_query": true, "jsonb_path_query_array": true, "jsonb_path_query_first": true,
	"jsonb_strip_nulls": true, "jsonb_typeof": true, "lcm": true, "least": true, "left": true, "length": true,
	"ln": true, "localtime": true, "localtimestamp": true, "log": true, "log10": true, "lower": true, "lpad": true,
	"ltrim": true, "max": true, "md5": true, "min": true, "mod": true, "now": true, "nullif": true,
	"octet_length": true, "overlay": true, "parse_ident": true, "pg_typeof": true, "pi": true, "position": true,
	"power": true, "quote_ident": true, "quote_literal": true, "quote_nullable": true, "radians": true,
	"random": true, "regexp_replace": true, "repeat": true, "replace": true, "reverse": true, "right": true,
	"round": true, "row_number": true, "rpad": true, "rtrim": true, "session_user": true, "sha1": true,
	"sha224": true, "sha256": true, "sha384": true, "sha512": true, "sign": true, "sin": true, "sind": true,
	"split_part": true, "sqrt": true, "statement_timestamp": true, "stddev": true, "stddev_pop": true,
	"stddev_samp": true, "string_agg": true, "string_to_array": true, "strpos": true, "substr": true,
	"substring": true, "sum": true, "tan": true, "tand": true, "timeofday": true, "timezone": true,
	"to_ascii": true, "to_char": true, "to_date": true, "to_hex": true, "to_json": true, "to_jsonb": true,
	"to_number": true, "to_regclass": true, "to_timestamp": true, "transaction_timestamp": true, "translate": true,
	"trim": true, "trunc": true, "unistr": true, "upper": true, "uuid_extract_timestamp": true,
	"uuid_extract_version": true, "var_pop": true, "var_samp": true, "variance": true, "version": true,
	"width_bucket": true, "xmlagg": true,
}

func inspectTenantSQLNode(value any) error {
	switch typed := value.(type) {
	case map[string]any:
		node := unwrapPgNode(typed)
		if call, ok := node["FuncCall"].(map[string]any); ok {
			parts := make([]string, 0, 2)
			if names, ok := call["funcname"].([]any); ok {
				for _, item := range names {
					part := ""
					switch v := unwrapPgNodeValue(item).(type) {
					case map[string]any:
						if stringNode, ok := v["String"].(map[string]any); ok {
							part, _ = stringNode["sval"].(string)
						}
					}
					parts = append(parts, strings.ToLower(part))
				}
			}
			name := ""
			if len(parts) != 0 {
				name = parts[len(parts)-1]
			}
			if name == "" || forbiddenTenantFunctions[name] || !reviewedTenantFunctions[name] {
				return fmt.Errorf("%w: unaudited or forbidden function call %q", errForbiddenTenantSQL, name)
			}
			if len(parts) > 1 {
				for _, qualifier := range parts[:len(parts)-1] {
					if qualifier != "pg_catalog" {
						return fmt.Errorf("%w: function calls outside pg_catalog are unaudited", errForbiddenTenantSQL)
					}
				}
			}
		}
		if expr, ok := node["A_Expr"].(map[string]any); ok {
			if names, ok := expr["name"].([]any); ok {
				for _, item := range names {
					if object, ok := unwrapPgNodeValue(item).(map[string]any); ok {
						if stringNode, ok := object["String"].(map[string]any); ok {
							if sval, _ := stringNode["sval"].(string); strings.Contains(sval, ".") {
								return fmt.Errorf("%w: schema-qualified operators are unaudited", errForbiddenTenantSQL)
							}
						}
					}
				}
			}
		}
		for key, child := range node {
			if key == "A_Const" || key == "String" || key == "Integer" || key == "Float" || key == "Boolean" || key == "BitString" || key == "Null" {
				continue
			}
			if err := inspectTenantSQLNode(child); err != nil {
				return err
			}
		}
	case []any:
		for _, child := range typed {
			if err := inspectTenantSQLNode(child); err != nil {
				return err
			}
		}
	}
	return nil
}

func unwrapPgNodeValue(value any) any {
	object, ok := value.(map[string]any)
	if !ok {
		return value
	}
	if inner, ok := object["Node"]; ok {
		return inner
	}
	return value
}

func (tx *Tx) verifyTenantContext(ctx context.Context) error {
	if tx == nil || tx.admission == nil {
		return core.NewError(core.ErrorCodeTenantContextMissing, "postgres.tx.context", "tenant admission context is missing", false)
	}
	var actual string
	if err := tx.tx.QueryRow(ctx, "SELECT current_setting('tenantdb.tenant_key', true)").Scan(&actual); err != nil {
		return classifyPGError("postgres.tx.context", err)
	}
	if actual != string(tx.admission.tenantKey) {
		tx.contextErr = core.NewError(core.ErrorCodeTenantUnauthorized, "postgres.tx.context", "tenant context GUC drifted inside the pinned transaction", false)
		return tx.contextErr
	}
	return nil
}

func (tx *Tx) validateExecutable(ctx context.Context) error {
	if err := tx.validateActive(); err != nil {
		return err
	}
	if tx.contextErr != nil {
		return tx.contextErr
	}
	return tx.verifyTenantContext(ctx)
}

func (tx *Tx) finishTenantStatement(ctx context.Context) error {
	if err := tx.verifyTenantContext(ctx); err != nil {
		return err
	}
	return nil
}

// Exec executes tenant-scoped SQL inside the pinned transaction. Bind values
// must be used for data; the statement is additionally confined to the closed
// tenant-safe profile so controlled connection release remains meaningful.
func (tx *Tx) Exec(ctx context.Context, query string, args ...any) (CommandTag, error) {
	op := "postgres.tx.exec"
	if err := tx.validateExecutable(ctx); err != nil {
		return CommandTag{}, err
	}
	if err := validateTenantSQL(query, tx.allowUnsafe); err != nil {
		return CommandTag{}, tenantSQLAdmissionError(op, err)
	}
	tag, err := tx.tx.Exec(ctx, query, args...)
	if err != nil {
		return CommandTag{}, classifyPGError(op, err)
	}
	if err := tx.finishTenantStatement(ctx); err != nil {
		return CommandTag{}, err
	}
	return CommandTag{Tag: tag.String(), RowsAffected: tag.RowsAffected()}, nil
}

// Query executes a scoped query. Rows cannot escape the callback because they
// are closed before this method returns.
func (tx *Tx) Query(ctx context.Context, query string, args []any, fn func(*Rows) error) error {
	op := "postgres.tx.query"
	if err := tx.validateExecutable(ctx); err != nil {
		return err
	}
	if fn == nil {
		return fmt.Errorf("rows callback must not be nil")
	}
	if err := validateTenantSQL(query, tx.allowUnsafe); err != nil {
		return tenantSQLAdmissionError(op, err)
	}
	raw, err := tx.tx.Query(ctx, query, args...)
	if err != nil {
		return classifyPGError(op, err)
	}
	callbackErr := fn(&Rows{rows: raw})
	raw.Close()
	if err := raw.Err(); err != nil && callbackErr == nil {
		callbackErr = classifyPGError(op, err)
	}
	if err := tx.finishTenantStatement(ctx); err != nil && callbackErr == nil {
		callbackErr = err
	}
	return callbackErr
}

// QueryRow is a convenience helper for materialized single-row reads.
func (tx *Tx) QueryRow(ctx context.Context, query string, args []any, dest ...any) error {
	op := "postgres.tx.query-row"
	if err := tx.validateExecutable(ctx); err != nil {
		return err
	}
	if err := validateTenantSQL(query, tx.allowUnsafe); err != nil {
		return tenantSQLAdmissionError(op, err)
	}
	if err := tx.tx.QueryRow(ctx, query, args...).Scan(dest...); err != nil {
		return classifyPGError(op, err)
	}
	return tx.finishTenantStatement(ctx)
}

func callTenantTxCallback(fn func() error) (err error, panicValue any) {
	defer func() {
		if recovered := recover(); recovered != nil {
			panicValue = recovered
		}
	}()
	err = fn()
	return err, nil
}

// Transaction opens a nested logical transaction as a savepoint. Admission is
// inherited from the outer transaction and is never rerun.
func (tx *Tx) Transaction(ctx context.Context, fn func(*Tx) error) error {
	op := "postgres.tx.savepoint"
	if err := tx.validateActive(); err != nil {
		return err
	}
	if fn == nil {
		return fmt.Errorf("transaction callback must not be nil")
	}
	tx.savepointID++
	name := fmt.Sprintf("tenant_db_sp_%d", tx.savepointID)
	if _, err := tx.tx.Exec(ctx, "SAVEPOINT "+name); err != nil {
		return classifyPGError(op, err)
	}
	nested := &Tx{tx: tx.tx, admission: tx.admission, active: true, savepointID: tx.savepointID, allowUnsafe: tx.allowUnsafe}
	callbackErr, panicValue := callTenantTxCallback(func() error { return fn(nested) })
	nested.active = false
	tx.savepointID = nested.savepointID
	if panicValue != nil {
		_, _ = tx.tx.Exec(context.Background(), "ROLLBACK TO SAVEPOINT "+name)
		_, _ = tx.tx.Exec(context.Background(), "RELEASE SAVEPOINT "+name)
		panic(panicValue)
	}
	if callbackErr != nil {
		_, rbErr := tx.tx.Exec(context.Background(), "ROLLBACK TO SAVEPOINT "+name)
		_, relErr := tx.tx.Exec(context.Background(), "RELEASE SAVEPOINT "+name)
		return errors.Join(callbackErr, classifyPGError(op, rbErr), classifyPGError(op, relErr))
	}
	if _, err := tx.tx.Exec(ctx, "RELEASE SAVEPOINT "+name); err != nil {
		_, _ = tx.tx.Exec(context.Background(), "ROLLBACK TO SAVEPOINT "+name)
		return classifyPGError(op, err)
	}
	return nil
}

// Transaction executes fn after strict lifecycle admission on a pinned backend.
// Both explicit READ WRITE and READ ONLY modes use transaction-scoped shared
// advisory locks; no tenant SQL executes outside this transactional boundary.
func (r *Runtime) Transaction(ctx context.Context, ref TenantReference, options TenantTxOptions, fn func(*Tx) error) error {
	op := "postgres.tenant.transaction"
	if r == nil || r.cluster == nil {
		return core.NewError(core.ErrorCodeDatabaseClosed, op, "PostgreSQL runtime is closed", false)
	}
	if err := r.cluster.validateOpen(op); err != nil {
		return err
	}
	if fn == nil {
		return fmt.Errorf("transaction callback must not be nil")
	}
	if options.Timeout < 0 {
		return fmt.Errorf("transaction timeout must not be negative")
	}
	key, err := r.resolveTenantKey(ctx, ref)
	if err != nil {
		r.cluster.runtime.metrics.LifecycleGuardFailures.Add(1)
		return err
	}
	if err := r.cluster.validateObservedConnectionBudget(ctx, r.cluster.runtime); err != nil {
		return err
	}
	timeout := options.Timeout
	if timeout == 0 || timeout > 30*time.Second {
		timeout = 30 * time.Second
	}
	txCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	conn, err := r.cluster.runtime.pool.Acquire(txCtx)
	if err != nil {
		return classifyPGError(op, err)
	}
	defer conn.Release()
	accessMode := pgx.ReadWrite
	if options.ReadOnly {
		accessMode = pgx.ReadOnly
	}
	rawTx, err := conn.BeginTx(txCtx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: accessMode})
	if err != nil {
		return classifyPGError(op, err)
	}
	admission, err := admitStrict(txCtx, rawTx, key, r.cluster.config.Isolation)
	if err != nil {
		r.cluster.runtime.metrics.LifecycleGuardFailures.Add(1)
		_ = rawTx.Rollback(context.Background())
		return err
	}
	tx := &Tx{tx: rawTx, admission: admission, active: true, allowUnsafe: r.cluster.config.RawSQL}
	if err := tx.verifyTenantContext(txCtx); err != nil {
		r.cluster.runtime.metrics.TenantContextFailures.Add(1)
		_ = rawTx.Rollback(context.Background())
		return err
	}
	callbackErr, panicValue := callTenantTxCallback(func() error { return fn(tx) })
	tx.active = false
	if panicValue != nil {
		_ = rawTx.Rollback(context.Background())
		panic(panicValue)
	}
	if callbackErr != nil {
		rbErr := rawTx.Rollback(context.Background())
		return errors.Join(callbackErr, classifyPGError(op, rbErr))
	}
	if err := core.ContextError(op, txCtx.Err()); err != nil {
		_ = rawTx.Rollback(context.Background())
		return err
	}
	if tx.contextErr != nil {
		_ = rawTx.Rollback(context.Background())
		return tx.contextErr
	}
	if err := tx.verifyTenantContext(txCtx); err != nil {
		r.cluster.runtime.metrics.TenantContextFailures.Add(1)
		_ = rawTx.Rollback(context.Background())
		return err
	}
	if err := rawTx.Commit(txCtx); err != nil {
		_ = rawTx.Rollback(context.Background())
		return classifyPGError(op, err)
	}
	return nil
}

// ValidateReadOnlyTransactionMode is a small diagnostic used by conformance
// tests and deployment verification to prove that explicit read-only tenant
// transactions are engine-enforced rather than advisory client labeling.
func (tx *Tx) ValidateReadOnlyTransactionMode(ctx context.Context) (bool, error) {
	var readOnly string
	if err := tx.tx.QueryRow(ctx, "SHOW transaction_read_only").Scan(&readOnly); err != nil {
		return false, classifyPGError("postgres.tx.read-only", err)
	}
	return readOnly == "on" || readOnly == "true", nil
}
