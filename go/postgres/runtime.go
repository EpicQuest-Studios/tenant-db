package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/jackc/pgx/v5"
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

// admitStrict performs the mandatory SPEC-PG §2.3 sequence inside the already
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

// validateTenantSQL rejects multiple statements and session/catalog mutation
// classes while permitting tenant DML/selects. This is not the isolation
// boundary — PostgreSQL RLS and least-privilege roles are — but it closes the
// API surface needed for controlled reset proofs.
func validateTenantSQL(query string) error {
	tokens, trailing, err := sqlLexicalTokens(query)
	if err != nil {
		return err
	}
	if trailing {
		return fmt.Errorf("%w: multiple SQL statements are forbidden", errForbiddenTenantSQL)
	}
	if len(tokens) == 0 {
		return fmt.Errorf("SQL text must not be empty")
	}
	forbidden := map[string]bool{
		"alter": true, "analyze": true, "call": true, "close": true, "cluster": true, "copy": true,
		"create": true, "deallocate": true, "declare": true, "discard": true, "do": true, "drop": true,
		"fetch": true, "grant": true, "listen": true, "notify": true, "prepare": true, "refresh": true,
		"reset": true, "revoke": true, "security": true, "set": true, "truncate": true, "unlisten": true,
		"vacuum": true, "pg_advisory_lock": true, "pg_advisory_unlock": true, "pg_advisory_xact_lock": true,
		"set role": true, "set session": true,
	}
	for _, token := range tokens {
		if forbidden[token] {
			return fmt.Errorf("%w: %s", errForbiddenTenantSQL, token)
		}
	}
	return nil
}

func sqlLexicalTokens(input string) ([]string, bool, error) {
	tokens := []string{}
	semanticTrailingSemicolon := false
	var current strings.Builder
	flush := func() {
		if current.Len() != 0 {
			tokens = append(tokens, strings.ToLower(current.String()))
			current.Reset()
		}
	}
	for i := 0; i < len(input); {
		c := input[i]
		if c == '-' && i+1 < len(input) && input[i+1] == '-' {
			flush()
			for i < len(input) && input[i] != '\n' {
				i++
			}
			continue
		}
		if c == '/' && i+1 < len(input) && input[i+1] == '*' {
			flush()
			end := strings.Index(input[i+2:], "*/")
			if end < 0 {
				return nil, false, fmt.Errorf("unterminated SQL block comment")
			}
			i += 2 + end + 2
			continue
		}
		if c == '\'' {
			flush()
			i++
			for i < len(input) {
				if input[i] == '\'' {
					if i+1 < len(input) && input[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			if i > len(input) {
				return nil, false, fmt.Errorf("unterminated SQL string")
			}
			continue
		}
		if c == '"' {
			flush()
			i++
			for i < len(input) {
				if input[i] == '"' {
					if i+1 < len(input) && input[i+1] == '"' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			continue
		}
		if c == '$' {
			// Dollar-quoted payloads are string content, including application JSON
			// literals that may themselves contain semicolons or keywords.
			endTag := 1
			for i+endTag < len(input) {
				r, _ := utf8.DecodeRuneInString(input[i+endTag:])
				if r == '$' {
					break
				}
				if !(unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_') {
					break
				}
				endTag += len(string(r))
			}
			if i+endTag < len(input) && input[i+endTag] == '$' {
				tag := input[i : i+endTag+1]
				end := strings.Index(input[i+endTag+1:], tag)
				if end < 0 {
					return nil, false, fmt.Errorf("unterminated SQL dollar-quoted string")
				}
				flush()
				i = i + endTag + 1 + end + len(tag)
				continue
			}
		}
		if c == ';' {
			flush()
			if strings.TrimSpace(input[i+1:]) != "" {
				semanticTrailingSemicolon = true
			}
			i++
			continue
		}
		r, size := utf8.DecodeRuneInString(input[i:])
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '.' {
			current.WriteRune(unicode.ToLower(r))
		} else {
			flush()
		}
		i += size
	}
	flush()
	for index, token := range tokens {
		if strings.Contains(token, ".") {
			parts := strings.Split(token, ".")
			tokens = append(tokens, parts...)
			tokens[index] = parts[0]
		}
	}
	return tokens, semanticTrailingSemicolon, nil
}

// Exec executes tenant-scoped SQL inside the pinned transaction. Bind values
// must be used for data; the statement is additionally confined to the closed
// tenant-safe profile so controlled connection release remains meaningful.
func (tx *Tx) Exec(ctx context.Context, query string, args ...any) (CommandTag, error) {
	op := "postgres.tx.exec"
	if err := tx.validateActive(); err != nil {
		return CommandTag{}, err
	}
	if err := validateTenantSQL(query); err != nil {
		return CommandTag{}, err
	}
	tag, err := tx.tx.Exec(ctx, query, args...)
	if err != nil {
		return CommandTag{}, classifyPGError(op, err)
	}
	return CommandTag{Tag: tag.String(), RowsAffected: tag.RowsAffected()}, nil
}

// Query executes a scoped query. Rows cannot escape the callback because they
// are closed before this method returns.
func (tx *Tx) Query(ctx context.Context, query string, args []any, fn func(*Rows) error) error {
	op := "postgres.tx.query"
	if err := tx.validateActive(); err != nil {
		return err
	}
	if fn == nil {
		return fmt.Errorf("rows callback must not be nil")
	}
	if err := validateTenantSQL(query); err != nil {
		return err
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
	return callbackErr
}

// QueryRow is a convenience helper for materialized single-row reads.
func (tx *Tx) QueryRow(ctx context.Context, query string, args []any, dest ...any) error {
	op := "postgres.tx.query-row"
	if err := tx.validateActive(); err != nil {
		return err
	}
	if err := validateTenantSQL(query); err != nil {
		return err
	}
	if err := tx.tx.QueryRow(ctx, query, args...).Scan(dest...); err != nil {
		return classifyPGError(op, err)
	}
	return nil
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
	nested := &Tx{tx: tx.tx, admission: tx.admission, active: true, savepointID: tx.savepointID}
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
	tx := &Tx{tx: rawTx, admission: admission, active: true}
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
