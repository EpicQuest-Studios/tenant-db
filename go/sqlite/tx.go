package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// TxOptions distinguishes explicit read-only transactions from the default
// BEGIN IMMEDIATE read-write transaction. Timeout is bounded by the mandatory
// correctness-profile maximum even when a larger value is supplied.
type TxOptions struct {
	ReadOnly bool
	Timeout  time.Duration
}

// Tx is a non-concurrent scoped transaction on one pinned *sql.Conn. Nested
// logical transactions are internally generated savepoints.
type Tx struct {
	lease       *Lease
	conn        *sql.Conn
	readOnly    bool
	active      bool
	savepointID int
}

func (tx *Tx) validate(ctx context.Context, op string) error {
	if tx == nil || !tx.active {
		return core.NewError(core.ErrorCodeDatabaseClosed, op, "sqlite transaction is no longer active", false)
	}
	return tx.lease.validateUse(ctx, op)
}

// Exec executes SQL on the pinned transaction connection.
func (tx *Tx) Exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	op := "sqlite.tx.exec"
	if strings.TrimSpace(query) == "" {
		return nil, fmt.Errorf("SQL text must not be empty")
	}
	if err := tx.validate(ctx, op); err != nil {
		return nil, err
	}
	result, err := tx.conn.ExecContext(ctx, query, args...)
	if err != nil {
		return nil, classifyDriverError(op, err)
	}
	return result, nil
}

// Query executes a scoped query inside the transaction. Rows are closed before
// fn returns and cannot pin the transaction beyond its lexical scope.
func (tx *Tx) Query(ctx context.Context, query string, args []any, fn func(*Rows) error) error {
	op := "sqlite.tx.query"
	if strings.TrimSpace(query) == "" {
		return fmt.Errorf("SQL text must not be empty")
	}
	if fn == nil {
		return fmt.Errorf("rows callback must not be nil")
	}
	if err := tx.validate(ctx, op); err != nil {
		return err
	}
	rowsLease, err := tx.lease.entry.manager.acquireNested(tx.lease, LeaseRows)
	if err != nil {
		return err
	}
	defer rowsLease.Release()
	raw, err := tx.conn.QueryContext(ctx, query, args...)
	if err != nil {
		return classifyDriverError(op, err)
	}
	callbackErr := fn(&Rows{rows: raw})
	closeErr := raw.Close()
	if err := raw.Err(); err != nil && callbackErr == nil {
		callbackErr = classifyDriverError(op, err)
	}
	if closeErr != nil {
		closeErr = classifyDriverError(op, closeErr)
	}
	return errors.Join(callbackErr, closeErr)
}

// Transaction runs a nested logical transaction as a savepoint. Rollback of
// the nested scope never commits or rolls back the outer transaction.
func (tx *Tx) Transaction(ctx context.Context, fn func(*Tx) error) error {
	op := "sqlite.tx.savepoint"
	if fn == nil {
		return fmt.Errorf("transaction callback must not be nil")
	}
	if err := tx.validate(ctx, op); err != nil {
		return err
	}
	tx.savepointID++
	name := fmt.Sprintf("tenant_db_sp_%d", tx.savepointID)
	if _, err := tx.conn.ExecContext(ctx, "SAVEPOINT "+name); err != nil {
		return classifyDriverError(op, err)
	}
	nested := &Tx{lease: tx.lease, conn: tx.conn, readOnly: tx.readOnly, active: true, savepointID: tx.savepointID}
	callbackErr, panicValue := callTransactionCallback(func() error { return fn(nested) })
	nested.active = false
	tx.savepointID = nested.savepointID
	if panicValue != nil {
		_, _ = tx.conn.ExecContext(context.Background(), "ROLLBACK TO SAVEPOINT "+name)
		_, _ = tx.conn.ExecContext(context.Background(), "RELEASE SAVEPOINT "+name)
		panic(panicValue)
	}
	if callbackErr != nil {
		_, rbErr := tx.conn.ExecContext(context.Background(), "ROLLBACK TO SAVEPOINT "+name)
		_, relErr := tx.conn.ExecContext(context.Background(), "RELEASE SAVEPOINT "+name)
		return errors.Join(callbackErr, classifyDriverError(op, rbErr), classifyDriverError(op, relErr))
	}
	if err := core.ContextError(op, contextOrBackground(ctx).Err()); err != nil {
		_, _ = tx.conn.ExecContext(context.Background(), "ROLLBACK TO SAVEPOINT "+name)
		_, _ = tx.conn.ExecContext(context.Background(), "RELEASE SAVEPOINT "+name)
		return err
	}
	if _, err := tx.conn.ExecContext(ctx, "RELEASE SAVEPOINT "+name); err != nil {
		_, _ = tx.conn.ExecContext(context.Background(), "ROLLBACK TO SAVEPOINT "+name)
		return classifyDriverError(op, err)
	}
	return nil
}

func callTransactionCallback(fn func() error) (err error, panicValue any) {
	defer func() {
		if recovered := recover(); recovered != nil {
			panicValue = recovered
		}
	}()
	err = fn()
	return err, nil
}

// Transaction executes fn in a pinned transaction. Read-write transactions use
// BEGIN IMMEDIATE; explicitly read-only transactions use deferred BEGIN plus
// PRAGMA query_only enforcement on the single pinned connection.
func (d *Database) Transaction(ctx context.Context, options TxOptions, fn func(*Tx) error) error {
	op := "sqlite.database.transaction"
	ctx = contextOrBackground(ctx)
	if fn == nil {
		return fmt.Errorf("transaction callback must not be nil")
	}
	if options.Timeout < 0 {
		return fmt.Errorf("transaction timeout must not be negative")
	}
	if err := d.lease.validateUse(ctx, op); err != nil {
		return err
	}
	maximum := d.lease.entry.manager.cfg.MaxWriteTxDuration
	if options.ReadOnly {
		maximum = d.lease.entry.manager.cfg.MaxReadTxDuration
	}
	timeout := options.Timeout
	if timeout == 0 || timeout > maximum {
		timeout = maximum
	}
	txCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	conn, err := d.lease.entry.db.Conn(txCtx)
	if err != nil {
		return classifyDriverError(op, err)
	}
	queryOnly := false
	connClose := func() error { return conn.Close() }
	defer func() {
		if queryOnly {
			resetCtx, resetCancel := context.WithTimeout(context.Background(), time.Second)
			_, _ = conn.ExecContext(resetCtx, "PRAGMA query_only = OFF")
			resetCancel()
		}
		_ = connClose()
	}()
	if options.ReadOnly {
		if _, err := conn.ExecContext(txCtx, "PRAGMA query_only = ON"); err != nil {
			return classifyDriverError(op, err)
		}
		queryOnly = true
	}
	begin := "BEGIN IMMEDIATE"
	if options.ReadOnly {
		begin = "BEGIN"
	}
	if _, err := conn.ExecContext(txCtx, begin); err != nil {
		return classifyDriverError(op, err)
	}
	tx := &Tx{lease: d.lease, conn: conn, readOnly: options.ReadOnly, active: true}
	callbackErr, panicValue := callTransactionCallback(func() error { return fn(tx) })
	tx.active = false
	finish := func(sqlText string) error {
		finishCtx, finishCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer finishCancel()
		_, err := conn.ExecContext(finishCtx, sqlText)
		return err
	}
	if panicValue != nil {
		_ = finish("ROLLBACK")
		panic(panicValue)
	}
	if callbackErr != nil {
		rbErr := finish("ROLLBACK")
		return errors.Join(callbackErr, classifyDriverError(op, rbErr))
	}
	if err := core.ContextError(op, txCtx.Err()); err != nil {
		_ = finish("ROLLBACK")
		return err
	}
	if err := finish("COMMIT"); err != nil {
		_ = finish("ROLLBACK")
		return classifyDriverError(op, err)
	}
	return nil
}
