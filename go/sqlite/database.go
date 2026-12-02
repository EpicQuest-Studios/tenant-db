package sqlite

import (
	"container/list"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

type cachedStatement struct {
	key           string
	stmt          *sql.Stmt
	inUse         int
	closeWhenIdle bool
	closed        bool
}

func (e *handleEntry) statementElementLocked(key string) *list.Element {
	for element := e.statementLRU.Front(); element != nil; element = element.Next() {
		if element.Value == key {
			return element
		}
	}
	return nil
}

func (e *handleEntry) removeStatementLocked(item *cachedStatement) {
	delete(e.statements, item.key)
	if element := e.statementElementLocked(item.key); element != nil {
		e.statementLRU.Remove(element)
	}
}

// closeStatementLocked removes or logically detaches one cached statement. An
// in-flight statement is marked for close when its execution finishes; idle
// cache ownership therefore never becomes an accidental handle pin.
func (e *handleEntry) closeStatementLocked(item *cachedStatement) error {
	if item.closed {
		return nil
	}
	e.removeStatementLocked(item)
	if item.inUse > 0 {
		item.closeWhenIdle = true
		return nil
	}
	item.closed = true
	err := item.stmt.Close()
	e.statementsFinalized++
	e.manager.statementsCached.Add(-1)
	return err
}

func (e *handleEntry) evictOldestStatementLocked() error {
	element := e.statementLRU.Back()
	if element == nil {
		return nil
	}
	key, _ := element.Value.(string)
	item := e.statements[key]
	if item == nil {
		e.statementLRU.Remove(element)
		return nil
	}
	return e.closeStatementLocked(item)
}

func (m *Manager) evictOneStatementGlobally() bool {
	m.mu.Lock()
	entries := make([]*handleEntry, 0, len(m.entries))
	for _, entry := range m.entries {
		entries = append(entries, entry)
	}
	m.mu.Unlock()
	for _, entry := range entries {
		entry.cacheMu.Lock()
		hasStatements := len(entry.statements) > 0
		if hasStatements {
			_ = entry.evictOldestStatementLocked()
		}
		entry.cacheMu.Unlock()
		if hasStatements {
			return true
		}
	}
	return false
}

func (e *handleEntry) cachedStatement(ctx context.Context, query string) (*cachedStatement, error) {
	e.cacheMu.Lock()
	if element := e.statementElementLocked(query); element != nil {
		item := e.statements[query]
		if item != nil && !item.closed {
			item.inUse++
			e.statementLRU.MoveToFront(element)
			e.cacheMu.Unlock()
			return item, nil
		}
	}
	for len(e.statements) >= e.manager.cfg.StatementCachePerDB {
		_ = e.evictOldestStatementLocked()
		if len(e.statements) >= e.manager.cfg.StatementCachePerDB && e.statementLRU.Back() == nil {
			break
		}
	}
	for int(e.manager.statementsCached.Load()) >= e.manager.cfg.StatementCacheProcess {
		if !e.manager.evictOneStatementGlobally() {
			break
		}
	}
	stmt, err := e.db.PrepareContext(ctx, query)
	if err != nil {
		e.cacheMu.Unlock()
		return nil, classifyDriverError("sqlite.statement.prepare", err)
	}
	item := &cachedStatement{key: query, stmt: stmt, inUse: 1}
	e.statements[query] = item
	e.statementLRU.PushFront(query)
	e.manager.statementsCached.Add(1)
	e.cacheMu.Unlock()
	return item, nil
}

func (e *handleEntry) releaseCachedStatement(item *cachedStatement) {
	if item == nil {
		return
	}
	e.cacheMu.Lock()
	if item.inUse > 0 {
		item.inUse--
	}
	shouldClose := item.inUse == 0 && item.closeWhenIdle && !item.closed
	if shouldClose {
		item.closed = true
	}
	e.cacheMu.Unlock()
	if shouldClose {
		_ = item.stmt.Close()
		e.cacheMu.Lock()
		e.statementsFinalized++
		e.cacheMu.Unlock()
		e.manager.statementsCached.Add(-1)
	}
}

func (m *Manager) closeStatements(entry *handleEntry) (int, error) {
	entry.cacheMu.Lock()
	items := make([]*cachedStatement, 0, len(entry.statements))
	for _, item := range entry.statements {
		items = append(items, item)
	}
	entry.statements = make(map[string]*cachedStatement)
	entry.statementLRU.Init()
	for _, item := range items {
		if !item.closed {
			item.closed = true
			item.inUse = 0
		}
	}
	entry.cacheMu.Unlock()
	finalized := 0
	var first error
	for _, item := range items {
		if err := item.stmt.Close(); err != nil && first == nil {
			first = err
		}
		finalized++
		m.statementsCached.Add(-1)
	}
	entry.cacheMu.Lock()
	entry.statementsFinalized += finalized
	entry.cacheMu.Unlock()
	return finalized, first
}

func (m *Manager) acquireNested(parent *Lease, typ LeaseType) (*Lease, error) {
	if parent == nil || parent.entry == nil || parent.released.Load() {
		return nil, core.NewError(core.ErrorCodeDatabaseClosed, "sqlite.lease.nested", "parent sqlite lease has been released", false)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	entry := parent.entry
	if m.entries[entry.databaseID] != entry {
		return nil, core.NewError(core.ErrorCodeDatabaseClosed, "sqlite.lease.nested", "parent sqlite handle generation is invalid", false)
	}
	if _, ok := entry.leases[parent.id]; !ok {
		return nil, core.NewError(core.ErrorCodeDatabaseClosed, "sqlite.lease.nested", "parent sqlite lease is not active", false)
	}
	m.nextLeaseID++
	lease := &Lease{entry: entry, id: m.nextLeaseID, typ: typ, validator: parent.validator}
	entry.leases[lease.id] = lease
	entry.leasesByType[typ]++
	return lease, nil
}

// OpenDatabase acquires a typed operation lease and wraps it in the scoped
// tenant-facing database facade. The caller must call Close exactly when its
// lexical database scope ends.
func OpenDatabase(ctx context.Context, manager *Manager, request AcquireRequest) (*Database, error) {
	if manager == nil {
		return nil, fmt.Errorf("sqlite manager must not be nil")
	}
	lease, err := manager.Acquire(ctx, request)
	if err != nil {
		return nil, err
	}
	return &Database{lease: lease}, nil
}

// Database is the scoped tenant-facing SQLite facade. It never exposes the raw
// driver/pool handle and is invalid the moment its owning lease is released.
type Database struct {
	lease *Lease
}

// Lease returns the owning lease for scoped composition. Applications should
// normally treat this as opaque evidence.
func (d *Database) Lease() *Lease {
	if d == nil {
		return nil
	}
	return d.lease
}

// Close releases the owning typed lease. It is idempotent at lease level, but
// all subsequent database use is a typed DATABASE_CLOSED failure.
func (d *Database) Close() error {
	if d == nil || d.lease == nil {
		return nil
	}
	return d.lease.Release()
}

func validateSQLText(op, query string) error {
	if strings.TrimSpace(query) == "" {
		return fmt.Errorf("SQL text must not be empty")
	}
	return nil
}

// Exec executes one write-or-read statement through the handle-owned prepared
// statement cache. Arbitrary SQL is appropriate only in SQLite DATABASE mode or
// as explicitly privileged trusted SQL in shared modes.
func (d *Database) Exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	op := "sqlite.database.exec"
	if err := validateSQLText(op, query); err != nil {
		return nil, err
	}
	if err := d.lease.validateUse(ctx, op); err != nil {
		return nil, err
	}
	entry := d.lease.entry
	stmt, err := entry.cachedStatement(ctx, query)
	if err != nil {
		return nil, err
	}
	defer entry.releaseCachedStatement(stmt)
	result, err := stmt.stmt.ExecContext(ctx, args...)
	if err != nil {
		return nil, classifyDriverError(op, err)
	}
	return result, nil
}

// Rows is a scoped row cursor. It is closed before the Query callback returns;
// retaining it beyond that scope merely yields driver closed-rows errors.
type Rows struct {
	rows *sql.Rows
}

func (r *Rows) Next() bool             { return r.rows.Next() }
func (r *Rows) Scan(dest ...any) error { return r.rows.Scan(dest...) }
func (r *Rows) Columns() ([]string, error) {
	return r.rows.Columns()
}
func (r *Rows) Err() error { return r.rows.Err() }

// Query executes query and invokes fn with a rows cursor pinned by a nested
// rows lease. Close errors participate in the operation outcome.
func (d *Database) Query(ctx context.Context, query string, args []any, fn func(*Rows) error) error {
	op := "sqlite.database.query"
	if err := validateSQLText(op, query); err != nil {
		return err
	}
	if fn == nil {
		return fmt.Errorf("rows callback must not be nil")
	}
	if err := d.lease.validateUse(ctx, op); err != nil {
		return err
	}
	rowsLease, err := d.lease.entry.manager.acquireNested(d.lease, LeaseRows)
	if err != nil {
		return err
	}
	defer rowsLease.Release()
	entry := d.lease.entry
	stmt, err := entry.cachedStatement(ctx, query)
	if err != nil {
		return err
	}
	defer entry.releaseCachedStatement(stmt)
	raw, err := stmt.stmt.QueryContext(ctx, args...)
	if err != nil {
		return classifyDriverError(op, err)
	}
	rows := &Rows{rows: raw}
	callbackErr := fn(rows)
	closeErr := raw.Close()
	if err := raw.Err(); err != nil && callbackErr == nil {
		callbackErr = classifyDriverError(op, err)
	}
	if closeErr != nil {
		closeErr = classifyDriverError(op, closeErr)
	}
	return errors.Join(callbackErr, closeErr)
}
