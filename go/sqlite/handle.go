package sqlite

import (
	"container/list"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// HandleState is the externally visible handle lifecycle state.
type HandleState string

const (
	HandleAbsent      HandleState = "absent"
	HandleOpening     HandleState = "opening"
	HandleActive      HandleState = "active"
	HandleDraining    HandleState = "draining"
	HandleClosing     HandleState = "closing"
	HandleClosed      HandleState = "closed"
	HandleDeleting    HandleState = "deleting"
	HandleFenced      HandleState = "fenced"
	HandleFailed      HandleState = "failed"
	HandleQuarantined HandleState = "quarantined"
)

func (s HandleState) openCounted() bool {
	switch s {
	case HandleOpening, HandleActive, HandleDraining, HandleClosing:
		return true
	default:
		return false
	}
}

// LeaseType classifies every object that pins an open database handle.
type LeaseType string

const (
	LeaseOperation      LeaseType = "operation"
	LeaseTransaction    LeaseType = "transaction"
	LeaseRows           LeaseType = "rows"
	LeaseStatement      LeaseType = "statement"
	LeaseBackup         LeaseType = "backup"
	LeaseReconciliation LeaseType = "reconciliation"
	LeaseCheckpoint     LeaseType = "checkpoint"
	LeaseRestore        LeaseType = "restore"
	LeaseMaintenance    LeaseType = "maintenance"
	LeaseProvisioning   LeaseType = "provisioning"
)

// AccessValidator is the engine-injected lifecycle/ownership admission port.
// Implementations live outside sqlite and must be side-effect-free. The epoch
// argument is the immutable owner epoch bound to this handle generation at
// acquisition; it is never the manager generation.
type AccessValidator interface {
	ValidateDatabaseAccess(ctx context.Context, databaseID core.DatabaseId, ownerEpoch int64) error
}

// AccessValidatorFunc adapts a function to AccessValidator.
type AccessValidatorFunc func(ctx context.Context, databaseID core.DatabaseId, ownerEpoch int64) error

func (f AccessValidatorFunc) ValidateDatabaseAccess(ctx context.Context, databaseID core.DatabaseId, ownerEpoch int64) error {
	return f(ctx, databaseID, ownerEpoch)
}

// AcquireRequest is one typed lease acquisition. Create and metadata fields are
// provisioning-only; ordinary serving opens never create missing database files.
type AcquireRequest struct {
	DatabaseID            core.DatabaseId
	ShardID               uint32
	Type                  LeaseType
	Create                bool
	InitializeIdentity    *IdentityMetadata
	InitializeSchemaState *SchemaStateMetadata
	// ExpectedIdentity is the complete tenant-incarnation identity expected in
	// embedded metadata on every non-create open. Create-only initialization uses
	// InitializeIdentity instead.
	ExpectedIdentity *IdentityMetadata
	// OwnerEpoch is the placement fencing token under which the handle generation
	// is admitted. It is immutable for the life of that handle generation.
	OwnerEpoch int64
	Validator  AccessValidator
}

// DrainReport is the SPEC.md §17.5.2 drain evidence shape.
type DrainReport struct {
	DatabaseID          core.DatabaseId `json:"databaseId"`
	Generation          int64           `json:"generation"`
	Reason              string          `json:"reason"`
	Deadline            time.Time       `json:"deadline"`
	InitialLeaseCount   int             `json:"initialLeaseCount"`
	RemainingLeaseCount int             `json:"remainingLeaseCount"`
	CancelledLeaseCount int             `json:"cancelledLeaseCount"`
	LeasesByType        map[string]int  `json:"leasesByType"`
	ZeroLeasesReached   bool            `json:"zeroLeasesReached"`
	LeakedWorkRefs      []string        `json:"leakedWorkRefs,omitempty"`
	DurationMS          int64           `json:"durationMs"`
	ErrorCode           string          `json:"errorCode,omitempty"`
}

// CloseReport is the SPEC.md §17.5.2 close verification evidence shape.
type CloseReport struct {
	DatabaseID          core.DatabaseId `json:"databaseId"`
	Generation          int64           `json:"generation"`
	StatementsFinalized int             `json:"statementsFinalized"`
	ConnectionsClosed   int             `json:"connectionsClosed"`
	ObjectsOutstanding  int             `json:"objectsOutstanding"`
	CloseAttempted      bool            `json:"closeAttempted"`
	CloseVerified       bool            `json:"closeVerified"`
	SidecarState        string          `json:"sidecarState"`
	Outcome             string          `json:"outcome"`
	ErrorCode           string          `json:"errorCode,omitempty"`
}

// HandleReport is point-in-time resource accounting for one handle generation.
type HandleReport struct {
	DatabaseID          core.DatabaseId `json:"databaseId"`
	Generation          int64           `json:"generation"`
	State               HandleState     `json:"state"`
	Path                string          `json:"path"`
	LeaseCount          int             `json:"leaseCount"`
	LeasesByType        map[string]int  `json:"leasesByType"`
	CachedStatements    int             `json:"cachedStatements"`
	StatementsFinalized int             `json:"statementsFinalized"`
	OpenedAt            time.Time       `json:"openedAt,omitempty"`
	LastUsedAt          time.Time       `json:"lastUsedAt,omitempty"`
	CloseReport         *CloseReport    `json:"closeReport,omitempty"`
	ErrorCode           string          `json:"errorCode,omitempty"`
}

// PoolReport is process-local SQLite handle/resource accounting.
type PoolReport struct {
	MaxOpenDatabases         int            `json:"maxOpenDatabases"`
	OpenDatabases            int            `json:"openDatabases"`
	EntriesByState           map[string]int `json:"entriesByState"`
	LeasesOutstanding        int            `json:"leasesOutstanding"`
	LeasesByType             map[string]int `json:"leasesByType"`
	StatementsCached         int            `json:"statementsCached"`
	StatementCacheProcessCap int            `json:"statementCacheProcessCap"`
	TotalOpens               int64          `json:"totalOpens"`
	TotalOpenFailures        int64          `json:"totalOpenFailures"`
	TotalEvictions           int64          `json:"totalEvictions"`
	TotalCloses              int64          `json:"totalCloses"`
	VerifiedCloses           int64          `json:"verifiedCloses"`
	FailedCloses             int64          `json:"failedCloses"`
	ManagerClosed            bool           `json:"managerClosed"`
}

type stmtCacheEntry struct {
	stmt *sql.Stmt
	seq  uint64
}

type handleEntry struct {
	manager    *Manager
	databaseID core.DatabaseId
	shardID    uint32
	path       string
	generation int64
	ownerEpoch int64

	state            HandleState
	db               *sql.DB
	openErr          error
	done             chan struct{}
	failureExpiresAt time.Time
	openedAt         time.Time
	lastUsedAt       time.Time

	leases       map[int64]*Lease
	leasesByType map[LeaseType]int
	notify       chan struct{}

	cacheMu             sync.Mutex
	statements          map[string]*cachedStatement
	statementLRU        *list.List
	statementsFinalized int

	closeReport *CloseReport
	draining    bool
	drainReason string
}

func (e *handleEntry) signalLocked() {
	close(e.notify)
	e.notify = make(chan struct{})
}

// Manager owns all embedded SQLite handle state for one process/storage root.
// It is safe for concurrent use after construction; Start only enables the idle
// eviction sweep and is idempotent.
type Manager struct {
	cfg Config

	mu               sync.Mutex
	entries          map[core.DatabaseId]*handleEntry
	nextGeneration   int64
	nextLeaseID      int64
	statementSeq     uint64
	statementsCached atomic.Int64
	closed           bool
	started          bool
	stopSweep        chan struct{}
	sweepDone        chan struct{}
	closeReports     map[core.DatabaseId]CloseReport

	totalOpens        int64
	totalOpenFailures int64
	totalEvictions    int64
	totalCloses       int64
	verifiedCloses    int64
	failedCloses      int64
}

func NewManager(cfg Config) *Manager {
	cfg = cfg.withDefaults()
	return &Manager{
		cfg:          cfg,
		entries:      make(map[core.DatabaseId]*handleEntry),
		closeReports: make(map[core.DatabaseId]CloseReport),
	}
}

func (m *Manager) Config() Config { return m.cfg }

func (m *Manager) Start(ctx context.Context) error {
	if err := core.ContextError("sqlite.manager.start", contextOrBackground(ctx).Err()); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return core.NewError(core.ErrorCodeDatabaseClosed, "sqlite.manager.start", "sqlite manager is closed", false)
	}
	if m.started {
		return nil
	}
	m.started = true
	m.stopSweep = make(chan struct{})
	m.sweepDone = make(chan struct{})
	go m.idleSweep(m.stopSweep, m.sweepDone)
	return nil
}

func (m *Manager) idleSweep(stop <-chan struct{}, done chan<- struct{}) {
	defer close(done)
	interval := m.cfg.IdleCloseAfter / 4
	if interval < 10*time.Millisecond {
		interval = 10 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case now := <-ticker.C:
			m.closeIdleExpired(context.Background(), now)
		}
	}
}

func (m *Manager) closeIdleExpired(ctx context.Context, now time.Time) {
	for _, victim := range m.idleVictims(now) {
		_, _, _ = m.Evict(ctx, victim, "idle-close", now.Add(5*time.Second))
	}
}

func (m *Manager) idleVictims(now time.Time) []core.DatabaseId {
	m.mu.Lock()
	defer m.mu.Unlock()
	var victims []core.DatabaseId
	for id, entry := range m.entries {
		if entry.state == HandleActive && len(entry.leases) == 0 && now.Sub(entry.lastUsedAt) >= m.cfg.IdleCloseAfter {
			victims = append(victims, id)
		}
	}
	return victims
}

func (m *Manager) openEntryCountLocked() int {
	count := 0
	for _, entry := range m.entries {
		if entry.state.openCounted() {
			count++
		}
	}
	return count
}

// Acquire opens or reuses one handle generation and returns a typed lease.
// Concurrent first opens are singleflighted before filesystem/driver work.
func (m *Manager) Acquire(ctx context.Context, request AcquireRequest) (*Lease, error) {
	ctx = contextOrBackground(ctx)
	if err := core.ContextError("sqlite.handle.acquire", ctx.Err()); err != nil {
		return nil, err
	}
	if request.Type == "" {
		request.Type = LeaseOperation
	}
	if err := request.DatabaseID.Validate(); err != nil {
		return nil, core.WrapError(core.ErrorCodeProvisioningFailed, "sqlite.handle.acquire", "invalid database identity", false, err)
	}
	if err := core.ValidateVirtualShardId(request.ShardID); err != nil {
		return nil, core.WrapError(core.ErrorCodeProvisioningFailed, "sqlite.handle.acquire", "invalid shard identity", false, err)
	}
	for {
		m.mu.Lock()
		if m.closed {
			m.mu.Unlock()
			return nil, core.NewError(core.ErrorCodeDatabaseClosed, "sqlite.handle.acquire", "sqlite manager is closed", false)
		}
		entry := m.entries[request.DatabaseID]
		if entry != nil && entry.state == HandleFailed && !entry.failureExpiresAt.IsZero() && time.Now().Before(entry.failureExpiresAt) {
			err := entry.openErr
			m.mu.Unlock()
			return nil, err
		}
		if entry != nil && entry.state == HandleFailed {
			delete(m.entries, request.DatabaseID)
			entry = nil
		}
		if entry == nil {
			if m.openEntryCountLocked() >= m.cfg.MaxOpenDatabases {
				m.mu.Unlock()
				return nil, core.NewError(core.ErrorCodeHandleExhausted, "sqlite.handle.acquire", "maximum open sqlite databases reached", false).
					WithDetails(core.JSONObject{"maxOpenDatabases": m.cfg.MaxOpenDatabases})
			}
			m.nextGeneration++
			entry = &handleEntry{
				manager: m, databaseID: request.DatabaseID, shardID: request.ShardID,
				generation: m.nextGeneration, ownerEpoch: request.OwnerEpoch, state: HandleOpening, done: make(chan struct{}),
				leases: make(map[int64]*Lease), leasesByType: make(map[LeaseType]int),
				notify: make(chan struct{}), statements: make(map[string]*cachedStatement), statementLRU: list.New(),
			}
			m.entries[request.DatabaseID] = entry
			m.totalOpens++
			m.mu.Unlock()
			err := m.openEntry(ctx, entry, request)
			m.finishOpen(entry, err)
			if err != nil {
				return nil, err
			}
			continue
		}

		switch entry.state {
		case HandleOpening:
			done := entry.done
			m.mu.Unlock()
			select {
			case <-done:
				// Loop and either acquire on the active handle or share the open failure.
				continue
			case <-ctx.Done():
				return nil, core.ContextError("sqlite.handle.acquire", ctx.Err())
			}
		case HandleActive:
			if request.Validator != nil {
				m.mu.Unlock()
				if err := request.Validator.ValidateDatabaseAccess(ctx, request.DatabaseID, entry.ownerEpoch); err != nil {
					return nil, err
				}
				m.mu.Lock()
				// Revalidate the exact entry/generation/state after the asynchronous suspension.
				current := m.entries[request.DatabaseID]
				if current != entry || entry.generation != current.generation || entry.state != HandleActive {
					m.mu.Unlock()
					continue
				}
			}
			m.nextLeaseID++
			lease := &Lease{
				entry: entry, id: m.nextLeaseID, typ: request.Type,
				validator: request.Validator,
			}
			entry.leases[lease.id] = lease
			entry.leasesByType[request.Type]++
			entry.lastUsedAt = time.Now().UTC()
			m.mu.Unlock()
			return lease, nil
		case HandleDraining, HandleClosing, HandleClosed:
			m.mu.Unlock()
			return nil, core.NewError(core.ErrorCodeDatabaseClosed, "sqlite.handle.acquire", "sqlite database handle is closing or closed", false)
		case HandleDeleting:
			m.mu.Unlock()
			return nil, core.NewError(core.ErrorCodeTenantDeleting, "sqlite.handle.acquire", "sqlite database is deleting", false)
		case HandleFenced:
			m.mu.Unlock()
			return nil, core.NewError(core.ErrorCodeOwnerFenced, "sqlite.handle.acquire", "sqlite database owner is fenced", false)
		case HandleFailed, HandleQuarantined:
			err := entry.openErr
			m.mu.Unlock()
			if err != nil {
				return nil, err
			}
			return nil, core.NewError(core.ErrorCodeDatabaseClosed, "sqlite.handle.acquire", "sqlite database handle is not reusable", false)
		default:
			m.mu.Unlock()
			return nil, core.NewError(core.ErrorCodeDatabaseClosed, "sqlite.handle.acquire", "sqlite database handle is absent", false)
		}
	}
}

func (m *Manager) openEntry(ctx context.Context, entry *handleEntry, request AcquireRequest) error {
	path, err := CanonicalDatabasePath(m.cfg.StorageRoot, request.ShardID, request.DatabaseID)
	if err != nil {
		return core.WrapError(core.ErrorCodeProvisioningFailed, "sqlite.handle.open", "unsafe sqlite database path", false, err)
	}
	entry.path = path
	if !request.Create {
		if _, err := os.Lstat(path); err != nil {
			if os.IsNotExist(err) {
				return core.NewError(core.ErrorCodeDatabaseCorrupt, "sqlite.handle.open", "active tenant sqlite file is missing", false)
			}
			return core.WrapError(core.ErrorCodeDatabaseCorrupt, "sqlite.handle.open", "cannot inspect sqlite tenant file", false, err)
		}
	} else if err := prepareDatabaseDirectories(path); err != nil {
		return core.WrapError(core.ErrorCodeProvisioningFailed, "sqlite.handle.open", "cannot prepare sqlite tenant directories", false, err)
	}
	db, err := openSQLDB(path, m.cfg)
	if err != nil {
		return core.WrapError(core.ErrorCodeDatabaseCorrupt, "sqlite.handle.open", "cannot construct sqlite database handle", false, err)
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return classifyDriverError("sqlite.handle.open.conn", err)
	}
	if err := applyRequiredPragmas(ctx, conn, m.cfg, request.Create); err != nil {
		_ = conn.Close()
		_ = db.Close()
		return core.WrapError(core.ErrorCodeDatabaseCorrupt, "sqlite.handle.open.pragmas", "sqlite pragma validation failed", false, err)
	}
	if request.Create && request.InitializeIdentity != nil {
		schemaState := SchemaStateMetadata{}
		if request.InitializeSchemaState != nil {
			schemaState = *request.InitializeSchemaState
		}
		if err := InitializeOrValidateMetadata(ctx, conn, *request.InitializeIdentity, schemaState); err != nil {
			_ = conn.Close()
			_ = db.Close()
			return core.WrapError(core.ErrorCodeProvisioningFailed, "sqlite.handle.open.metadata", "tenant-db metadata initialization failed", false, err)
		}
	} else {
		if err := ValidateMetadata(ctx, conn, request.ExpectedIdentity); err != nil {
			_ = conn.Close()
			_ = db.Close()
			if core.IsCode(err, core.ErrorCodeOwnerMoved) {
				return err
			}
			return core.WrapError(core.ErrorCodeDatabaseCorrupt, "sqlite.handle.open.metadata", "tenant-db metadata validation failed", false, err)
		}
	}
	if err := conn.Close(); err != nil {
		_ = db.Close()
		return classifyDriverError("sqlite.handle.open.closeconn", err)
	}
	entry.db = db
	entry.openedAt = time.Now().UTC()
	entry.lastUsedAt = entry.openedAt
	if !request.Create {
		// Driver open, pragma validation and the first metadata read all suspend.
		// Re-read the bytes on the publishable handle immediately before ownership
		// revalidation so a swapped/foreign file cannot be admitted on stale evidence.
		if err := validateMetadataOnDB(ctx, db, request.ExpectedIdentity); err != nil {
			_ = db.Close()
			entry.db = nil
			if core.IsCode(err, core.ErrorCodeOwnerMoved) {
				return err
			}
			return core.WrapError(core.ErrorCodeDatabaseCorrupt, "sqlite.handle.open.revalidate-metadata", "tenant-db metadata revalidation failed", false, err)
		}
	}
	if request.Validator != nil {
		if err := request.Validator.ValidateDatabaseAccess(ctx, request.DatabaseID, entry.ownerEpoch); err != nil {
			_ = db.Close()
			entry.db = nil
			return err
		}
	}
	return nil
}

func validateMetadataOnDB(ctx context.Context, db *sql.DB, expected *IdentityMetadata) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return classifyDriverError("sqlite.handle.open.validate.conn", err)
	}
	err = ValidateMetadata(ctx, conn, expected)
	closeErr := conn.Close()
	return errors.Join(err, closeErr)
}

func (m *Manager) finishOpen(entry *handleEntry, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err != nil {
		entry.state = HandleFailed
		entry.openErr = err
		entry.failureExpiresAt = time.Now().Add(m.cfg.OpenFailureBackoff)
		m.totalOpenFailures++
		if code, ok := core.CodeOf(err); ok {
			entry.openErr = core.NewError(code, "sqlite.handle.open", "shared sqlite open failure", false).WithCause(err)
		}
	} else {
		entry.state = HandleActive
	}
	close(entry.done)
	entry.signalLocked()
}

// Lease is a typed handle pin. It is cheap to copy only by pointer and must be
// released exactly in lexical scope; backend use after release fails before I/O.
type Lease struct {
	entry     *handleEntry
	id        int64
	typ       LeaseType
	validator AccessValidator
	released  atomic.Bool
}

func (l *Lease) Type() LeaseType { return l.typ }
func (l *Lease) DatabaseID() core.DatabaseId {
	if l == nil || l.entry == nil {
		return ""
	}
	return l.entry.databaseID
}
func (l *Lease) Generation() int64 {
	if l == nil || l.entry == nil {
		return 0
	}
	return l.entry.generation
}

// Release releases the typed lease. Release is idempotent; use of database
// methods after release is not.
func (l *Lease) Release() error {
	if l == nil || l.entry == nil {
		return nil
	}
	if !l.released.CompareAndSwap(false, true) {
		return nil
	}
	m := l.entry.manager
	m.mu.Lock()
	if current, ok := l.entry.leases[l.id]; ok && current == l {
		delete(l.entry.leases, l.id)
		l.entry.leasesByType[l.typ]--
		if l.entry.leasesByType[l.typ] <= 0 {
			delete(l.entry.leasesByType, l.typ)
		}
		l.entry.lastUsedAt = time.Now().UTC()
		l.entry.signalLocked()
	}
	m.mu.Unlock()
	return nil
}

func (l *Lease) validateUse(ctx context.Context, op string) error {
	if l == nil || l.entry == nil || l.released.Load() {
		return core.NewError(core.ErrorCodeDatabaseClosed, op, "sqlite lease has been released", false)
	}
	if err := core.ContextError(op, contextOrBackground(ctx).Err()); err != nil {
		return err
	}
	m := l.entry.manager
	m.mu.Lock()
	entry := l.entry
	current := m.entries[entry.databaseID]
	valid := current == entry && entry.db != nil &&
		entry.state == HandleActive
	m.mu.Unlock()
	if !valid {
		return core.NewError(core.ErrorCodeDatabaseClosed, op, "sqlite handle generation is no longer valid", false)
	}
	if l.validator != nil {
		if err := l.validator.ValidateDatabaseAccess(ctx, entry.databaseID, entry.ownerEpoch); err != nil {
			return err
		}
		// Ownership validation performs control-plane I/O and therefore suspends.
		// The exact handle incarnation must still be active when the continuation resumes.
		m.mu.Lock()
		current = m.entries[entry.databaseID]
		valid = current == entry && entry.db != nil && entry.state == HandleActive
		m.mu.Unlock()
		if !valid {
			return core.NewError(core.ErrorCodeDatabaseClosed, op, "sqlite handle generation changed during ownership validation", false)
		}
	}
	return nil
}

// Database returns the scoped tenant database facade pinned by this lease.
func (l *Lease) Database() *Database { return &Database{lease: l} }

func copyLeaseTypes(in map[LeaseType]int) map[string]int {
	out := make(map[string]int, len(in))
	for typ, count := range in {
		out[string(typ)] = count
	}
	return out
}

// HandleReport returns resource accounting for the current or most recently
// retained failed handle generation.
func (m *Manager) HandleReport(databaseID core.DatabaseId) (HandleReport, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry := m.entries[databaseID]
	if entry == nil {
		if report, ok := m.closeReports[databaseID]; ok {
			return HandleReport{DatabaseID: databaseID, Generation: report.Generation, State: HandleClosed,
				LeasesByType: map[string]int{}, CloseReport: &report}, nil
		}
		return HandleReport{}, core.NewError(core.ErrorCodeOwnerNotFound, "sqlite.handle.report", "sqlite handle is absent", false)
	}
	report := HandleReport{
		DatabaseID: databaseID, Generation: entry.generation, State: entry.state, Path: entry.path,
		LeaseCount: len(entry.leases), LeasesByType: copyLeaseTypes(entry.leasesByType),
		OpenedAt: entry.openedAt, LastUsedAt: entry.lastUsedAt,
	}
	entry.cacheMu.Lock()
	report.CachedStatements = len(entry.statements)
	report.StatementsFinalized = entry.statementsFinalized
	entry.cacheMu.Unlock()
	if entry.closeReport != nil {
		copy := *entry.closeReport
		report.CloseReport = &copy
	}
	if entry.openErr != nil {
		if code, ok := core.CodeOf(entry.openErr); ok {
			report.ErrorCode = string(code)
		}
	}
	return report, nil
}

// PoolReport returns process-local handle and statement-cache accounting.
func (m *Manager) PoolReport() PoolReport {
	m.mu.Lock()
	defer m.mu.Unlock()
	report := PoolReport{
		MaxOpenDatabases: m.cfg.MaxOpenDatabases,
		EntriesByState:   make(map[string]int), LeasesByType: make(map[string]int),
		StatementCacheProcessCap: m.cfg.StatementCacheProcess,
		StatementsCached:         int(m.statementsCached.Load()),
		TotalOpens:               m.totalOpens, TotalOpenFailures: m.totalOpenFailures,
		TotalEvictions: m.totalEvictions, TotalCloses: m.totalCloses,
		VerifiedCloses: m.verifiedCloses, FailedCloses: m.failedCloses,
		ManagerClosed: m.closed,
	}
	for _, entry := range m.entries {
		report.EntriesByState[string(entry.state)]++
		if entry.state.openCounted() {
			report.OpenDatabases++
		}
		report.LeasesOutstanding += len(entry.leases)
		for typ, count := range entry.leasesByType {
			report.LeasesByType[string(typ)] += count
		}
	}
	return report
}

func (m *Manager) awaitZeroLeases(ctx context.Context, entry *handleEntry, reason string, deadline time.Time, initial int, started time.Time) (DrainReport, error) {
	for {
		m.mu.Lock()
		remaining := len(entry.leases)
		byType := copyLeaseTypes(entry.leasesByType)
		notify := entry.notify
		if remaining == 0 {
			report := DrainReport{DatabaseID: entry.databaseID, Generation: entry.generation, Reason: reason,
				Deadline: deadline, InitialLeaseCount: initial, RemainingLeaseCount: 0,
				LeasesByType: byType, ZeroLeasesReached: true, DurationMS: time.Since(started).Milliseconds()}
			m.mu.Unlock()
			return report, nil
		}
		m.mu.Unlock()
		now := time.Now()
		if !now.Before(deadline) {
			m.mu.Lock()
			remaining = len(entry.leases)
			byType = copyLeaseTypes(entry.leasesByType)
			leaked := make([]string, 0, remaining)
			for id, lease := range entry.leases {
				leaked = append(leaked, fmt.Sprintf("%s/%d", lease.typ, id))
			}
			sort.Strings(leaked)
			m.mu.Unlock()
			report := DrainReport{DatabaseID: entry.databaseID, Generation: entry.generation, Reason: reason,
				Deadline: deadline, InitialLeaseCount: initial, RemainingLeaseCount: remaining,
				CancelledLeaseCount: remaining, LeasesByType: byType, ZeroLeasesReached: false,
				LeakedWorkRefs: leaked, DurationMS: time.Since(started).Milliseconds(), ErrorCode: string(core.ErrorCodeDeadlineExceeded)}
			return report, core.NewError(core.ErrorCodeDeadlineExceeded, "sqlite.handle.drain", "timed out waiting for sqlite leases to drain", true)
		}
		wait := time.Until(deadline)
		if wait > 10*time.Millisecond {
			wait = 10 * time.Millisecond
		}
		timer := time.NewTimer(wait)
		select {
		case <-notify:
		case <-timer.C:
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return DrainReport{}, core.ContextError("sqlite.handle.drain", ctx.Err())
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}
}

// Drain transitions the entry before waiting, so new acquisitions fail while
// existing leases are given a bounded opportunity to finish.
func (m *Manager) Drain(ctx context.Context, databaseID core.DatabaseId, reason string, deadline time.Time) (DrainReport, error) {
	ctx = contextOrBackground(ctx)
	started := time.Now()
	m.mu.Lock()
	entry := m.entries[databaseID]
	if entry == nil {
		m.mu.Unlock()
		return DrainReport{}, core.NewError(core.ErrorCodeOwnerNotFound, "sqlite.handle.drain", "sqlite handle is absent", false)
	}
	if entry.state == HandleActive {
		entry.state = HandleDraining
		entry.draining = true
		entry.drainReason = reason
		entry.signalLocked()
	}
	initial := len(entry.leases)
	m.mu.Unlock()
	return m.awaitZeroLeases(ctx, entry, reason, deadline, initial, started)
}

func (m *Manager) closeEntry(ctx context.Context, entry *handleEntry) CloseReport {
	started := time.Now()
	_ = started
	m.mu.Lock()
	if entry.state != HandleClosing {
		entry.state = HandleClosing
		entry.signalLocked()
	}
	m.mu.Unlock()

	statementsFinalized, statementErr := m.closeStatements(entry)
	report := CloseReport{DatabaseID: entry.databaseID, Generation: entry.generation,
		StatementsFinalized: statementsFinalized, CloseAttempted: true,
		SidecarState: walSidecarState(entry.path)}
	m.mu.Lock()
	report.ObjectsOutstanding = len(entry.leases)
	m.mu.Unlock()
	var closeErr error
	if entry.db != nil {
		closeErr = entry.db.Close()
		if closeErr == nil {
			report.ConnectionsClosed = 1
			// database/sql is explicitly closed; a ping must now fail. This is
			// verification of handle closure rather than success evidence by fiat.
			if err := entry.db.PingContext(ctx); err == nil {
				closeErr = errors.New("sqlite database accepted ping after close")
			}
		}
	}
	if statementErr != nil && closeErr == nil {
		closeErr = statementErr
	}
	verified := closeErr == nil && report.ObjectsOutstanding == 0 && report.ConnectionsClosed == 1
	report.CloseVerified = verified
	if verified {
		report.Outcome = "verified-closed"
	} else if closeErr != nil {
		report.Outcome = "close-failed-quarantined"
		report.ErrorCode = string(core.ErrorCodeDatabaseClosed)
	} else {
		report.Outcome = "failed"
		report.ErrorCode = string(core.ErrorCodeDatabaseClosed)
	}

	m.mu.Lock()
	entry.closeReport = &report
	m.totalCloses++
	if verified {
		m.verifiedCloses++
		delete(m.entries, entry.databaseID)
		m.closeReports[entry.databaseID] = report
		entry.state = HandleClosed
	} else {
		m.failedCloses++
		entry.state = HandleQuarantined
		entry.openErr = core.NewError(core.ErrorCodeDatabaseClosed, "sqlite.handle.close", "sqlite close was not verified", false)
	}
	entry.signalLocked()
	m.mu.Unlock()
	return report
}

// EvictLifecycleReplacement closes one generation for an authoritative
// lifecycle replacement even when caller-scoped leases are still lexically open.
// Revoking the lease registry prevents any new backend use immediately; the
// underlying database/sql close still waits for driver work already in flight,
// while subsequent use of the old generation fails as DATABASE_CLOSED. This is
// the live-handle reconciliation path required for restore-in-place: lifecycle
// ownership evidence outranks an idle application handle that was not yet
// lexically released.
func (m *Manager) EvictLifecycleReplacement(ctx context.Context, databaseID core.DatabaseId, reason string) (DrainReport, CloseReport, error) {
	ctx = contextOrBackground(ctx)
	started := time.Now()
	m.mu.Lock()
	entry := m.entries[databaseID]
	if entry == nil {
		m.mu.Unlock()
		return DrainReport{}, CloseReport{}, core.NewError(core.ErrorCodeOwnerNotFound, "sqlite.handle.evict", "sqlite handle is absent", false)
	}
	if entry.state == HandleClosed || entry.state == HandleQuarantined {
		remaining := len(entry.leases)
		m.mu.Unlock()
		return DrainReport{DatabaseID: databaseID, Generation: entry.generation, Reason: reason, InitialLeaseCount: remaining, RemainingLeaseCount: remaining, ZeroLeasesReached: remaining == 0, DurationMS: time.Since(started).Milliseconds()}, CloseReport{}, core.NewError(core.ErrorCodeDatabaseClosed, "sqlite.handle.evict", "sqlite handle generation is already closed", false)
	}
	entry.draining = true
	entry.drainReason = reason
	if entry.state == HandleActive || entry.state == HandleDeleting || entry.state == HandleFenced {
		entry.state = HandleDraining
	}
	initial := len(entry.leases)
	byType := copyLeaseTypes(entry.leasesByType)
	entry.leases = make(map[int64]*Lease)
	entry.leasesByType = make(map[LeaseType]int)
	entry.signalLocked()
	m.mu.Unlock()
	drain := DrainReport{DatabaseID: databaseID, Generation: entry.generation, Reason: reason,
		Deadline: started, InitialLeaseCount: initial, RemainingLeaseCount: 0,
		CancelledLeaseCount: initial, LeasesByType: byType, ZeroLeasesReached: true,
		DurationMS: time.Since(started).Milliseconds()}
	report := m.closeEntry(ctx, entry)
	m.mu.Lock()
	m.totalEvictions++
	m.mu.Unlock()
	if !report.CloseVerified {
		return drain, report, core.NewError(core.ErrorCodeDatabaseClosed, "sqlite.handle.evict", "sqlite close was not verified", false)
	}
	return drain, report, nil
}

// Evict drains and closes one database generation. A verified close removes the
// entry so a later acquisition opens a new generation; failed close remains
// resource-accounted and is never silently reusable.
func (m *Manager) Evict(ctx context.Context, databaseID core.DatabaseId, reason string, deadline time.Time) (DrainReport, CloseReport, error) {
	drain, err := m.Drain(ctx, databaseID, reason, deadline)
	if err != nil {
		return drain, CloseReport{}, err
	}
	m.mu.Lock()
	entry := m.entries[databaseID]
	m.mu.Unlock()
	if entry == nil {
		return drain, CloseReport{}, core.NewError(core.ErrorCodeOwnerNotFound, "sqlite.handle.evict", "sqlite handle disappeared during eviction", false)
	}
	report := m.closeEntry(ctx, entry)
	m.mu.Lock()
	m.totalEvictions++
	m.mu.Unlock()
	if !report.CloseVerified {
		return drain, report, core.NewError(core.ErrorCodeDatabaseClosed, "sqlite.handle.evict", "sqlite close was not verified", false)
	}
	return drain, report, nil
}

// MarkDeleting transitions an open handle before drain/close when deletion is
// already durable in the control plane. New acquisitions fail TENANT_DELETING.
func (m *Manager) MarkDeleting(databaseID core.DatabaseId) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if entry := m.entries[databaseID]; entry != nil && entry.state == HandleActive {
		entry.state = HandleDeleting
		entry.signalLocked()
	}
}

// MarkFenced transitions an open handle before drain/close after ownership fencing.
// The return value is false when no active owner generation exists; absence is
// not cross-process quiescence evidence.
func (m *Manager) MarkFenced(databaseID core.DatabaseId) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if entry := m.entries[databaseID]; entry != nil && entry.state == HandleActive {
		entry.state = HandleFenced
		entry.signalLocked()
		return true
	}
	return false
}

// UnmarkFenced releases the local acquisition fence after the control plane has
// atomically proven that movement commit did not occur. It only resurrects the
// same still-open generation; closed generations always open anew.
func (m *Manager) UnmarkFenced(databaseID core.DatabaseId) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if entry := m.entries[databaseID]; entry != nil && entry.state == HandleFenced {
		entry.state = HandleActive
		entry.signalLocked()
	}
}

// Close stops acquisitions, stops the idle sweeper, and closes every handle
// outside the manager-wide lock. It is idempotent and reports close failures.
func (m *Manager) Close(ctx context.Context) error {
	ctx = contextOrBackground(ctx)
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	stop := m.stopSweep
	done := m.sweepDone
	entries := make([]*handleEntry, 0, len(m.entries))
	for _, entry := range m.entries {
		if entry.state == HandleActive || entry.state == HandleOpening {
			entry.state = HandleDraining
		}
		entries = append(entries, entry)
	}
	m.mu.Unlock()
	if stop != nil {
		close(stop)
		<-done
	}
	var result error
	deadline := time.Now().Add(m.cfg.BusyTimeout)
	for _, entry := range entries {
		// Opening entries complete before close because open failure/success is
		// singleflight shared state rather than orphaned driver work.
		for {
			m.mu.Lock()
			state := entry.state
			ch := entry.done
			m.mu.Unlock()
			if state != HandleOpening {
				break
			}
			select {
			case <-ch:
			case <-ctx.Done():
				return core.ContextError("sqlite.manager.close", ctx.Err())
			}
		}
		if _, err := m.awaitZeroLeases(ctx, entry, "manager-close", deadline, len(entry.leases), time.Now()); err != nil {
			result = errors.Join(result, err)
		}
		report := m.closeEntry(ctx, entry)
		if !report.CloseVerified {
			result = errors.Join(result, core.NewError(core.ErrorCodeDatabaseClosed, "sqlite.manager.close", "sqlite close was not verified", false))
		}
	}
	return result
}
