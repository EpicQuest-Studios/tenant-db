package sqlite

import "time"

const (
	// TenantDBApplicationID is the required SQLite application_id value ('TNDB').
	TenantDBApplicationID int64 = 0x544E4442
	// TenantDBMetadataVersion is metadata schema v1.
	TenantDBMetadataVersion int64 = 1

	DefaultMaxOpenDatabases            = 128
	DefaultIdleCloseAfter              = 5 * time.Minute
	DefaultStatementCachePerDB         = 32
	DefaultStatementCacheProcess       = 2048
	DefaultBusyTimeout                 = 5 * time.Second
	DefaultJournalSizeLimit      int64 = 64 * 1024 * 1024
	DefaultCacheSize             int64 = -1024
	DefaultWALAutoCheckpoint           = 1000
	DefaultMaxWriteTxDuration          = 30 * time.Second
	DefaultMaxReadTxDuration           = 30 * time.Second
)

// Config controls the embedded SQLite correctness profile. The defaults are
// mandatory starting bounds from SPEC.md §17.5.3 rather than tuning hints.
type Config struct {
	StorageRoot             string
	MaxOpenDatabases        int
	IdleCloseAfter          time.Duration
	StatementCachePerDB     int
	StatementCacheProcess   int
	BusyTimeout             time.Duration
	JournalSizeLimit        int64
	CacheSize               int64
	WALAutoCheckpoint       int
	MaxWriteTxDuration      time.Duration
	MaxReadTxDuration       time.Duration
	OpenFailureBackoff      time.Duration
	AcquisitionPollInterval time.Duration
}

// DefaultConfig returns the required Phase 1 correctness profile.
func DefaultConfig(storageRoot string) Config {
	return Config{
		StorageRoot:             storageRoot,
		MaxOpenDatabases:        DefaultMaxOpenDatabases,
		IdleCloseAfter:          DefaultIdleCloseAfter,
		StatementCachePerDB:     DefaultStatementCachePerDB,
		StatementCacheProcess:   DefaultStatementCacheProcess,
		BusyTimeout:             DefaultBusyTimeout,
		JournalSizeLimit:        DefaultJournalSizeLimit,
		CacheSize:               DefaultCacheSize,
		WALAutoCheckpoint:       DefaultWALAutoCheckpoint,
		MaxWriteTxDuration:      DefaultMaxWriteTxDuration,
		MaxReadTxDuration:       DefaultMaxReadTxDuration,
		OpenFailureBackoff:      100 * time.Millisecond,
		AcquisitionPollInterval: time.Millisecond,
	}
}

func (c Config) withDefaults() Config {
	d := DefaultConfig(c.StorageRoot)
	if c.MaxOpenDatabases != 0 {
		d.MaxOpenDatabases = c.MaxOpenDatabases
	}
	if c.IdleCloseAfter != 0 {
		d.IdleCloseAfter = c.IdleCloseAfter
	}
	if c.StatementCachePerDB != 0 {
		d.StatementCachePerDB = c.StatementCachePerDB
	}
	if c.StatementCacheProcess != 0 {
		d.StatementCacheProcess = c.StatementCacheProcess
	}
	if c.BusyTimeout != 0 {
		d.BusyTimeout = c.BusyTimeout
	}
	if c.JournalSizeLimit != 0 {
		d.JournalSizeLimit = c.JournalSizeLimit
	}
	if c.CacheSize != 0 {
		d.CacheSize = c.CacheSize
	}
	if c.WALAutoCheckpoint != 0 {
		d.WALAutoCheckpoint = c.WALAutoCheckpoint
	}
	if c.MaxWriteTxDuration != 0 {
		d.MaxWriteTxDuration = c.MaxWriteTxDuration
	}
	if c.MaxReadTxDuration != 0 {
		d.MaxReadTxDuration = c.MaxReadTxDuration
	}
	if c.OpenFailureBackoff != 0 {
		d.OpenFailureBackoff = c.OpenFailureBackoff
	}
	if c.AcquisitionPollInterval != 0 {
		d.AcquisitionPollInterval = c.AcquisitionPollInterval
	}
	return d
}
