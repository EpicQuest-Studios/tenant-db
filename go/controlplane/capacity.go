package controlplane

import (
	"fmt"
	"math"

	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
)

// SQLiteCapacityGuidance is conservative production capacity arithmetic for
// one embedded SQLite owner process. It is a ceiling model for deployment
// sizing, not a promise that SQLite/page-cache memory is the only memory in use.
type SQLiteCapacityGuidance struct {
	MaxOpenDatabases          int      `json:"maxOpenDatabases"`
	MaxWriterConnections      int      `json:"maxWriterConnections"`
	StatementCachePerDB       int      `json:"statementCachePerDatabase"`
	StatementCacheProcessCap  int      `json:"statementCacheProcessCap"`
	PageCacheBudgetBytes      int64    `json:"pageCacheBudgetBytes"`
	StatementCacheBudgetBytes int64    `json:"statementCacheBudgetBytes"`
	WALSHMBudgetBytes         int64    `json:"walSharedMemoryBudgetBytes"`
	MemoryBudgetBytes         int64    `json:"memoryBudgetBytes"`
	FileDescriptorBudget      int      `json:"fileDescriptorBudget"`
	Assumptions               []string `json:"assumptions"`
}

func positiveCapacityProduct(name string, a, b int64) (int64, error) {
	if a < 0 || b < 0 || (a != 0 && b > math.MaxInt64/a) {
		return 0, fmt.Errorf("%s capacity product overflows int64", name)
	}
	return a * b, nil
}

func sqliteCacheBytesPerConnection(cacheSize int64) int64 {
	if cacheSize < 0 {
		return -cacheSize * 1024
	}
	// Positive cache_size values are pages. The engine fixes page_size=4096 at
	// initialization and rejects later changes, so the model can be exact for
	// tenant-db databases rather than assuming a deployment-dependent page size.
	return cacheSize * 4096
}

// ModelSQLiteCapacity computes bounded memory/file-handle arithmetic from the
// mandatory handle/cache limits. Statement memory is necessarily an estimate:
// SQLite does not expose a portable exact per-prepared-statement allocation.
// The model uses 64KiB per cached statement as a conservative planning charge
// and includes one WAL shared-memory region plus page cache per open database.
func ModelSQLiteCapacity(cfg sqlite.Config) (SQLiteCapacityGuidance, error) {
	defaults := sqlite.DefaultConfig(cfg.StorageRoot)
	if cfg.MaxOpenDatabases == 0 {
		cfg.MaxOpenDatabases = defaults.MaxOpenDatabases
	}
	if cfg.StatementCachePerDB == 0 {
		cfg.StatementCachePerDB = defaults.StatementCachePerDB
	}
	if cfg.StatementCacheProcess == 0 {
		cfg.StatementCacheProcess = defaults.StatementCacheProcess
	}
	if cfg.CacheSize == 0 {
		cfg.CacheSize = defaults.CacheSize
	}
	if cfg.MaxOpenDatabases < 0 || cfg.StatementCachePerDB < 0 || cfg.StatementCacheProcess < 0 {
		return SQLiteCapacityGuidance{}, fmt.Errorf("sqlite capacity limits must not be negative")
	}
	cachePerConnection := sqliteCacheBytesPerConnection(cfg.CacheSize)
	if cachePerConnection < 0 {
		return SQLiteCapacityGuidance{}, fmt.Errorf("sqlite cache capacity overflows int64")
	}
	pageCache, err := positiveCapacityProduct("page cache", int64(cfg.MaxOpenDatabases), cachePerConnection)
	if err != nil {
		return SQLiteCapacityGuidance{}, err
	}
	const statementPlanningCharge = int64(64 * 1024)
	statementCache, err := positiveCapacityProduct("statement cache", int64(cfg.StatementCacheProcess), statementPlanningCharge)
	if err != nil {
		return SQLiteCapacityGuidance{}, err
	}
	// SQLite WAL shared-memory regions are normally about 32KiB per open WAL
	// database. Include one extra backup/staging destination per open database
	// in the descriptor budget: .db, .db-wal and .db-shm plus a hot-copy target.
	walSHM, err := positiveCapacityProduct("wal shared memory", int64(cfg.MaxOpenDatabases), int64(32*1024))
	if err != nil {
		return SQLiteCapacityGuidance{}, err
	}
	memory := pageCache + statementCache + walSHM
	if memory < 0 || memory < pageCache || memory < statementCache {
		return SQLiteCapacityGuidance{}, fmt.Errorf("sqlite memory capacity overflows int64")
	}
	fds := cfg.MaxOpenDatabases*4 + 8
	if fds < cfg.MaxOpenDatabases {
		return SQLiteCapacityGuidance{}, fmt.Errorf("sqlite file-descriptor capacity overflows int")
	}
	return SQLiteCapacityGuidance{
		MaxOpenDatabases:          cfg.MaxOpenDatabases,
		MaxWriterConnections:      cfg.MaxOpenDatabases,
		StatementCachePerDB:       cfg.StatementCachePerDB,
		StatementCacheProcessCap:  cfg.StatementCacheProcess,
		PageCacheBudgetBytes:      pageCache,
		StatementCacheBudgetBytes: statementCache,
		WALSHMBudgetBytes:         walSHM,
		MemoryBudgetBytes:         memory,
		FileDescriptorBudget:      fds,
		Assumptions: []string{
			"one pinned writer connection per open tenant database",
			"negative sqlite cache_size is KiB per connection; positive values are 4096-byte pages",
			"64KiB production planning charge per cached prepared statement",
			"32KiB WAL shared-memory planning charge per open tenant database",
			"four file descriptors per tenant database cover db/wal/shm plus one concurrent hot-copy destination; eight additional process/control-plane descriptors are reserved",
		},
	}, nil
}
