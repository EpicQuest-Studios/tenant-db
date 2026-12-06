package controlplane

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"testing"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/postgres"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
)

func phase6FDCount(t *testing.T) int {
	t.Helper()
	entries, err := os.ReadDir("/dev/fd")
	if err != nil {
		t.Skipf("file-descriptor inventory requires /dev/fd: %v", err)
	}
	return len(entries)
}

func TestPhase6SQLiteCapacityGuidanceAndHandleBudget(t *testing.T) {
	model, err := ModelSQLiteCapacity(sqlite.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if model.MaxOpenDatabases != 128 || model.MaxWriterConnections != 128 || model.StatementCacheProcessCap != 2048 {
		t.Fatalf("default capacity model=%+v", model)
	}
	if model.PageCacheBudgetBytes != 128*1024*1024 || model.StatementCacheBudgetBytes != 128*1024*1024 || model.WALSHMBudgetBytes != 4*1024*1024 {
		t.Fatalf("default memory capacity model=%+v", model)
	}
	if model.MemoryBudgetBytes != 260*1024*1024 || model.FileDescriptorBudget != 520 {
		t.Fatalf("default aggregate capacity model=%+v", model)
	}
	if len(model.Assumptions) == 0 {
		t.Fatal("capacity guidance lacks explicit production assumptions")
	}

	ctx := context.Background()
	root := t.TempDir()
	cfg := sqlite.DefaultConfig(root)
	cfg.MaxOpenDatabases = 4
	cfg.StatementCachePerDB = 8
	cfg.StatementCacheProcess = 32
	cfg.CacheSize = -64
	cfg.IdleCloseAfter = time.Hour
	smallModel, err := ModelSQLiteCapacity(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]core.DatabaseId, 5)
	shards := make([]uint32, 5)
	for i := range ids {
		ids[i], shards[i] = provisionSQLiteFileAtShard(t, root, uint32(900+i))
	}
	beforeFDs := phase6FDCount(t)
	runtime.GC()
	var beforeMem runtime.MemStats
	runtime.ReadMemStats(&beforeMem)
	manager := sqlite.NewManager(cfg)
	if err := manager.Start(ctx); err != nil {
		t.Fatal(err)
	}
	leases := make([]*sqlite.Lease, 0, 4)
	for i := 0; i < 4; i++ {
		lease, err := manager.Acquire(ctx, sqlite.AcquireRequest{DatabaseID: ids[i], ShardID: shards[i], Type: sqlite.LeaseOperation, OwnerEpoch: 1})
		if err != nil {
			t.Fatalf("acquire within capacity %d: %v", i, err)
		}
		leases = append(leases, lease)
	}
	if _, err := manager.Acquire(ctx, sqlite.AcquireRequest{DatabaseID: ids[4], ShardID: shards[4], Type: sqlite.LeaseOperation, OwnerEpoch: 1}); !core.IsCode(err, core.ErrorCodeHandleExhausted) {
		t.Fatalf("fifth database did not fail closed at handle capacity: %v", err)
	}
	// Prepare many distinct statements. Process/per-database LRU bounds, rather
	// than unbounded tenant SQL cardinality, must determine the memory ceiling.
	for round := 0; round < 3; round++ {
		for _, lease := range leases {
			for i := 0; i < 12; i++ {
				if _, err := lease.Database().Exec(ctx, fmt.Sprintf("SELECT %d", round*100+i)); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	runtime.GC()
	var duringMem runtime.MemStats
	runtime.ReadMemStats(&duringMem)
	memoryDelta := int64(duringMem.HeapAlloc) - int64(beforeMem.HeapAlloc)
	if memoryDelta > 32*1024*1024 {
		t.Fatalf("sqlite cache memory growth %d bytes exceeds small-config validation bound (model=%+v)", memoryDelta, smallModel)
	}
	duringFDs := phase6FDCount(t)
	if fdDelta := duringFDs - beforeFDs; fdDelta > smallModel.FileDescriptorBudget {
		t.Fatalf("sqlite file descriptor growth %d exceeds model budget %d", fdDelta, smallModel.FileDescriptorBudget)
	}
	pool := manager.PoolReport()
	if pool.OpenDatabases != 4 || pool.MaxOpenDatabases != 4 || pool.LeasesOutstanding != 4 {
		t.Fatalf("pool capacity report=%+v", pool)
	}
	if pool.StatementsCached > cfg.StatementCacheProcess {
		t.Fatalf("process statement cache cap violated: %+v", pool)
	}
	for i := 0; i < 4; i++ {
		report, err := manager.HandleReport(ids[i])
		if err != nil {
			t.Fatal(err)
		}
		if report.CachedStatements > cfg.StatementCachePerDB {
			t.Fatalf("per-database statement cache cap violated: %+v", report)
		}
	}
	for _, lease := range leases {
		if err := lease.Release(); err != nil {
			t.Fatal(err)
		}
	}
	if err := manager.Close(ctx); err != nil {
		t.Fatal(err)
	}
	afterFDs := phase6FDCount(t)
	if afterFDs > beforeFDs+4 {
		t.Fatalf("sqlite file descriptors leaked after manager close: before=%d after=%d", beforeFDs, afterFDs)
	}
	closed := manager.PoolReport()
	if !closed.ManagerClosed || closed.VerifiedCloses == 0 || closed.FailedCloses != 0 {
		t.Fatalf("manager close evidence=%+v", closed)
	}
}

func TestPhase6PostgresConnectionBudgetValidation(t *testing.T) {
	budget := postgres.ConnectionBudget{
		Version: 1,
		Pools: []postgres.PoolConnectionDeclaration{
			{Application: "tenantdb", Pool: "runtime", Instances: 2, AutoscalingMaximum: 4, MaxServerConnections: 8},
			{Application: "tenantdb", Pool: "control", Instances: 2, MaxServerConnections: 2},
		},
		ReconciliationWorkers: 2, ConnectionsPerReconcile: 2,
		BackgroundJobs: 2, Migrations: 1, BackupOperatorConnections: 1, OtherApplications: 1, Headroom: 10,
	}
	required, err := budget.RequiredServerConnections()
	if err != nil {
		t.Fatal(err)
	}
	// Autoscaling maxima are mandatory: runtime contributes 4*8, not 2*8.
	if required != 32+4+4+2+1+1+1 {
		t.Fatalf("required server connections=%d", required)
	}
	if err := budget.ValidateAgainstServer(100, 3); err != nil {
		t.Fatalf("valid strict budget rejected: %v", err)
	}
	// The inequality is strict; equality must fail closed rather than consuming
	// the last reservable server connection.
	if err := budget.ValidateAgainstServer(int(required)+3+10, 3); !core.IsCode(err, core.ErrorCodeResourceExhausted) {
		t.Fatalf("budget equality did not fail closed: %v", err)
	}
	invalid := budget
	invalid.Pools[0].AutoscalingMaximum = -1
	if _, err := invalid.RequiredServerConnections(); err == nil {
		t.Fatal("negative autoscaling maximum accepted")
	}
	invalid = budget
	invalid.ReconciliationWorkers = 1
	invalid.ConnectionsPerReconcile = 0
	if _, err := invalid.RequiredServerConnections(); err == nil {
		t.Fatal("reconciliation workers without per-worker connection arithmetic accepted")
	}
}
