package sqlite

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

type phase6BenchDatabase struct {
	manager *Manager
	db      *Database
	id      core.DatabaseId
	shard   uint32
}

func phase6ProvisionBenchDatabase(tb testing.TB, index int) *phase6BenchDatabase {
	tb.Helper()
	cfg := DefaultConfig(tb.TempDir())
	cfg.MaxOpenDatabases = 8
	cfg.IdleCloseAfter = time.Hour
	databaseID, err := core.NewSQLiteDatabaseId()
	if err != nil {
		tb.Fatal(err)
	}
	tenantKey, err := core.NewTenantKey()
	if err != nil {
		tb.Fatal(err)
	}
	shard := uint32(100 + index)
	operationID, err := core.NewOperationId()
	if err != nil {
		tb.Fatal(err)
	}
	identity := IdentityMetadata{
		NamespaceID: "bench", ShardID: shard, DatabaseID: databaseID, TenantKey: &tenantKey,
		Isolation: core.IsolationSQLiteDatabase, LifecycleGeneration: 1, MetadataVersion: TenantDBMetadataVersion,
		CreatedAtUnixMillis: time.Now().UnixMilli(),
	}
	state := SchemaStateMetadata{SchemaUnitID: core.SchemaUnitId("bench-unit"), TargetSchemaVersion: 1, State: "pending", UpdatedAtUnixMillis: time.Now().UnixMilli()}
	if _, err := StageInitializePublishDatabase(context.Background(), cfg, shard, identity, state, StagingPurposeProvision, operationID); err != nil {
		tb.Fatal(err)
	}
	manager := NewManager(cfg)
	if err := manager.Start(context.Background()); err != nil {
		tb.Fatal(err)
	}
	db, err := OpenDatabase(context.Background(), manager, AcquireRequest{DatabaseID: databaseID, ShardID: shard, Type: LeaseOperation, OwnerEpoch: 1})
	if err != nil {
		tb.Fatal(err)
	}
	if _, err := db.Exec(context.Background(), `CREATE TABLE bench_work(id INTEGER PRIMARY KEY, instance_id INTEGER NOT NULL, seq INTEGER NOT NULL, payload TEXT NOT NULL)`); err != nil {
		tb.Fatal(err)
	}
	out := &phase6BenchDatabase{manager: manager, db: db, id: databaseID, shard: shard}
	tb.Cleanup(func() {
		_ = db.Close()
		_ = manager.Close(context.Background())
	})
	return out
}

// BenchmarkSQLiteMultiInstanceThroughput measures independent embedded owners
// executing the same small write transaction concurrently. It intentionally
// uses separate managers/storage roots so cross-instance throughput is not just
// lock contention inside one handle manager.
func BenchmarkSQLiteMultiInstanceThroughput(b *testing.B) {
	const instanceCount = 4
	instances := make([]*phase6BenchDatabase, instanceCount)
	for i := range instances {
		instances[i] = phase6ProvisionBenchDatabase(b, i)
	}
	var next atomic.Uint64
	ctx := context.Background()
	b.ReportMetric(instanceCount, "instances")
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		assignment := int(next.Add(1)-1) % instanceCount
		instance := instances[assignment]
		seq := 0
		for pb.Next() {
			seq++
			if err := instance.db.Transaction(ctx, TxOptions{}, func(tx *Tx) error {
				_, err := tx.Exec(ctx, `INSERT INTO bench_work(instance_id,seq,payload) VALUES(?,?,?)`, assignment, seq, "multi-instance")
				return err
			}); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func benchmarkVictimLatency(b *testing.B, interfered bool) {
	victim := phase6ProvisionBenchDatabase(b, 0)
	noisy := phase6ProvisionBenchDatabase(b, 1)
	ctx := context.Background()
	stop := make(chan struct{})
	noiseDone := make(chan struct{})
	if interfered {
		go func() {
			defer close(noiseDone)
			seq := 0
			for {
				select {
				case <-stop:
					return
				default:
				}
				seq++
				_ = noisy.db.Transaction(ctx, TxOptions{}, func(tx *Tx) error {
					for i := 0; i < 32; i++ {
						if _, err := tx.Exec(ctx, `INSERT INTO bench_work(instance_id,seq,payload) VALUES(?,?,?)`, 99, seq*32+i, "noisy-neighbor-write-batch"); err != nil {
							return err
						}
					}
					return nil
				})
			}
		}()
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := victim.db.Transaction(ctx, TxOptions{ReadOnly: true}, func(tx *Tx) error {
			return tx.Query(ctx, `SELECT count(*) FROM bench_work`, nil, func(rows *Rows) error {
				if rows.Next() {
					var count int
					return rows.Scan(&count)
				}
				return fmt.Errorf("count row missing")
			})
		}); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	if interfered {
		close(stop)
		<-noiseDone
	}
}

// BenchmarkSQLiteNoisyNeighborVictimLatency measures victim read-transaction
// latency alone and while a separate tenant database continuously performs
// write batches. The two subbenchmarks are meant to be read together; the noisy
// worker is started and stopped with channels rather than timing assumptions.
func BenchmarkSQLiteNoisyNeighborVictimLatency(b *testing.B) {
	b.Run("isolated", func(b *testing.B) { benchmarkVictimLatency(b, false) })
	b.Run("interfered", func(b *testing.B) { benchmarkVictimLatency(b, true) })
}

// BenchmarkSQLiteOpenDatabaseChurn measures open/close cost across many tenant
// files under the mandatory open-database budget. It is capacity evidence for
// multi-instance embedded deployments, not a target claim.
func BenchmarkSQLiteOpenDatabaseChurn(b *testing.B) {
	const tenants = 8
	cfg := DefaultConfig(b.TempDir())
	cfg.MaxOpenDatabases = tenants
	cfg.IdleCloseAfter = time.Hour
	ids := make([]core.DatabaseId, 0, tenants)
	for i := 0; i < tenants; i++ {
		databaseID, err := core.NewSQLiteDatabaseId()
		if err != nil {
			b.Fatal(err)
		}
		tenantKey, err := core.NewTenantKey()
		if err != nil {
			b.Fatal(err)
		}
		shard := uint32(300 + i)
		operationID, err := core.NewOperationId()
		if err != nil {
			b.Fatal(err)
		}
		identity := IdentityMetadata{NamespaceID: "bench", ShardID: shard, DatabaseID: databaseID, TenantKey: &tenantKey, Isolation: core.IsolationSQLiteDatabase, LifecycleGeneration: 1, MetadataVersion: TenantDBMetadataVersion, CreatedAtUnixMillis: time.Now().UnixMilli()}
		state := SchemaStateMetadata{SchemaUnitID: core.SchemaUnitId("bench-unit"), TargetSchemaVersion: 1, State: "pending", UpdatedAtUnixMillis: time.Now().UnixMilli()}
		if _, err := StageInitializePublishDatabase(context.Background(), cfg, shard, identity, state, StagingPurposeProvision, operationID); err != nil {
			b.Fatal(err)
		}
		ids = append(ids, databaseID)
	}
	manager := NewManager(cfg)
	if err := manager.Start(context.Background()); err != nil {
		b.Fatal(err)
	}
	defer manager.Close(context.Background())
	b.ReportMetric(tenants, "tenant-files")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		index := i % tenants
		db, err := OpenDatabase(context.Background(), manager, AcquireRequest{DatabaseID: ids[index], ShardID: uint32(300 + index), Type: LeaseOperation, OwnerEpoch: 1})
		if err != nil {
			b.Fatal(err)
		}
		if err := db.Close(); err != nil {
			b.Fatal(err)
		}
		if _, _, err := manager.Evict(context.Background(), ids[index], "benchmark churn", time.Now().Add(time.Second)); err != nil {
			b.Fatal(err)
		}
	}
}
