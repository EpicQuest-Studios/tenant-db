package postgres

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

var phase6SharedSchemaOnce sync.Once

func phase6OpenBenchmarkCluster(b *testing.B) *Cluster {
	b.Helper()
	cluster := openTestCluster(b, core.IsolationPostgresQuery)
	phase6SharedSchemaOnce.Do(func() { reconcileSharedQuerySchema(b, cluster) })
	return cluster
}

func phase6ProvisionBenchmarkTenant(b *testing.B, cluster *Cluster, tenantID core.TenantId) *Tenant {
	b.Helper()
	inventory := queryTestInventory()
	tenant, err := cluster.ControlPlane().ProvisionTenant(context.Background(), ProvisionRequest{
		TenantID: tenantID, Isolation: core.IsolationPostgresQuery, TargetSchemaVersion: 1,
		ClusterDatabaseRef: "tenantdb", Inventory: &inventory,
	})
	if err != nil {
		b.Fatalf("provision benchmark tenant: %v", err)
	}
	return tenant
}

// BenchmarkPostgresStrictTenantWrite measures the production tenant-scoped
// write transaction path end to end: pool acquisition, transaction-scoped
// lifecycle advisory lock, tenant GUC installation, SQL validation, RLS
// enforcement, commit, and connection return.
func BenchmarkPostgresStrictTenantWrite(b *testing.B) {
	cluster := phase6OpenBenchmarkCluster(b)
	tenant := phase6ProvisionBenchmarkTenant(b, cluster, "bench-pg-strict-write")
	runtime := cluster.Runtime()
	ctx := context.Background()
	var sequence atomic.Int64
	sequence.CompareAndSwap(0, time.Now().UnixNano())
	b.ReportMetric(2, "max-conns")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := sequence.Add(1)
		if err := runtime.Transaction(ctx, TenantReference{TenantKey: tenant.TenantKey}, TenantTxOptions{}, func(tx *Tx) error {
			_, err := tx.Exec(ctx, "INSERT INTO tenant_entries(tenant_id,id,body) VALUES($1,$2,$3)", string(tenant.TenantKey), id, "phase-six-strict-write")
			return err
		}); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkPostgresPooledTenantInterleaving measures concurrent read latency
// when two tenants share the deliberately small runtime pool. It is measured
// noisy-neighbor/pool-interleaving evidence for the PostgreSQL strict admission
// path; correctness/isolation is asserted separately by race-enabled tests.
func BenchmarkPostgresPooledTenantInterleaving(b *testing.B) {
	cluster := phase6OpenBenchmarkCluster(b)
	alpha := phase6ProvisionBenchmarkTenant(b, cluster, "bench-pg-interleave-a")
	beta := phase6ProvisionBenchmarkTenant(b, cluster, "bench-pg-interleave-b")
	if err := cluster.Runtime().Transaction(context.Background(), TenantReference{TenantKey: alpha.TenantKey}, TenantTxOptions{}, func(tx *Tx) error {
		_, err := tx.Exec(context.Background(), "INSERT INTO tenant_entries(tenant_id,id,body) VALUES($1,$2,'seed')", string(alpha.TenantKey), time.Now().UnixNano())
		return err
	}); err != nil {
		b.Fatal(err)
	}
	runtime := cluster.Runtime()
	ctx := context.Background()
	var assignment atomic.Uint64
	b.ReportMetric(2, "tenants")
	b.ReportMetric(2, "max-conns")
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		tenant := alpha
		if assignment.Add(1)%2 == 0 {
			tenant = beta
		}
		for pb.Next() {
			if err := runtime.Transaction(ctx, TenantReference{TenantKey: tenant.TenantKey}, TenantTxOptions{ReadOnly: true}, func(tx *Tx) error {
				var count int64
				return tx.QueryRow(ctx, "SELECT count(*) FROM tenant_entries", nil, &count)
			}); err != nil {
				b.Error(err)
				return
			}
		}
	})
}
