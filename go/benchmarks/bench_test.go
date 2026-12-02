// Package benchmarks contains measurable Phase 1 embedded-SQLite benchmarks.
// They intentionally use small deterministic workloads so `-benchtime=1x` is a
// meaningful smoke measurement in CI rather than a skipped scaffold.
package benchmarks

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/controlplane"
	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
)

func openBenchmarkStandalone(b *testing.B) (*controlplane.Standalone, core.TenantKey) {
	b.Helper()
	ctx := context.Background()
	standalone, err := controlplane.OpenStandalone(ctx, controlplane.StandaloneConfig{StorageRoot: b.TempDir()})
	if err != nil {
		b.Fatal(err)
	}
	provisioned, err := standalone.ProvisionTenant(ctx, controlplane.ProvisionRequest{
		TenantID: core.TenantId("bench-tenant"), TargetSchemaVersion: 1, IdempotencyKey: "bench-provision",
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = standalone.Close(context.Background()) })
	return standalone, provisioned.Tenant.TenantKey
}

func BenchmarkSQLiteProvisionAndOpen(b *testing.B) {
	ctx := context.Background()
	provisionSamples := latencySamples{}
	openSamples := latencySamples{}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		standalone, err := controlplane.OpenStandalone(ctx, controlplane.StandaloneConfig{StorageRoot: b.TempDir()})
		if err != nil {
			b.Fatal(err)
		}
		provisionStart := time.Now()
		provisioned, err := standalone.ProvisionTenant(ctx, controlplane.ProvisionRequest{
			TenantID: core.TenantId(fmt.Sprintf("bench-provision-%d", i)), TargetSchemaVersion: 1, IdempotencyKey: fmt.Sprintf("bench-provision-%d", i),
		})
		provisionSamples = append(provisionSamples, time.Since(provisionStart))
		if err != nil {
			b.Fatal(err)
		}
		openStart := time.Now()
		db, err := standalone.OpenTenantDatabase(ctx, provisioned.Tenant.TenantKey)
		openSamples = append(openSamples, time.Since(openStart))
		if err != nil {
			b.Fatal(err)
		}
		if err := db.Close(); err != nil {
			b.Fatal(err)
		}
		if err := standalone.Close(ctx); err != nil {
			b.Fatal(err)
		}
	}
	metrics := map[string]float64{
		"provision-p95-ns": float64(provisionSamples.percentile(0.95)),
		"open-p95-ns":      float64(openSamples.percentile(0.95)),
	}
	units := map[string]string{"provision-p95-ns": "provision-p95-ns", "open-p95-ns": "open-p95-ns"}
	emitBenchmarkJSON(b, metrics, units)
}

func BenchmarkSQLiteHandleAcquireRelease(b *testing.B) {
	standalone, tenantKey := openBenchmarkStandalone(b)
	ctx := context.Background()
	tenant, err := standalone.Store.GetTenantByKey(ctx, tenantKey)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db, err := standalone.OpenTenantDatabase(ctx, tenant.TenantKey)
		if err != nil {
			b.Fatal(err)
		}
		if err := db.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSQLiteExecInsertPrepared(b *testing.B) {
	standalone, tenantKey := openBenchmarkStandalone(b)
	ctx := context.Background()
	db, err := standalone.OpenTenantDatabase(ctx, tenantKey)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(ctx, `CREATE TABLE bench_items(id INTEGER PRIMARY KEY, value TEXT NOT NULL)`); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := db.Exec(ctx, `INSERT INTO bench_items(value) VALUES(?)`, fmt.Sprintf("value-%d", i)); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSQLiteImmediateTransactionWrite(b *testing.B) {
	standalone, tenantKey := openBenchmarkStandalone(b)
	ctx := context.Background()
	db, err := standalone.OpenTenantDatabase(ctx, tenantKey)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(ctx, `CREATE TABLE bench_tx(id INTEGER PRIMARY KEY, value INTEGER NOT NULL)`); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := db.Transaction(ctx, sqlite.TxOptions{}, func(tx *sqlite.Tx) error {
			_, err := tx.Exec(ctx, `INSERT INTO bench_tx(value) VALUES(?)`, i)
			return err
		}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSQLiteSchemaReconcileNoop(b *testing.B) {
	standalone, tenantKey := openBenchmarkStandalone(b)
	ctx := context.Background()
	db, err := standalone.OpenTenantDatabase(ctx, tenantKey)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	tenant, err := standalone.Store.GetTenantByKey(ctx, tenantKey)
	if err != nil {
		b.Fatal(err)
	}
	request := sqlite.SchemaReconcileRequest{
		SchemaUnitID: *tenant.SchemaUnitId, TargetSchemaVersion: 1, MinimumToleratedSchemaVersion: 0,
		DesiredSQL: `CREATE TABLE bench_schema(id INTEGER PRIMARY KEY, value TEXT);`,
	}
	if _, err := db.ReconcileSchema(ctx, request); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := db.ReconcileSchema(ctx, request); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkSQLiteReopenAfterEviction measures validated cold reopen/recovery of
// the same canonical incarnation after a verified close and pool eviction.
func BenchmarkSQLiteReopenAfterEviction(b *testing.B) {
	standalone, tenantKey := openBenchmarkStandalone(b)
	ctx := context.Background()
	tenant, err := standalone.Store.GetTenantByKey(ctx, tenantKey)
	if err != nil {
		b.Fatal(err)
	}
	if tenant.DatabaseId == nil {
		b.Fatal("tenant database id missing")
	}
	reopenSamples := latencySamples{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := time.Now()
		db, err := standalone.OpenTenantDatabase(ctx, tenant.TenantKey)
		if err != nil {
			b.Fatal(err)
		}
		reopenSamples = append(reopenSamples, time.Since(start))
		if err := db.Close(); err != nil {
			b.Fatal(err)
		}
		if _, _, err := standalone.Manager.Evict(ctx, *tenant.DatabaseId, "benchmark cold reopen", time.Now().Add(2*time.Second)); err != nil {
			b.Fatal(err)
		}
	}
	metrics := map[string]float64{"reopen-recovery-p95-ns": float64(reopenSamples.percentile(0.95))}
	units := map[string]string{"reopen-recovery-p95-ns": "reopen-recovery-p95-ns"}
	emitBenchmarkJSON(b, metrics, units)
}
