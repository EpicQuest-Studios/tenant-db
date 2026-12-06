package controlplane

import (
	"context"
	"testing"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
)

func phase6ProvisionStandaloneTenant(tb testing.TB) (*Standalone, core.TenantKey) {
	tb.Helper()
	ctx := context.Background()
	standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: tb.TempDir()})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = standalone.Close(ctx) })
	provisioned, err := standalone.ProvisionTenant(ctx, ProvisionRequest{
		TenantID: core.TenantId("bench-tenant"), TargetSchemaVersion: 1,
		DesiredSchemaSQL: `CREATE TABLE bench_rows(id INTEGER PRIMARY KEY, payload TEXT NOT NULL)`,
	})
	if err != nil {
		tb.Fatal(err)
	}
	return standalone, provisioned.Tenant.TenantKey
}

func benchmarkSetupRows(tb testing.TB, standalone *Standalone, tenantKey core.TenantKey, rowCount int) {
	tb.Helper()
	ctx := context.Background()
	db, err := standalone.OpenTenantDatabase(ctx, tenantKey)
	if err != nil {
		tb.Fatal(err)
	}
	defer db.Close()
	err = db.Transaction(ctx, sqlite.TxOptions{}, func(tx *sqlite.Tx) error {
		for i := 0; i < rowCount; i++ {
			if _, err := tx.Exec(ctx, `INSERT INTO bench_rows(id,payload) VALUES(?,?)`, i+1, "phase-six-benchmark-payload"); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		tb.Fatal(err)
	}
}

// BenchmarkBackupTenantLatency measures the complete production backup path:
// owner-scoped maintenance lease, SQLite online backup, envelope publication,
// transport verification, and artifact catalog write. Setup/provisioning is
// excluded from the timed section.
func BenchmarkBackupTenantLatency(b *testing.B) {
	const rows = 128
	standalone, tenantKey := phase6ProvisionStandaloneTenant(b)
	benchmarkSetupRows(b, standalone, tenantKey, rows)
	ctx := context.Background()
	b.ReportMetric(rows, "rows")
	b.ReportAllocs()
	b.ResetTimer()
	var storedBytes int64
	for i := 0; i < b.N; i++ {
		result, err := standalone.BackupTenant(ctx, tenantKey, BackupTenantOptions{Compression: core.ArtifactCompressionNone, RetentionClass: "benchmark"})
		if err != nil {
			b.Fatal(err)
		}
		storedBytes = result.Artifact.StoredByteLength
	}
	b.ReportMetric(float64(storedBytes), "stored-bytes")
}

// BenchmarkMovementCopyLatency measures a complete real participating-source
// copy movement. Each iteration provisions a fresh database/registry outside
// the timed region, then times freeze/drain/checkpoint, post-freeze online
// backup, immutable tdba1 artifact publication, target restore/validation,
// ownership CAS, target publication, and source quarantine together.
func BenchmarkMovementCopyLatency(b *testing.B) {
	ctx := context.Background()
	b.ReportMetric(1, "rows")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		store := testStore(b)
		sourceRoot, targetRoot := b.TempDir(), b.TempDir()
		dbid, shard := provisionSQLiteFile(b, sourceRoot)
		createPlacement(b, store, dbid, "i-source", sourceRoot)
		manager, lifecycle := openRealLifecycle(b, sourceRoot, dbid, shard)
		coordinator, err := NewMovementCoordinator(MovementCoordinatorConfig{Registry: store, Lifecycle: lifecycle, SourceStorageRoot: sourceRoot, TargetStorageRoot: targetRoot, SourceInstance: "i-source", TargetInstance: "i-target"})
		if err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		result, moveErr := coordinator.MoveDatabase(ctx, dbid, shard, core.MovementKindRebalance, nil)
		b.StopTimer()
		if moveErr != nil {
			b.Fatal(moveErr)
		}
		if result.Placement.OwnerInstanceId != "i-target" || result.Placement.DataReadiness != core.DataReadinessCopyVerified {
			b.Fatalf("unexpected movement result: %+v", result.Placement)
		}
		_ = manager.Close(ctx)
		_ = store.Close(ctx)
	}
}
