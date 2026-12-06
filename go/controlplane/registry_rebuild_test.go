package controlplane

import (
	"context"
	"testing"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

type fakeRegistryScanner map[core.InstanceId][]ObservedDatabase

func (s fakeRegistryScanner) ScanInstance(ctx context.Context, instance core.InstanceRecord) ([]ObservedDatabase, error) {
	return s[instance.InstanceId], nil
}

func TestRegistryRebuildAdvancesEpochAndQuarantinesAmbiguity(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	nowStore := store
	for _, id := range []core.InstanceId{"scan-a", "scan-b"} {
		if _, err := nowStore.RegisterInstance(ctx, core.InstanceRecord{InstanceId: id, IncarnationId: core.IncarnationId("inc-" + string(id)), State: core.InstanceActive, StorageAffinity: "same"}); err != nil {
			t.Fatal(err)
		}
	}
	goodDB, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	ambiguousDB, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	scanner := fakeRegistryScanner{
		"scan-a": {{InstanceId: "scan-a", DatabaseId: goodDB, ShardId: 7, StorageURI: "machine-a/db", ClaimedOwnerEpoch: 9, DataReadiness: core.DataReadinessLocalReady, Complete: true}, {InstanceId: "scan-a", DatabaseId: ambiguousDB, ShardId: 8, StorageURI: "machine-a/db2", ClaimedOwnerEpoch: 3, DataReadiness: core.DataReadinessLocalReady, Complete: true}},
		"scan-b": {{InstanceId: "scan-b", DatabaseId: ambiguousDB, ShardId: 8, StorageURI: "machine-b/db2", ClaimedOwnerEpoch: 5, DataReadiness: core.DataReadinessCopyVerified, Complete: true}},
	}
	rebuilder := &RegistryRebuilder{Instances: store, Store: store, Scanner: scanner}
	report, err := rebuilder.Rebuild(ctx, "test")
	if err != nil {
		t.Fatal(err)
	}
	if report.Rebuilt != 1 || report.Quarantined != 1 || len(report.AmbiguousDatabases) != 1 {
		t.Fatalf("unexpected report: %+v", report)
	}
	good, err := store.GetPlacement(ctx, goodDB)
	if err != nil {
		t.Fatal(err)
	}
	if good.State != core.PlacementActive || good.OwnerEpoch != 10 {
		t.Fatalf("rebuilt placement did not advance epoch: %+v", good)
	}
	ambiguous, err := store.GetPlacement(ctx, ambiguousDB)
	if err != nil {
		t.Fatal(err)
	}
	if ambiguous.State != core.PlacementQuarantined || ambiguous.DataReadiness != core.DataReadinessUnknown || ambiguous.OwnerEpoch != 6 {
		t.Fatalf("ambiguous placement not quarantined with advanced epoch: %+v", ambiguous)
	}
}

func TestRegistryRebuildNeverActivatesUnknownPreLossEpoch(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	if _, err := store.RegisterInstance(ctx, core.InstanceRecord{InstanceId: "scan-c", IncarnationId: "inc-scan-c", State: core.InstanceActive, StorageAffinity: "same"}); err != nil {
		t.Fatal(err)
	}
	db, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	scanner := fakeRegistryScanner{"scan-c": {{InstanceId: "scan-c", DatabaseId: db, ShardId: 7, StorageURI: "machine-c/db", ClaimedOwnerEpoch: 0, DataReadiness: core.DataReadinessLocalReady, Complete: true}}}
	report, err := (&RegistryRebuilder{Instances: store, Store: store, Scanner: scanner}).Rebuild(ctx, "test")
	if err != nil {
		t.Fatal(err)
	}
	if report.Rebuilt != 0 || report.Quarantined != 1 {
		t.Fatalf("unknown epoch report: %+v", report)
	}
	placement, err := store.GetPlacement(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if placement.State != core.PlacementQuarantined {
		t.Fatalf("unknown epoch activated: %+v", placement)
	}
}

func TestRegistryRebuildQuarantineResolutionAdvancesEpochAgain(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	if _, err := store.RegisterInstance(ctx, core.InstanceRecord{InstanceId: "scan-d", IncarnationId: "inc-scan-d", State: core.InstanceActive, StorageAffinity: "same"}); err != nil {
		t.Fatal(err)
	}
	db, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	scanner := fakeRegistryScanner{"scan-d": {{InstanceId: "scan-d", DatabaseId: db, ShardId: 7, StorageURI: "machine-d/db", ClaimedOwnerEpoch: 4, DataReadiness: core.DataReadinessLocalReady, Complete: true}, {InstanceId: "scan-d", DatabaseId: db, ShardId: 7, StorageURI: "machine-d/db-copy", ClaimedOwnerEpoch: 4, DataReadiness: core.DataReadinessLocalReady, Complete: true}}}
	// Two rows from the same instance are intentionally treated conservatively
	// as duplicate evidence in this fixture by using another apparent claimant.
	scanner["scan-d"][1].InstanceId = "scan-d-peer"
	rebuilder := &RegistryRebuilder{Instances: store, Store: store, Scanner: scanner}
	if _, err := rebuilder.Rebuild(ctx, "test"); err != nil {
		t.Fatal(err)
	}
	before, err := store.GetPlacement(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if before.State != core.PlacementQuarantined {
		t.Fatalf("fixture not quarantined: %+v", before)
	}
	resolved, err := rebuilder.ResolveQuarantinedPlacement(ctx, RebuiltPlacementResolution{DatabaseId: db, OwnerInstanceId: "scan-d", DataReadiness: core.DataReadinessRestoreVerified, OperatorProofRef: "operator-proof"})
	if err != nil {
		t.Fatal(err)
	}
	if resolved.State != core.PlacementActive || resolved.OwnerInstanceId != "scan-d" || resolved.OwnerEpoch != before.OwnerEpoch+1 || resolved.DataReadiness != core.DataReadinessRestoreVerified {
		t.Fatalf("resolution did not advance authority safely: before=%+v after=%+v", before, resolved)
	}
}
