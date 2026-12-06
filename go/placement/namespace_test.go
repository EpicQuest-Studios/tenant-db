package placement

import (
	"testing"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func TestSQLiteQueryPhysicalMappingAtomicGroup(t *testing.T) {
	ns := core.PlacementNamespace{NamespaceId: "default", VirtualShardCount: 1024, QueryPhysicalShardGroupSize: 8, HashAlgorithm: core.PlacementHashSHA256First8BEModV, HashVersion: 1, State: core.PlacementNamespaceActive, CreatedAt: time.Now().UTC().Truncate(time.Millisecond), RecordVersion: 1}
	mapping, err := PhysicalShardMapping(ns, 13)
	if err != nil {
		t.Fatal(err)
	}
	if mapping.PhysicalShardIndex != 1 || mapping.FirstShardId != 8 || mapping.ShardCount != 8 || mapping.DatabaseId != "sq-1" {
		t.Fatalf("mapping=%+v", mapping)
	}
	if !ShardRangeInGroup(ns, 8, 8) || ShardRangeInGroup(ns, 9, 8) || ShardRangeInGroup(ns, 8, 4) {
		t.Fatal("atomic group validation incorrect")
	}
	shard, err := VirtualShard(ns, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	again, _ := VirtualShard(ns, "tenant-a")
	if shard != again || shard >= 1024 {
		t.Fatalf("non-deterministic/out-of-range shard %d %d", shard, again)
	}
}
