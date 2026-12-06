package placement

import (
	"fmt"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

const DefaultNamespaceID = "default"

// PhysicalMapping is the canonical SQLite QUERY virtual-to-physical mapping.
type PhysicalMapping struct {
	PhysicalShardIndex uint32
	FirstShardId       uint32
	ShardCount         uint32
	DatabaseId         core.DatabaseId
}

func ValidateNamespace(namespace core.PlacementNamespace) error {
	if err := namespace.Validate(); err != nil {
		return err
	}
	if namespace.State != core.PlacementNamespaceActive {
		return fmt.Errorf("placement namespace %q is not active", namespace.NamespaceId)
	}
	if namespace.HashAlgorithm != core.PlacementHashSHA256First8BEModV || namespace.HashVersion != 1 {
		return fmt.Errorf("unsupported placement namespace hash contract")
	}
	return nil
}

// VirtualShard computes the immutable tenant->virtual-shard mapping and
// enforces the namespace-specific [0,V) bound in addition to the wire bound.
func VirtualShard(namespace core.PlacementNamespace, tenantID core.TenantId) (uint32, error) {
	if err := ValidateNamespace(namespace); err != nil {
		return 0, err
	}
	shard, err := core.ComputeVirtualShard(tenantID, uint32(namespace.VirtualShardCount))
	if err != nil {
		return 0, err
	}
	if shard >= uint32(namespace.VirtualShardCount) {
		return 0, fmt.Errorf("virtual shard outside namespace bound")
	}
	return shard, nil
}

// PhysicalShardMapping implements floor(shardId/G), firstShardId=index*G and
// databaseId=sq-decimal(index). Callers must treat all G virtual shards as one
// atomic ownership/movement group.
func PhysicalShardMapping(namespace core.PlacementNamespace, shardID uint32) (PhysicalMapping, error) {
	if err := ValidateNamespace(namespace); err != nil {
		return PhysicalMapping{}, err
	}
	if shardID >= uint32(namespace.VirtualShardCount) {
		return PhysicalMapping{}, fmt.Errorf("virtual shard %d outside namespace %q bound", shardID, namespace.NamespaceId)
	}
	g := uint32(namespace.QueryPhysicalShardGroupSize)
	index, err := core.ComputePhysicalShardIndex(shardID, g)
	if err != nil {
		return PhysicalMapping{}, err
	}
	return PhysicalMapping{
		PhysicalShardIndex: index,
		FirstShardId:       index * g,
		ShardCount:         g,
		DatabaseId:         core.SQLiteQueryDatabaseId(index),
	}, nil
}

// ShardRangeInGroup reports whether first/count exactly describe one canonical
// atomic physical shard group for the namespace.
func ShardRangeInGroup(namespace core.PlacementNamespace, firstShardID, count uint32) bool {
	g := uint32(namespace.QueryPhysicalShardGroupSize)
	return count == g && firstShardID%g == 0 && firstShardID+count <= uint32(namespace.VirtualShardCount)
}
