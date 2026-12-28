package routing

import (
	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
)

// Partition returns a namespace-local ID. Invalid policies never select a shard.
func Partition(p topology.Placement, k data.Key) (uint32, error) {
	return topology.PartitionFor(p, k)
}
