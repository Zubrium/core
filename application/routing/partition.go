package routing

import (
	"crypto/sha256"
	"encoding/binary"
	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
)

func hash(parts ...string) uint64 {
	h := sha256.New()
	var size [4]byte
	for _, s := range parts {
		binary.BigEndian.PutUint32(size[:], uint32(len(s)))
		h.Write(size[:])
		h.Write([]byte(s))
	}
	return binary.BigEndian.Uint64(h.Sum(nil))
}

// Partition returns a namespace-local ID. Invalid policies never select a shard.
func Partition(p topology.Placement, k data.Key) (uint32, error) {
	return topology.PartitionFor(p, k)
}
