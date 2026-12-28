package topology

import (
	"crypto/sha256"
	"encoding/binary"

	"github.com/Zubrium/core/v3/domain/data"
)

func keyHash(parts ...string) uint64 {
	h := sha256.New()
	var size [4]byte
	for _, s := range parts {
		binary.BigEndian.PutUint32(size[:], uint32(len(s)))
		_, _ = h.Write(size[:])
		_, _ = h.Write([]byte(s))
	}
	return binary.BigEndian.Uint64(h.Sum(nil))
}

// PartitionFor is the canonical partition function used by routing and
// migration validation. A record must never be copied into another partition.
func PartitionFor(p Placement, k data.Key) (uint32, error) {
	if !p.Valid() {
		return 0, data.ErrInvalid
	}
	switch p.Strategy {
	case Single, Global:
		return 0, nil
	case Hash:
		return uint32(keyHash(k.ScopeType, k.ScopeID, k.RecordKey) % uint64(p.Partitions)), nil
	case Affinity, Striped:
		n := uint64(p.Partitions)
		id := keyHash(k.ScopeType, k.ScopeID) % n
		if p.Strategy == Striped {
			id = (id + keyHash(k.RecordKey)%uint64(p.Stripes)) % n
		}
		return uint32(id), nil
	}
	return 0, data.ErrInvalid
}

// ScopePartitions returns every partition that may contain records for a
// scoped list, independent of the record key.
func ScopePartitions(p Placement, scopeType, scopeID string) ([]uint32, error) {
	if !p.Valid() {
		return nil, data.ErrInvalid
	}
	switch p.Strategy {
	case Single, Global:
		return []uint32{0}, nil
	case Hash:
		result := make([]uint32, p.Partitions)
		for i := range result {
			result[i] = uint32(i)
		}
		return result, nil
	case Affinity, Striped:
		start := keyHash(scopeType, scopeID) % uint64(p.Partitions)
		count := uint32(1)
		if p.Strategy == Striped {
			count = p.Stripes
		}
		result := make([]uint32, count)
		for i := range result {
			result[i] = uint32((start + uint64(i)) % uint64(p.Partitions))
		}
		return result, nil
	}
	return nil, data.ErrInvalid
}
