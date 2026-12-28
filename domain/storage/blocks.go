package storage

import "errors"

var ErrIntegrity = errors.New("object block integrity check failed")

type BlockConfig struct {
	BlockBytes int
	MaxBlocks  int
}

func (c BlockConfig) Valid() bool {
	return c.BlockBytes >= 1 && c.BlockBytes <= 4<<20 && c.MaxBlocks >= 1 && c.MaxBlocks <= 1<<20
}

// BlockManifest is bound to an immutable object version. Its hashes must come
// from authoritative metadata, never from an unverified replica.
type BlockManifest struct {
	Size       int64
	BlockBytes int
	SHA256     [32]byte
	Blocks     [][32]byte
}

func (m BlockManifest) Valid() bool {
	if m.Size < 0 || m.BlockBytes < 1 || m.BlockBytes > 4<<20 {
		return false
	}
	count := m.Size / int64(m.BlockBytes)
	if m.Size%int64(m.BlockBytes) != 0 {
		count++
	}
	return count <= 1<<20 && count == int64(len(m.Blocks))
}
