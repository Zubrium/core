package storage

import (
	"crypto/sha256"
	"hash"
)

// BlockHasher computes the whole-object checksum and bounded block hashes
// while the caller streams the upload.
type BlockHasher struct {
	blockBytes int
	maxBlocks  int
	size       int64
	used       int
	whole      hash.Hash
	block      hash.Hash
	blocks     [][32]byte
	finished   bool
}

func NewBlockHasher(blockBytes, maxBlocks int) (*BlockHasher, error) {
	if blockBytes < 1 || blockBytes > 4<<20 || maxBlocks < 1 || maxBlocks > 1<<20 {
		return nil, ErrInvalid
	}
	return &BlockHasher{blockBytes: blockBytes, maxBlocks: maxBlocks, whole: sha256.New(), block: sha256.New()}, nil
}

func (h *BlockHasher) Write(p []byte) (int, error) {
	if h == nil || h.finished {
		return 0, ErrInvalid
	}
	n := 0
	for len(p) > 0 {
		if len(h.blocks) >= h.maxBlocks {
			return n, ErrSize
		}
		take := min(len(p), h.blockBytes-h.used)
		_, _ = h.whole.Write(p[:take])
		_, _ = h.block.Write(p[:take])
		h.used += take
		h.size += int64(take)
		n += take
		p = p[take:]
		if h.used == h.blockBytes {
			var sum [32]byte
			copy(sum[:], h.block.Sum(nil))
			h.blocks = append(h.blocks, sum)
			h.block.Reset()
			h.used = 0
		}
	}
	return n, nil
}

func (h *BlockHasher) Finish() (BlockManifest, error) {
	if h == nil || h.finished {
		return BlockManifest{}, ErrInvalid
	}
	h.finished = true
	if h.used > 0 {
		var sum [32]byte
		copy(sum[:], h.block.Sum(nil))
		h.blocks = append(h.blocks, sum)
	}
	var whole [32]byte
	copy(whole[:], h.whole.Sum(nil))
	return BlockManifest{Size: h.size, BlockBytes: h.blockBytes, SHA256: whole, Blocks: append([][32]byte(nil), h.blocks...)}, nil
}
