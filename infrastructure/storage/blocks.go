package storage

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"sync"

	domain "github.com/Zubrium/core/v3/domain/storage"
)

type Replica struct {
	Store domain.Store
	Key   string
}

// BlockReader verifies each complete block before exposing any of its bytes.
// A failed replica is retried at the same block, including for partial ranges.
type BlockReader struct {
	mu         sync.Mutex
	ctx        context.Context
	cancel     context.CancelFunc
	manifest   domain.BlockManifest
	replicas   []Replica
	pos, end   int64
	blockIndex int64
	buf        []byte
	preferred  int
	closed     bool
	onFailure  func(int, error)
}

func NewBlockReader(ctx context.Context, m domain.BlockManifest, replicas []Replica, start, length int64) (*BlockReader, error) {
	if ctx == nil || !m.Valid() || len(replicas) == 0 || len(replicas) > 256 || start < 0 || length < 0 || start > m.Size || length > m.Size-start {
		return nil, domain.ErrInvalid
	}
	for _, r := range replicas {
		if r.Store == nil || !domain.ValidKey(r.Key) {
			return nil, domain.ErrInvalid
		}
	}
	m.Blocks = append([][32]byte(nil), m.Blocks...)
	streamCtx, cancel := context.WithCancel(ctx)
	return &BlockReader{ctx: streamCtx, cancel: cancel, manifest: m, replicas: append([]Replica(nil), replicas...), pos: start, end: start + length, blockIndex: -1}, nil
}

func (r *BlockReader) load(index int64) error {
	start := index * int64(r.manifest.BlockBytes)
	length := min(int64(r.manifest.BlockBytes), r.manifest.Size-start)
	if length <= 0 {
		return domain.ErrRange
	}
	var last error
	for n := 0; n < len(r.replicas); n++ {
		if err := r.ctx.Err(); err != nil {
			return err
		}
		i := (r.preferred + n) % len(r.replicas)
		replica := r.replicas[i]
		stream, err := replica.Store.ReadRange(r.ctx, replica.Key, start, length)
		if err != nil {
			last = err
			if r.onFailure != nil && r.ctx.Err() == nil {
				r.onFailure(i, err)
			}
			continue
		}
		// A range body may be blocked in Read even after its request was
		// cancelled. Interrupt it without waiting for the reader lock.
		closeStream := sync.OnceValue(stream.Close)
		stop := context.AfterFunc(r.ctx, func() { _ = closeStream() })
		buf := make([]byte, int(length))
		_, err = io.ReadFull(stream, buf)
		if err == nil {
			var extra [1]byte
			count, e := stream.Read(extra[:])
			if count != 0 || e != io.EOF {
				err = domain.ErrSize
			}
		}
		stop()
		closeErr := closeStream()
		if cancelled := r.ctx.Err(); cancelled != nil {
			return cancelled
		}
		if err == nil {
			err = closeErr
		}
		if err == nil && sha256.Sum256(buf) != r.manifest.Blocks[index] {
			err = domain.ErrIntegrity
		}
		if err != nil {
			last = err
			if r.onFailure != nil && r.ctx.Err() == nil {
				r.onFailure(i, err)
			}
			continue
		}
		r.buf = buf
		r.blockIndex = index
		r.preferred = i
		return nil
	}
	if err := r.ctx.Err(); err != nil {
		return err
	}
	return errors.Join(domain.ErrUnavailable, last)
}

func (r *BlockReader) Read(p []byte) (int, error) {
	if r == nil {
		return 0, domain.ErrUnavailable
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return 0, domain.ErrUnavailable
	}
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	if len(p) == 0 {
		return 0, nil
	}
	if r.pos == r.end {
		return 0, io.EOF
	}
	index := r.pos / int64(r.manifest.BlockBytes)
	if index != r.blockIndex {
		if err := r.load(index); err != nil {
			return 0, err
		}
	}
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	offset := r.pos - index*int64(r.manifest.BlockBytes)
	count := min(int64(len(p)), int64(len(r.buf))-offset, r.end-r.pos)
	n := copy(p, r.buf[offset:offset+count])
	r.pos += int64(n)
	return n, nil
}

func (r *BlockReader) Close() error {
	if r != nil {
		// Read owns mu during I/O. Cancel first so a pending range request
		// or blocked body can finish before we release the shared buffers.
		if r.cancel != nil {
			r.cancel()
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		r.closed = true
		r.manifest.Blocks = nil
		r.onFailure = nil
		r.buf = nil
		r.replicas = nil
	}
	return nil
}

var _ io.ReadCloser = (*BlockReader)(nil)

// VerifiedStoreReader binds a single immutable store to block verification.
// Additional replica selection is supplied by the owning composition.
type VerifiedStoreReader struct{ Store domain.Store }

func (r VerifiedStoreReader) ReadVerified(ctx context.Context, key string, manifest domain.BlockManifest, start, length int64) (io.ReadCloser, error) {
	return NewBlockReader(ctx, manifest, []Replica{{Store: r.Store, Key: key}}, start, length)
}
