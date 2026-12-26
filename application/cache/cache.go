package cache

import (
	"errors"
	"io"
	"time"
)

// ErrInvalidated means a load raced with invalidation and was not cached.
var ErrInvalidated = errors.New("cache invalidated during load")

// ByteView pins an immutable cached buffer until Close. Read and ReadAt do
// not copy the whole buffer. Bytes returns an independent copy. Callers must
// close every successful view, including on error paths.
type ByteView interface {
	io.ReadCloser
	io.ReaderAt
	Bytes() []byte
	Len() int
	Intact() bool
}

// CacheStats is the low-cardinality cache inventory needed by Core's metrics.
type CacheStats struct {
	Entries  int
	Bytes    int
	Leader   int64
	Joined   int64
	Failed   int64
	Overflow int64
}

// BoundedCache is the application-owned port for a process-local cache. The
// concrete sharded implementation is injected by infrastructure; application
// code never constructs or imports it.
type BoundedCache interface {
	GetView(key string) (ByteView, bool)
	CanStore(key string, size int) bool
	GetOrLoad(key string, ttl time.Duration, source func() ([]byte, error)) ([]byte, error)
	Put(key string, value []byte, ttl time.Duration)
	Delete(key string)
	Clear()
	Stats() CacheStats
}

// CacheBounds are the explicit startup bounds passed to the injected factory.
// No field may be inferred at runtime.
type CacheBounds struct {
	Shards             int
	MaxEntries         int
	MaxBytes           int
	PromotionInterval  int
	CoalesceEnabled    bool
	CoalesceMaxWaiters int
	CoalesceTimeout    time.Duration
}

// CacheFactory constructs bounded caches for Core's authorization, metadata
// and byte caches from fully specified bounds.
type CacheFactory interface {
	NewBoundedCache(bounds CacheBounds) BoundedCache
}
