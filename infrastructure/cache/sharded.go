package cache

import (
	"bytes"
	"container/list"
	"errors"
	"hash/fnv"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

// ErrCoalesceTimeout is returned to a waiter that exceeds the configured
// coalescing deadline. The caller may retry through its normal failure path.
var ErrCoalesceTimeout = errors.New("cache coalescing timeout")

// ErrInvalidated prevents an in-flight load from repopulating an invalidated cache.
var ErrInvalidated = errors.New("cache invalidated during load")

// cachedBuffer remains charged to its shard after eviction while views pin it.
type cachedBuffer struct {
	key    string
	value  []byte
	expiry time.Time
	digest uint64
	refs   int
	cached bool
}

// View pins an immutable buffer. Close releases its budget reservation.
type View struct {
	mu     sync.Mutex
	reader *bytes.Reader
	buffer *cachedBuffer
	shard  *shard
}

func (v *View) Read(p []byte) (int, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.buffer == nil {
		return 0, io.ErrClosedPipe
	}
	return v.reader.Read(p)
}
func (v *View) ReadAt(p []byte, off int64) (int, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.buffer == nil {
		return 0, io.ErrClosedPipe
	}
	return v.reader.ReadAt(p, off)
}
func (v *View) Bytes() []byte {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.buffer == nil {
		return nil
	}
	return bytes.Clone(v.buffer.value)
}
func (v *View) Len() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.buffer == nil {
		return 0
	}
	return len(v.buffer.value)
}
func (v *View) Intact() bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.buffer != nil && viewDigest(v.buffer.value) == v.buffer.digest
}
func (v *View) Close() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.buffer == nil {
		return nil
	}
	v.shard.mu.Lock()
	v.buffer.refs--
	if !v.buffer.cached && v.buffer.refs == 0 {
		v.shard.budget.used.Add(-int64(len(v.buffer.key) + len(v.buffer.value)))
	}
	v.shard.mu.Unlock()
	v.buffer, v.reader, v.shard = nil, nil, nil
	return nil
}

func viewDigest(data []byte) uint64 {
	hash := fnv.New64a()
	_, _ = hash.Write(data)
	return hash.Sum64()
}

type shard struct {
	mu     sync.RWMutex
	items  map[string]*list.Element
	lru    *list.List
	budget *cacheBudget
}

// cacheBudget charges each buffer once, including evicted buffers pinned by readers.
type cacheBudget struct {
	used       atomic.Int64
	entries    atomic.Int64
	maxBytes   int64
	maxEntries int64
}

type flight struct {
	done    chan struct{}
	value   []byte
	err     error
	waiters int
}

type coalesceSettings struct {
	enabled    bool
	maxWaiters int
	timeout    time.Duration
}

// Stats reports low-cardinality counters required by the cache and
// concurrency specifications.
type Stats struct {
	Entries  int
	Bytes    int
	Leader   int64
	Joined   int64
	Failed   int64
	Overflow int64
}

// ShardedCache is a bounded LRU with independent read locks and a shared budget.
type ShardedCache struct {
	putMu             sync.Mutex
	loads             map[string]*loadGeneration
	budget            *cacheBudget
	shards            []*shard
	now               func() time.Time
	promotionInterval int
	promoteCounter    atomic.Uint64
	coalesce          coalesceSettings
	flightsMu         sync.Mutex
	flights           map[string]*flight
	leader            atomic.Int64
	joined            atomic.Int64
	failed            atomic.Int64
	overflow          atomic.Int64
}

type loadGeneration struct {
	users       int
	invalidated bool
}

// NewSharded constructs a cache with deterministic shard budgets. A zero entry
// limit means that bytes alone bound growth. The promotion interval controls
// sampled LRU promotion; 1 promotes on every read.
func NewSharded(shards, max, maxBytes, promotionInterval int, now func() time.Time) *ShardedCache {
	if shards < 1 {
		shards = 1
	}
	if max < 0 {
		max = 0
	}
	if maxBytes < 0 {
		maxBytes = 0
	}
	if promotionInterval < 1 {
		promotionInterval = 1
	}
	if now == nil {
		now = time.Now
	}
	budget := &cacheBudget{maxBytes: int64(maxBytes), maxEntries: int64(max)}
	entries := make([]*shard, shards)
	for index := range entries {
		entries[index] = &shard{items: make(map[string]*list.Element), lru: list.New(), budget: budget}
	}
	return &ShardedCache{
		shards: entries, budget: budget, now: now, promotionInterval: promotionInterval,
		flights: make(map[string]*flight), loads: make(map[string]*loadGeneration),
	}
}

// ConfigureCoalescing sets the bounded miss-coalescing policy. It is called
// explicitly by Core composition from validated configuration.
func (c *ShardedCache) ConfigureCoalescing(enabled bool, maxWaiters int, timeout time.Duration) {
	c.coalesce = coalesceSettings{enabled: enabled, maxWaiters: maxWaiters, timeout: timeout}
}

func (c *ShardedCache) shardFor(key string) *shard {
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(key))
	return c.shards[int(hash.Sum32())%len(c.shards)]
}

func (c *ShardedCache) promote() bool {
	interval := uint64(c.promotionInterval)
	if interval <= 1 {
		return true
	}
	return c.promoteCounter.Add(1)%interval == 0
}

// Get preserves the legacy copying contract for callers that may mutate bytes.
func (c *ShardedCache) Get(key string) ([]byte, bool) {
	view, ok := c.GetView(key)
	if !ok {
		return nil, false
	}
	defer view.Close()
	return view.Bytes(), true
}

// GetView pins the buffer without copying or hashing it on the hit path.
func (c *ShardedCache) GetView(key string) (*View, bool) {
	s := c.shardFor(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	element, ok := s.items[key]
	if !ok {
		return nil, false
	}
	cached := element.Value.(*cachedBuffer)
	if !c.now().Before(cached.expiry) {
		s.remove(element)
		return nil, false
	}
	if c.promote() {
		s.lru.MoveToFront(element)
	}
	cached.refs++
	return &View{reader: bytes.NewReader(cached.value), buffer: cached, shard: s}, true
}

// CanStore reports whether a new buffer can fit after reclaiming unpinned
// entries. Admission is rechecked under the write lock by Put.
func (c *ShardedCache) CanStore(key string, size int) bool {
	if key == "" || size <= 0 {
		return false
	}
	needed := int64(len(key)) + int64(size)
	if needed > c.budget.maxBytes {
		return false
	}
	c.putMu.Lock()
	defer c.putMu.Unlock()
	used, entries := c.budget.used.Load(), c.budget.entries.Load()
	var reclaimable int64
	var removable int64
	for _, shard := range c.shards {
		shard.mu.RLock()
		for _, item := range shard.items {
			buffer := item.Value.(*cachedBuffer)
			if buffer.refs == 0 {
				reclaimable += int64(len(buffer.key) + len(buffer.value))
				removable++
			}
		}
		shard.mu.RUnlock()
	}
	return used-reclaimable <= c.budget.maxBytes-needed &&
		(c.budget.maxEntries == 0 || entries-removable < c.budget.maxEntries)
}

func (c *ShardedCache) Put(key string, value []byte, ttl time.Duration) {
	if key == "" || len(value) == 0 || ttl <= 0 {
		return
	}
	needed := int64(len(key)) + int64(len(value))
	if needed > c.budget.maxBytes {
		return
	}
	// Serialize admissions, while reads and releases remain shard-local.
	c.putMu.Lock()
	defer c.putMu.Unlock()
	c.putLocked(key, value, ttl)
}

func (c *ShardedCache) putLocked(key string, value []byte, ttl time.Duration) {
	if key == "" || len(value) == 0 || ttl <= 0 {
		return
	}
	needed := int64(len(key)) + int64(len(value))
	if needed > c.budget.maxBytes {
		return
	}
	target := c.shardFor(key)
	target.mu.Lock()
	if old, ok := target.items[key]; ok {
		target.remove(old)
	}
	target.mu.Unlock()
	for c.budget.used.Load() > c.budget.maxBytes-needed ||
		(c.budget.maxEntries > 0 && c.budget.entries.Load() >= c.budget.maxEntries) {
		removed := false
		// Prefer the target shard, then reclaim from other shards.
		for _, shard := range append([]*shard{target}, c.shards...) {
			shard.mu.Lock()
			for item := shard.lru.Back(); item != nil; item = item.Prev() {
				if item.Value.(*cachedBuffer).refs == 0 {
					shard.remove(item)
					removed = true
					break
				}
			}
			shard.mu.Unlock()
			if removed {
				break
			}
		}
		if !removed {
			return
		}
	}
	stored := bytes.Clone(value)
	cached := &cachedBuffer{key: key, value: stored, expiry: c.now().Add(ttl), digest: viewDigest(stored), cached: true}
	target.mu.Lock()
	target.items[key] = target.lru.PushFront(cached)
	c.budget.used.Add(needed)
	c.budget.entries.Add(1)
	target.mu.Unlock()
}

func (c *ShardedCache) Delete(key string) {
	c.putMu.Lock()
	defer c.putMu.Unlock()
	if load := c.loads[key]; load != nil {
		load.invalidated = true
		delete(c.loads, key)
	}
	s := c.shardFor(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	if element, ok := s.items[key]; ok {
		s.remove(element)
	}
}

func (c *ShardedCache) Clear() {
	c.putMu.Lock()
	defer c.putMu.Unlock()
	for key, load := range c.loads {
		load.invalidated = true
		delete(c.loads, key)
	}
	for _, s := range c.shards {
		s.mu.Lock()
		for s.lru.Len() > 0 {
			s.remove(s.lru.Back())
		}
		s.mu.Unlock()
	}
}

func (s *shard) remove(element *list.Element) {
	cached := element.Value.(*cachedBuffer)
	delete(s.items, cached.key)
	cached.cached = false
	s.budget.entries.Add(-1)
	if cached.refs == 0 {
		s.budget.used.Add(-int64(len(cached.key) + len(cached.value)))
	}
	s.lru.Remove(element)
}

// GetOrLoad coalesces concurrent misses for one key into a single leader load.
func (c *ShardedCache) GetOrLoad(key string, ttl time.Duration, source func() ([]byte, error)) ([]byte, error) {
	if view, ok := c.GetView(key); ok {
		defer view.Close()
		return view.Bytes(), nil
	}
	if !c.coalesce.enabled || source == nil {
		return c.loadDirect(key, ttl, source)
	}
	c.flightsMu.Lock()
	if existing, ok := c.flights[key]; ok {
		if existing.waiters >= c.coalesce.maxWaiters {
			c.flightsMu.Unlock()
			c.failed.Add(1)
			return nil, ErrCoalesceTimeout
		}
		existing.waiters++
		c.joined.Add(1)
		c.flightsMu.Unlock()
		select {
		case <-existing.done:
			return bytes.Clone(existing.value), existing.err
		case <-time.After(c.coalesce.timeout):
			c.failed.Add(1)
			return nil, ErrCoalesceTimeout
		}
	}
	current := &flight{done: make(chan struct{})}
	c.flights[key] = current
	c.flightsMu.Unlock()
	c.leader.Add(1)

	value, err := c.loadDirect(key, ttl, source)
	c.flightsMu.Lock()
	current.value = bytes.Clone(value)
	current.err = err
	delete(c.flights, key)
	close(current.done)
	c.flightsMu.Unlock()
	return value, err
}

func (c *ShardedCache) loadDirect(key string, ttl time.Duration, source func() ([]byte, error)) ([]byte, error) {
	if source == nil {
		return nil, errors.New("nil cache source")
	}
	c.putMu.Lock()
	load := c.loads[key]
	if load == nil {
		load = &loadGeneration{}
		c.loads[key] = load
	}
	load.users++
	c.putMu.Unlock()
	value, err := source()
	c.putMu.Lock()
	load.users--
	if load.users == 0 && c.loads[key] == load {
		delete(c.loads, key)
	}
	if err == nil && load.invalidated {
		err = ErrInvalidated
		value = nil
	}
	if err == nil {
		c.putLocked(key, value, ttl)
	}
	c.putMu.Unlock()
	return bytes.Clone(value), err
}

// InvalidateBatch applies bounded batches of invalidation notifications. When
// the notification set is larger than one batch, the whole cache is cleared so
// that a stale entry can never survive an overflow.
func (c *ShardedCache) InvalidateBatch(keys []string, batchSize int, _ time.Duration) {
	if len(keys) == 0 {
		return
	}
	if batchSize <= 0 || len(keys) > batchSize {
		c.overflow.Add(1)
		c.Clear()
		return
	}
	for _, key := range keys {
		c.Delete(key)
	}
}

func (c *ShardedCache) Stats() Stats {
	stats := Stats{
		Leader: c.leader.Load(), Joined: c.joined.Load(),
		Failed: c.failed.Load(), Overflow: c.overflow.Load(),
	}
	for _, s := range c.shards {
		s.mu.RLock()
		stats.Entries += len(s.items)
		s.mu.RUnlock()
	}
	stats.Bytes = int(c.budget.used.Load())
	return stats
}
