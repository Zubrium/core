// Package ephemeral implements bounded, process-local Core record storage.
package ephemeral

import (
	"bytes"
	"container/heap"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"math"
	"math/big"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	d "github.com/Zubrium/core/v2/domain/data"
)

const shardCount = 64
const expiryBatch = 128

type memoryKey struct {
	owner string
	d.Key
}
type scopeKey struct{ owner, namespace, kind, id string }

func scopeOf(k memoryKey) scopeKey { return scopeKey{k.owner, k.Namespace, k.ScopeType, k.ScopeID} }

type entry struct {
	key       memoryKey
	record    d.Record
	size      int64
	heapIndex int
}
type recordShard struct {
	mu      sync.RWMutex
	records map[memoryKey]*entry
	keys    map[scopeKey]*keyNode
}
type expiryHeap []*entry

func (h expiryHeap) Len() int           { return len(h) }
func (h expiryHeap) Less(i, j int) bool { return h[i].record.ExpiresAt.Before(*h[j].record.ExpiresAt) }
func (h expiryHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i]; h[i].heapIndex = i; h[j].heapIndex = j }
func (h *expiryHeap) Push(x any)        { e := x.(*entry); e.heapIndex = len(*h); *h = append(*h, e) }
func (h *expiryHeap) Pop() any {
	old := *h
	n := len(old)
	e := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	e.heapIndex = -1
	return e
}

// ModuleData serializes mutations and global accounting. Reads lock only the
// scope shard. Batches lock all affected shards in ascending order at commit.
type ModuleData struct {
	writeMu           sync.Mutex
	shards            [shardCount]recordShard
	expiry            expiryHeap
	generation        string
	counter           uint64
	count, maxRecords int
	maxBytes, used    int64
	now               func() time.Time
	closed            atomic.Bool
	wake, stop, done  chan struct{}
	closeOnce         sync.Once
}

func NewModuleData(maxRecords int, maxBytes int64) (*ModuleData, error) {
	if maxRecords <= 0 || maxRecords > 1000000 || maxBytes <= 0 || maxBytes > 1<<40 {
		return nil, d.ErrInvalid
	}
	var generation [16]byte
	if _, err := rand.Read(generation[:]); err != nil {
		return nil, err
	}
	m := &ModuleData{generation: hex.EncodeToString(generation[:]), maxRecords: maxRecords, maxBytes: maxBytes,
		now: time.Now, wake: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{})}
	for i := range m.shards {
		m.shards[i].records = make(map[memoryKey]*entry)
		m.shards[i].keys = make(map[scopeKey]*keyNode)
	}
	go m.schedule()
	return m, nil
}

func shardIndex(k memoryKey) int {
	h := fnv.New64a()
	for _, part := range []string{k.owner, k.Namespace, k.ScopeType, k.ScopeID} {
		_, _ = h.Write([]byte(part))
		_, _ = h.Write([]byte{0})
	}
	return int(h.Sum64() % shardCount)
}
func (m *ModuleData) Close() {
	m.closeOnce.Do(func() {
		m.writeMu.Lock()
		m.closed.Store(true)
		close(m.stop)
		for i := range m.shards {
			s := &m.shards[i]
			s.mu.Lock()
			s.records = nil
			s.keys = nil
			s.mu.Unlock()
		}
		m.expiry = nil
		m.count = 0
		m.used = 0
		m.writeMu.Unlock()
		<-m.done
	})
}
func (m *ModuleData) ready(ctx context.Context) error {
	if ctx == nil || m.closed.Load() {
		return d.ErrInvalid
	}
	return ctx.Err()
}
func expired(r d.Record, now time.Time) bool { return r.ExpiresAt != nil && !r.ExpiresAt.After(now) }
func clone(r d.Record) d.Record {
	r.Payload = bytes.Clone(r.Payload)
	r.IndexData = bytes.Clone(r.IndexData)
	if r.ExpiresAt != nil {
		v := *r.ExpiresAt
		r.ExpiresAt = &v
	}
	return r
}
func (m *ModuleData) Get(ctx context.Context, owner string, k d.Key) (d.Record, error) {
	return m.get(ctx, owner, k, false)
}
func (m *ModuleData) GetExpired(ctx context.Context, owner string, k d.Key) (d.Record, error) {
	return m.get(ctx, owner, k, true)
}
func (m *ModuleData) get(ctx context.Context, owner string, key d.Key, onlyExpired bool) (d.Record, error) {
	k := memoryKey{owner, key}
	s := &m.shards[shardIndex(k)]
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := m.ready(ctx); err != nil {
		return d.Record{}, err
	}
	e, ok := s.records[k]
	if !ok || expired(e.record, m.now()) != onlyExpired {
		return d.Record{}, d.ErrNotFound
	}
	return clone(e.record), nil
}
func (m *ModuleData) Put(ctx context.Context, owner string, k d.Key, v d.Value, expected d.Revision, _, _ int) (d.Record, error) {
	rows, err := m.apply(ctx, owner, []d.Mutation{{Key: k, Value: &v, ExpectedRevision: expected}}, true)
	if err != nil {
		return d.Record{}, err
	}
	return clone(rows[memoryKey{owner, k}]), nil
}
func (m *ModuleData) Delete(ctx context.Context, owner string, k d.Key, expected d.Revision) error {
	_, err := m.apply(ctx, owner, []d.Mutation{{Key: k, ExpectedRevision: expected}}, true)
	return err
}
func (m *ModuleData) Batch(ctx context.Context, owner string, mutations []d.Mutation, _, _, _, _ int) error {
	_, err := m.apply(ctx, owner, mutations, false)
	return err
}
func recordSize(k memoryKey, r d.Record) int64 {
	return int64(320 + len(k.owner) + len(k.Namespace) + len(k.ScopeType) + len(k.ScopeID) + len(k.RecordKey) + len(r.Payload) + len(r.IndexData))
}
func (m *ModuleData) removeLocked(e *entry) {
	s := &m.shards[shardIndex(e.key)]
	delete(s.records, e.key)
	scope := scopeOf(e.key)
	root := deleteKey(s.keys[scope], e.key.RecordKey)
	if root == nil {
		delete(s.keys, scope)
	} else {
		s.keys[scope] = root
	}
	if e.heapIndex >= 0 {
		heap.Remove(&m.expiry, e.heapIndex)
	}
	m.count--
	m.used -= e.size
}
func (m *ModuleData) insertLocked(e *entry) {
	s := &m.shards[shardIndex(e.key)]
	s.records[e.key] = e
	scope := scopeOf(e.key)
	s.keys[scope] = insertKey(s.keys[scope], e.key.RecordKey)
	heap.Push(&m.expiry, e)
	m.count++
	m.used += e.size
}
func (m *ModuleData) signal() {
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

func (m *ModuleData) apply(ctx context.Context, owner string, mutations []d.Mutation, single bool) (map[memoryKey]d.Record, error) {
	m.writeMu.Lock()
	defer m.writeMu.Unlock()
	if err := m.ready(ctx); err != nil {
		return nil, err
	}
	if len(mutations) == 0 {
		return nil, d.ErrInvalid
	}
	now := m.now()
	changes := make(map[memoryKey]*entry, len(mutations))
	count, used, counter := m.count, m.used, m.counter
	for _, mutation := range mutations {
		k := memoryKey{owner, mutation.Key}
		if _, dup := changes[k]; dup || !mutation.ExpectedRevision.Valid() {
			return nil, d.ErrInvalid
		}
		old, exists := m.shards[shardIndex(k)].records[k]
		if single && mutation.Value == nil && !exists {
			return nil, d.ErrNotFound
		}
		if mutation.ExpectedRevision == "" {
			if mutation.Value == nil {
				return nil, d.ErrInvalid
			}
			if exists && !expired(old.record, now) {
				return nil, d.ErrConflict
			}
		} else if !exists || old.record.Revision != mutation.ExpectedRevision || (mutation.Value != nil && expired(old.record, now)) {
			return nil, d.ErrConflict
		}
		if exists {
			count--
			used -= old.size
		}
		if mutation.Value == nil {
			changes[k] = nil
			continue
		}
		v := *mutation.Value
		if v.TTL <= 0 {
			return nil, d.ErrInvalid
		}
		expires := now.Add(v.TTL)
		if !expires.After(now) || expires.Sub(now) != v.TTL {
			return nil, d.ErrInvalid
		}
		if counter == math.MaxUint64 {
			return nil, d.ErrLimit
		}
		counter++
		r := d.Record{Payload: bytes.Clone(v.Payload), PayloadVersion: v.PayloadVersion, IndexData: bytes.Clone(v.IndexData),
			Revision: d.Revision("e:" + m.generation + ":" + strconv.FormatUint(counter, 10)), ExpiresAt: &expires,
			CreatedAt: now.Round(0).UTC(), UpdatedAt: now.Round(0).UTC()}
		if len(r.IndexData) == 0 {
			r.IndexData = json.RawMessage("{}")
		}
		if exists && !expired(old.record, now) {
			r.CreatedAt = old.record.CreatedAt
		}
		e := &entry{key: k, record: r, size: recordSize(k, r), heapIndex: -1}
		changes[k] = e
		count++
		used += e.size
	}
	// Inspect only the expired part of the heap. No data changes on failure.
	var prune []*entry
	if count > m.maxRecords || used > m.maxBytes {
		var visit func(int)
		visit = func(i int) {
			if i >= len(m.expiry) || (count <= m.maxRecords && used <= m.maxBytes) {
				return
			}
			e := m.expiry[i]
			if !expired(e.record, now) {
				return
			}
			if _, changed := changes[e.key]; !changed {
				prune = append(prune, e)
				count--
				used -= e.size
			}
			visit(2*i + 1)
			visit(2*i + 2)
		}
		visit(0)
		if count > m.maxRecords || used > m.maxBytes {
			return nil, d.ErrLimit
		}
	}
	var touched [shardCount]bool
	for k := range changes {
		touched[shardIndex(k)] = true
	}
	for _, e := range prune {
		touched[shardIndex(e.key)] = true
	}
	for i, yes := range touched {
		if yes {
			m.shards[i].mu.Lock()
		}
	}
	defer func() {
		for i := shardCount - 1; i >= 0; i-- {
			if touched[i] {
				m.shards[i].mu.Unlock()
			}
		}
	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for _, e := range prune {
		m.removeLocked(e)
	}
	result := make(map[memoryKey]d.Record, len(changes))
	for k, e := range changes {
		if old := m.shards[shardIndex(k)].records[k]; old != nil {
			m.removeLocked(old)
		}
		if e != nil {
			m.insertLocked(e)
			result[k] = e.record
		}
	}
	m.counter = counter
	m.signal()
	return result, nil
}

// schedule uses one timer for the entire store. Cleanup is bounded per wake.
func (m *ModuleData) schedule() {
	defer close(m.done)
	for {
		m.writeMu.Lock()
		if m.closed.Load() {
			m.writeMu.Unlock()
			return
		}
		var delay time.Duration
		hasExpiry := len(m.expiry) > 0
		if hasExpiry {
			now := m.now()
			delay = m.expiry[0].record.ExpiresAt.Sub(now)
			if delay <= 0 {
				for n := 0; n < expiryBatch && len(m.expiry) > 0 && expired(m.expiry[0].record, now); n++ {
					e := m.expiry[0]
					s := &m.shards[shardIndex(e.key)]
					s.mu.Lock()
					m.removeLocked(e)
					s.mu.Unlock()
				}
				m.writeMu.Unlock()
				continue
			}
		}
		m.writeMu.Unlock()
		if !hasExpiry {
			select {
			case <-m.wake:
			case <-m.stop:
				return
			}
			continue
		}
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-m.wake:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-m.stop:
			timer.Stop()
			return
		}
	}
}

func (m *ModuleData) List(ctx context.Context, owner, namespace, scopeType, scopeID, after string, selectors []d.ContainmentSelector, limit int) ([]d.Key, []d.Record, string, error) {
	return m.list(ctx, owner, namespace, scopeType, scopeID, after, selectors, limit, false)
}
func (m *ModuleData) ListExpired(ctx context.Context, owner, namespace, scopeType, scopeID, after string, limit int) ([]d.Key, []d.Record, string, error) {
	return m.list(ctx, owner, namespace, scopeType, scopeID, after, nil, limit, true)
}
func (m *ModuleData) list(ctx context.Context, owner, namespace, scopeType, scopeID, after string, selectors []d.ContainmentSelector, limit int, onlyExpired bool) ([]d.Key, []d.Record, string, error) {
	if limit < 1 || limit > 1000 {
		return nil, nil, "", d.ErrInvalid
	}
	compiled, err := compileSelectors(selectors)
	if err != nil {
		return nil, nil, "", err
	}
	scope := scopeKey{owner, namespace, scopeType, scopeID}
	k := memoryKey{owner, d.Key{Namespace: namespace, ScopeType: scopeType, ScopeID: scopeID}}
	s := &m.shards[shardIndex(k)]
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err = m.ready(ctx); err != nil {
		return nil, nil, "", err
	}
	now := m.now()
	iterator := newKeyIterator(s.keys[scope], after)
	keys := make([]d.Key, 0, limit)
	rows := make([]d.Record, 0, limit)
	next := ""
	for {
		name, ok := iterator.next()
		if !ok {
			break
		}
		if err = ctx.Err(); err != nil {
			return nil, nil, "", err
		}
		k.RecordKey = name
		e := s.records[k]
		if expired(e.record, now) != onlyExpired {
			continue
		}
		match, err := matches(e.record.IndexData, compiled)
		if err != nil {
			return nil, nil, "", err
		}
		if !match {
			continue
		}
		if len(keys) == limit {
			next = keys[len(keys)-1].RecordKey
			break
		}
		keys = append(keys, k.Key)
		rows = append(rows, clone(e.record))
	}
	return keys, rows, next, nil
}

func decode(b []byte) (map[string]any, error) {
	var v map[string]any
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	if err := dec.Decode(&v); err != nil || v == nil {
		return nil, d.ErrInvalid
	}
	return v, nil
}

type compiledSelectors [][]map[string]any

func compileSelectors(selectors []d.ContainmentSelector) (compiledSelectors, error) {
	var result compiledSelectors
	for _, selector := range selectors {
		if len(selector.Alternatives) == 0 {
			return nil, d.ErrInvalid
		}
		alternatives := make([]map[string]any, 0, len(selector.Alternatives))
		for _, raw := range selector.Alternatives {
			fragment, err := decode(raw)
			if err != nil {
				return nil, err
			}
			alternatives = append(alternatives, fragment)
		}
		result = append(result, alternatives)
	}
	return result, nil
}

func matches(index []byte, selectors compiledSelectors) (bool, error) {
	if len(selectors) == 0 {
		return true, nil
	}
	object, err := decode(index)
	if err != nil {
		return false, err
	}
	for _, alternatives := range selectors {
		found := false
		for _, fragment := range alternatives {
			ok := true
			for k, want := range fragment {
				actual, exists := object[k]
				if !exists || !contains(actual, want) {
					ok = false
					break
				}
			}
			if ok {
				found = true
				break
			}
		}
		if !found {
			return false, nil
		}
	}
	return true, nil
}
func contains(actual, want any) bool {
	switch w := want.(type) {
	case json.Number:
		a, ok := actual.(json.Number)
		if !ok {
			return false
		}
		x, xok := new(big.Rat).SetString(string(a))
		y, yok := new(big.Rat).SetString(string(w))
		return xok && yok && x.Cmp(y) == 0
	case []any:
		a, ok := actual.([]any)
		if !ok {
			return false
		}
		for _, item := range w {
			found := false
			for _, v := range a {
				if contains(v, item) {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		return true
	default:
		return fmt.Sprint(actual) == fmt.Sprint(want) && fmt.Sprintf("%T", actual) == fmt.Sprintf("%T", want)
	}
}

var _ d.Repository = (*ModuleData)(nil)
