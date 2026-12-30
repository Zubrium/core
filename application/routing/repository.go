package routing

import (
	"context"
	"errors"
	"time"

	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
)

var ErrPlacement = errors.New("invalid or incomplete partition ownership")

// Snapshot binds a single module namespace to an immutable set of physical owners.
// The caller owns the pools and must keep them alive for the lifetime of the snapshot.
type Snapshot struct {
	module, namespace string
	generation        uint64
	policy            topology.Placement
	owners            []string
	stores            map[string]data.Repository
	all               []string
	hashAttribution   map[string]partitionAttribution
	observer          OperationObserver
}

type partitionAttribution struct {
	partition uint32
	known     bool
}

func addAttribution(index map[string]partitionAttribution, owner string, partition uint32) {
	if _, exists := index[owner]; exists {
		index[owner] = partitionAttribution{}
	} else {
		index[owner] = partitionAttribution{partition: partition, known: true}
	}
}

// Attempt describes one completed call to a physical owner. Lists may span
// partitions, in which case PartitionKnown is false. No keys or values are sent.
type Attempt struct {
	Module, Namespace, Shard string
	Partition                uint32
	PartitionKnown           bool
	Generation               uint64
	Elapsed                  time.Duration
}

// OperationObserver must be concurrency-safe and return promptly.
type OperationObserver interface{ ObserveAttempt(Attempt) }

type attemptTimer struct {
	observer OperationObserver
	attempt  Attempt
	start    time.Time
}

func (t attemptTimer) finish() {
	if t.observer != nil {
		t.attempt.Elapsed = time.Since(t.start)
		t.observer.ObserveAttempt(t.attempt)
	}
}

func (s *Snapshot) observe(shard string, part uint32, known bool) attemptTimer {
	if s.observer == nil {
		return attemptTimer{}
	}
	return attemptTimer{observer: s.observer, start: time.Now(), attempt: Attempt{Module: s.module, Namespace: s.namespace, Shard: shard, Partition: part, PartitionKnown: known, Generation: s.generation}}
}

// A scoped list can be attributed only when this owner serves exactly one of
// the partitions that may contain the scope. The returned rows alone cannot
// establish that, since a page can be empty or truncated.
func (s *Snapshot) observePartitions(owner string, partitions []uint32) attemptTimer {
	if len(partitions) == 1 {
		return s.observe(owner, partitions[0], true)
	}
	return s.observe(owner, 0, false)
}

func (s *Snapshot) observeKey(module string, key data.Key) attemptTimer {
	if s.observer == nil {
		return attemptTimer{}
	}
	part, err := s.resolve(module, key)
	if err != nil {
		return attemptTimer{}
	}
	return s.observe(s.owners[part], part, true)
}

func NewSnapshot(module, namespace string, generation uint64, p topology.Placement, owners []string, stores map[string]data.Repository) (*Snapshot, error) {
	if module == "" || namespace == "" || generation == 0 || !p.Valid() || uint64(len(owners)) != uint64(p.Partitions) {
		return nil, ErrPlacement
	}
	s := &Snapshot{module: module, namespace: namespace, generation: generation, policy: p, owners: append([]string(nil), owners...), stores: make(map[string]data.Repository)}
	if p.Strategy == topology.Hash {
		// Ordinary hash lists can touch every partition. Compute their owner
		// attribution once rather than allocating a partition list per request.
		s.hashAttribution = make(map[string]partitionAttribution)
	}
	for part, id := range s.owners {
		if id == "" || stores[id] == nil {
			return nil, ErrPlacement
		}
		if _, ok := s.stores[id]; !ok {
			s.all = append(s.all, id)
			s.stores[id] = stores[id]
		}
		if s.hashAttribution != nil {
			addAttribution(s.hashAttribution, id, uint32(part))
		}
	}
	return s, nil
}

func (s *Snapshot) resolve(module string, k data.Key) (uint32, error) {
	if module != s.module || k.Namespace != s.namespace {
		return 0, data.ErrInvalid
	}
	return Partition(s.policy, k)
}

func (s *Snapshot) store(module string, k data.Key) (data.Repository, error) {
	id, err := s.resolve(module, k)
	if err != nil {
		return nil, err
	}
	return s.stores[s.owners[id]], nil
}

func (s *Snapshot) Get(ctx context.Context, m string, k data.Key) (data.Record, error) {
	r, e := s.store(m, k)
	if e != nil {
		return data.Record{}, e
	}
	if s.observer != nil {
		defer s.observeKey(m, k).finish()
	}
	return r.Get(ctx, m, k)
}
func (s *Snapshot) GetWithPolicy(ctx context.Context, m string, k data.Key, policy data.ReadPolicy) (data.Record, error) {
	r, err := s.store(m, k)
	if err != nil {
		return data.Record{}, err
	}
	if cr, ok := r.(data.ConsistentRepository); ok {
		if s.observer != nil {
			defer s.observeKey(m, k).finish()
		}
		return cr.GetWithPolicy(ctx, m, k, policy)
	}
	if policy.Mode == data.ReadStrong && policy.Valid() {
		if s.observer != nil {
			defer s.observeKey(m, k).finish()
		}
		return r.Get(ctx, m, k)
	}
	return data.Record{}, data.ErrInvalid
}
func (s *Snapshot) GetExpired(ctx context.Context, m string, k data.Key) (data.Record, error) {
	r, e := s.store(m, k)
	if e != nil {
		return data.Record{}, e
	}
	if s.observer != nil {
		defer s.observeKey(m, k).finish()
	}
	return r.GetExpired(ctx, m, k)
}
func (s *Snapshot) Put(ctx context.Context, m string, k data.Key, v data.Value, rev data.Revision, a, b int) (data.Record, error) {
	r, e := s.store(m, k)
	if e != nil {
		return data.Record{}, e
	}
	if s.observer != nil {
		defer s.observeKey(m, k).finish()
	}
	return r.Put(ctx, m, k, v, rev, a, b)
}
func (s *Snapshot) Delete(ctx context.Context, m string, k data.Key, rev data.Revision) error {
	r, e := s.store(m, k)
	if e != nil {
		return e
	}
	if s.observer != nil {
		defer s.observeKey(m, k).finish()
	}
	return r.Delete(ctx, m, k, rev)
}
func (s *Snapshot) Batch(ctx context.Context, m string, ops []data.Mutation, maxOps, maxBytes, payload, index int) error {
	if len(ops) == 0 {
		return data.ErrInvalid
	}
	var first uint32
	for i, op := range ops {
		id, err := s.resolve(m, op.Key)
		if err != nil || i > 0 && first != id {
			return data.ErrInvalid
		}
		first = id
	}
	if s.observer != nil {
		defer s.observe(s.owners[first], first, true).finish()
	}
	return s.stores[s.owners[first]].Batch(ctx, m, ops, maxOps, maxBytes, payload, index)
}

func (s *Snapshot) sources(t, id string) ([]string, error) {
	// Internal scopes always name one partition, even for hash placement.
	// Ordinary hash lists can use the precomputed set of all owners.
	if t != topology.InternalScope && (s.policy.Strategy == topology.Hash || len(s.all) == 1) {
		return s.all, nil
	}
	parts, err := topology.ScopePartitions(s.policy, t, id)
	if err != nil {
		return nil, err
	}
	if len(parts) == 1 {
		return []string{s.owners[parts[0]]}, nil
	}
	var result []string
	used := map[string]bool{}
	for _, part := range parts {
		name := s.owners[part]
		if !used[name] {
			used[name] = true
			result = append(result, name)
		}
	}
	return result, nil
}

func (s *Snapshot) List(ctx context.Context, m, ns, t, id, after string, selectors []data.ContainmentSelector, limit int) ([]data.Key, []data.Record, string, error) {
	return s.page(ctx, m, ns, t, id, after, selectors, limit, false)
}
func (s *Snapshot) ListExpired(ctx context.Context, m, ns, t, id, after string, limit int) ([]data.Key, []data.Record, string, error) {
	return s.page(ctx, m, ns, t, id, after, nil, limit, true)
}

type row struct {
	k data.Key
	v data.Record
}

// Keep only the first limit rows across sorted owners. Validate the entire
// incoming page even when none of its rows would make the final result.
type pageMerge struct {
	best, scratch []row
	more          bool
}

func (m *pageMerge) add(s *Snapshot, owner, scope, id, after string, limit int, keys []data.Key, records []data.Record, next string) error {
	if len(keys) != len(records) || len(keys) > limit || next != "" && (len(keys) != limit || next != keys[len(keys)-1].RecordKey) {
		return ErrPlacement
	}
	prev := after
	for _, k := range keys {
		part, e := s.resolve(s.module, k)
		if e != nil || s.owners[part] != owner || k.ScopeType != scope || k.ScopeID != id || k.RecordKey <= prev {
			return ErrPlacement
		}
		prev = k.RecordKey
	}
	m.more = m.more || next != "" || len(m.best)+len(keys) > limit
	if len(keys) == 0 {
		return nil
	}
	size := min(limit, len(m.best)+len(keys))
	if cap(m.scratch) < size {
		m.scratch = make([]row, size)
	} else {
		m.scratch = m.scratch[:size]
	}
	i, j := 0, 0
	for n := range m.scratch {
		if j == len(keys) || i < len(m.best) && m.best[i].k.RecordKey < keys[j].RecordKey {
			m.scratch[n] = m.best[i]
			i++
		} else {
			m.scratch[n] = row{keys[j], records[j]}
			j++
		}
	}
	clear(m.best)
	m.best, m.scratch = m.scratch, m.best[:0]
	return nil
}

func (s *Snapshot) page(ctx context.Context, m, ns, t, id, after string, selectors []data.ContainmentSelector, limit int, expired bool) ([]data.Key, []data.Record, string, error) {
	if ctx == nil || m != s.module || ns != s.namespace || limit <= 0 {
		return nil, nil, "", data.ErrInvalid
	}
	owners, err := s.sources(t, id)
	if err != nil {
		return nil, nil, "", err
	}
	var observedPartitions map[string]partitionAttribution
	if s.observer != nil {
		if s.policy.Strategy == topology.Hash && t != topology.InternalScope {
			observedPartitions = s.hashAttribution
		} else {
			parts, err := topology.ScopePartitions(s.policy, t, id)
			if err != nil {
				return nil, nil, "", err
			}
			observedPartitions = make(map[string]partitionAttribution)
			for _, part := range parts {
				addAttribution(observedPartitions, s.owners[part], part)
			}
		}
	}
	var merged pageMerge
	for _, owner := range owners {
		if err := ctx.Err(); err != nil {
			return nil, nil, "", err
		}
		r := s.stores[owner]
		var keys []data.Key
		var records []data.Record
		var next string
		var err error
		var finished attemptTimer
		if s.observer != nil {
			attribution := observedPartitions[owner]
			finished = s.observe(owner, attribution.partition, attribution.known)
		}
		if expired {
			keys, records, next, err = r.ListExpired(ctx, m, ns, t, id, after, limit)
		} else {
			keys, records, next, err = r.List(ctx, m, ns, t, id, after, selectors, limit)
		}
		finished.finish()
		if err != nil {
			return nil, nil, "", err
		}
		if err := merged.add(s, owner, t, id, after, limit, keys, records, next); err != nil {
			return nil, nil, "", err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, "", err
	}
	best := merged.best
	keys := make([]data.Key, len(best))
	records := make([]data.Record, len(best))
	for i, x := range best {
		keys[i] = x.k
		records[i] = x.v
	}
	next := ""
	if merged.more {
		next = keys[len(keys)-1].RecordKey
	}
	return keys, records, next, nil
}

var _ data.Repository = (*Snapshot)(nil)
