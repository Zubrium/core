package routing

import (
	"context"
	"errors"
	"sort"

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
}

func NewSnapshot(module, namespace string, generation uint64, p topology.Placement, owners []string, stores map[string]data.Repository) (*Snapshot, error) {
	if module == "" || namespace == "" || generation == 0 || !p.Valid() || uint64(len(owners)) != uint64(p.Partitions) {
		return nil, ErrPlacement
	}
	s := &Snapshot{module: module, namespace: namespace, generation: generation, policy: p, owners: append([]string(nil), owners...), stores: make(map[string]data.Repository)}
	for _, id := range s.owners {
		if id == "" || stores[id] == nil {
			return nil, ErrPlacement
		}
		if _, ok := s.stores[id]; !ok {
			s.all = append(s.all, id)
			s.stores[id] = stores[id]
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
	return r.Get(ctx, m, k)
}
func (s *Snapshot) GetWithPolicy(ctx context.Context, m string, k data.Key, policy data.ReadPolicy) (data.Record, error) {
	r, err := s.store(m, k)
	if err != nil {
		return data.Record{}, err
	}
	if cr, ok := r.(data.ConsistentRepository); ok {
		return cr.GetWithPolicy(ctx, m, k, policy)
	}
	if policy.Mode == data.ReadStrong && policy.Valid() {
		return r.Get(ctx, m, k)
	}
	return data.Record{}, data.ErrInvalid
}
func (s *Snapshot) GetExpired(ctx context.Context, m string, k data.Key) (data.Record, error) {
	r, e := s.store(m, k)
	if e != nil {
		return data.Record{}, e
	}
	return r.GetExpired(ctx, m, k)
}
func (s *Snapshot) Put(ctx context.Context, m string, k data.Key, v data.Value, rev data.Revision, a, b int) (data.Record, error) {
	r, e := s.store(m, k)
	if e != nil {
		return data.Record{}, e
	}
	return r.Put(ctx, m, k, v, rev, a, b)
}
func (s *Snapshot) Delete(ctx context.Context, m string, k data.Key, rev data.Revision) error {
	r, e := s.store(m, k)
	if e != nil {
		return e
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

func (s *Snapshot) page(ctx context.Context, m, ns, t, id, after string, selectors []data.ContainmentSelector, limit int, expired bool) ([]data.Key, []data.Record, string, error) {
	if m != s.module || ns != s.namespace || limit <= 0 {
		return nil, nil, "", data.ErrInvalid
	}
	owners, err := s.sources(t, id)
	if err != nil {
		return nil, nil, "", err
	}
	var best []row
	more := false
	for _, owner := range owners {
		if err := ctx.Err(); err != nil {
			return nil, nil, "", err
		}
		r := s.stores[owner]
		var keys []data.Key
		var records []data.Record
		var next string
		var err error
		if expired {
			keys, records, next, err = r.ListExpired(ctx, m, ns, t, id, after, limit)
		} else {
			keys, records, next, err = r.List(ctx, m, ns, t, id, after, selectors, limit)
		}
		if err != nil {
			return nil, nil, "", err
		}
		if len(keys) != len(records) || len(keys) > limit || next != "" && (len(keys) != limit || next != keys[len(keys)-1].RecordKey) {
			return nil, nil, "", ErrPlacement
		}
		prev := after
		for i, k := range keys {
			part, e := s.resolve(m, k)
			if e != nil || s.owners[part] != owner || k.ScopeType != t || k.ScopeID != id || k.RecordKey <= prev {
				return nil, nil, "", ErrPlacement
			}
			prev = k.RecordKey
			best = append(best, row{k, records[i]})
		}
		more = more || next != "" || len(best) > limit
		if len(best) > limit {
			sort.Slice(best, func(i, j int) bool { return best[i].k.RecordKey < best[j].k.RecordKey })
			clear(best[limit:])
			best = best[:limit]
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, "", err
	}
	sort.Slice(best, func(i, j int) bool { return best[i].k.RecordKey < best[j].k.RecordKey })
	keys := make([]data.Key, len(best))
	records := make([]data.Record, len(best))
	for i, x := range best {
		keys[i] = x.k
		records[i] = x.v
	}
	next := ""
	if more {
		next = keys[len(keys)-1].RecordKey
	}
	return keys, records, next, nil
}

var _ data.Repository = (*Snapshot)(nil)
