package routing

import (
	"context"
	"errors"

	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
)

// liveRepository retries only stale-placement failures. Such failures occur
// before a write commits; uncertain commit errors are never retried here.
type liveRepository struct {
	directory *Directory
	key       location
}

func withPlacement[T any](ctx context.Context, r liveRepository, operation func(*Snapshot) (T, error)) (T, error) {
	var zero T
	s := r.directory.snapshot(r.key)
	if s == nil {
		return zero, ErrPlacement
	}
	value, err := operation(s)
	if !errors.Is(err, topology.ErrStaleMap) {
		return value, err
	}
	if err = r.directory.refresh(ctx, r.key); err != nil {
		return zero, err
	}
	s = r.directory.snapshot(r.key)
	if s == nil {
		return zero, ErrPlacement
	}
	return operation(s)
}

func (r liveRepository) Get(ctx context.Context, m string, k data.Key) (data.Record, error) {
	return withPlacement(ctx, r, func(s *Snapshot) (data.Record, error) { return s.Get(ctx, m, k) })
}
func (r liveRepository) GetWithPolicy(ctx context.Context, m string, k data.Key, policy data.ReadPolicy) (data.Record, error) {
	return withPlacement(ctx, r, func(s *Snapshot) (data.Record, error) { return s.GetWithPolicy(ctx, m, k, policy) })
}
func (r liveRepository) GetExpired(ctx context.Context, m string, k data.Key) (data.Record, error) {
	return withPlacement(ctx, r, func(s *Snapshot) (data.Record, error) { return s.GetExpired(ctx, m, k) })
}
func (r liveRepository) Put(ctx context.Context, m string, k data.Key, v data.Value, rev data.Revision, a, b int) (data.Record, error) {
	return withPlacement(ctx, r, func(s *Snapshot) (data.Record, error) { return s.Put(ctx, m, k, v, rev, a, b) })
}
func (r liveRepository) Delete(ctx context.Context, m string, k data.Key, rev data.Revision) error {
	_, err := withPlacement(ctx, r, func(s *Snapshot) (struct{}, error) { return struct{}{}, s.Delete(ctx, m, k, rev) })
	return err
}
func (r liveRepository) Batch(ctx context.Context, m string, ops []data.Mutation, a, b, c, d int) error {
	_, err := withPlacement(ctx, r, func(s *Snapshot) (struct{}, error) { return struct{}{}, s.Batch(ctx, m, ops, a, b, c, d) })
	return err
}

type pageResult struct {
	keys    []data.Key
	records []data.Record
	next    string
}

func (r liveRepository) List(ctx context.Context, m, ns, t, id, after string, selectors []data.ContainmentSelector, limit int) ([]data.Key, []data.Record, string, error) {
	p, err := withPlacement(ctx, r, func(s *Snapshot) (pageResult, error) {
		k, v, n, e := s.List(ctx, m, ns, t, id, after, selectors, limit)
		return pageResult{k, v, n}, e
	})
	return p.keys, p.records, p.next, err
}
func (r liveRepository) ListExpired(ctx context.Context, m, ns, t, id, after string, limit int) ([]data.Key, []data.Record, string, error) {
	p, err := withPlacement(ctx, r, func(s *Snapshot) (pageResult, error) {
		k, v, n, e := s.ListExpired(ctx, m, ns, t, id, after, limit)
		return pageResult{k, v, n}, e
	})
	return p.keys, p.records, p.next, err
}

var _ data.Repository = liveRepository{}
