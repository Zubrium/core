package routing

import (
	"context"
	"errors"
	"sort"

	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
)

// ListPartial returns diagnostic data from available owners. A stale map is
// never treated as an ordinary outage because ownership must be refreshed.
func (s *Snapshot) ListPartial(ctx context.Context, module, ns, scope, id string, selectors []data.ContainmentSelector, limit int) (data.PartialPage, error) {
	if ctx == nil || module != s.module || ns != s.namespace || limit < 1 || limit > 1000 {
		return data.PartialPage{}, data.ErrInvalid
	}
	parts, err := topology.ScopePartitions(s.policy, scope, id)
	if err != nil {
		return data.PartialPage{}, err
	}
	relevant := map[string][]uint32{}
	for _, p := range parts {
		relevant[s.owners[p]] = append(relevant[s.owners[p]], p)
	}
	result := data.PartialPage{Complete: true}
	var merged pageMerge
	for owner, owned := range relevant {
		finished := s.observePartitions(owner, owned)
		keys, records, next, e := s.stores[owner].List(ctx, module, ns, scope, id, "", selectors, limit)
		finished.finish()
		if e != nil {
			if ctx.Err() != nil {
				return data.PartialPage{}, ctx.Err()
			}
			if errors.Is(e, topology.ErrStaleMap) || errors.Is(e, data.ErrInvalid) ||
				errors.Is(e, topology.ErrInvalidMap) || errors.Is(e, topology.ErrMissingMap) || errors.Is(e, ErrPlacement) || errors.Is(e, topology.ErrPlacementProof) {
				return data.PartialPage{}, e
			}
			result.Complete = false
			result.MissingPartitions = append(result.MissingPartitions, owned...)
			continue
		}
		if err := merged.add(s, owner, scope, id, "", limit, keys, records, next); err != nil {
			return data.PartialPage{}, err
		}
	}
	if err = ctx.Err(); err != nil {
		return data.PartialPage{}, err
	}
	result.Truncated = merged.more
	sort.Slice(result.MissingPartitions, func(i, j int) bool { return result.MissingPartitions[i] < result.MissingPartitions[j] })
	for _, r := range merged.best {
		result.Keys = append(result.Keys, r.k)
		result.Records = append(result.Records, r.v)
	}
	return result, nil
}

func (r liveRepository) ListPartial(ctx context.Context, m, ns, t, id string, selectors []data.ContainmentSelector, limit int) (data.PartialPage, error) {
	return withPlacement(ctx, r, func(s *Snapshot) (data.PartialPage, error) { return s.ListPartial(ctx, m, ns, t, id, selectors, limit) })
}

var _ data.PartialRepository = (*Snapshot)(nil)
var _ data.PartialRepository = liveRepository{}
