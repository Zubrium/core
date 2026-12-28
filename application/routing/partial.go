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
	var rows []row
	for owner, owned := range relevant {
		keys, records, next, e := s.stores[owner].List(ctx, module, ns, scope, id, "", selectors, limit)
		if e != nil {
			if ctx.Err() != nil {
				return data.PartialPage{}, ctx.Err()
			}
			if errors.Is(e, topology.ErrStaleMap) || errors.Is(e, data.ErrInvalid) {
				return data.PartialPage{}, e
			}
			result.Complete = false
			result.MissingPartitions = append(result.MissingPartitions, owned...)
			continue
		}
		if len(keys) != len(records) || len(keys) > limit {
			return data.PartialPage{}, ErrPlacement
		}
		if next != "" {
			result.Truncated = true
		}
		previous := ""
		for i, key := range keys {
			p, e := s.resolve(module, key)
			if e != nil || s.owners[p] != owner || key.ScopeType != scope || key.ScopeID != id || key.RecordKey <= previous {
				return data.PartialPage{}, ErrPlacement
			}
			previous = key.RecordKey
			rows = append(rows, row{key, records[i]})
		}
	}
	if err = ctx.Err(); err != nil {
		return data.PartialPage{}, err
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].k.RecordKey < rows[j].k.RecordKey })
	if len(rows) > limit {
		rows = rows[:limit]
		result.Truncated = true
	}
	sort.Slice(result.MissingPartitions, func(i, j int) bool { return result.MissingPartitions[i] < result.MissingPartitions[j] })
	for _, r := range rows {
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
