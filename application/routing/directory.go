package routing

import (
	"context"
	"errors"

	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
)

type location struct{ module, namespace string }

type Directory struct{ routes map[location]*Snapshot }

type PhysicalStore interface {
	BindPhysicalPlacement(context.Context, string, string, int64, topology.Placement, []string, bool) (data.Repository, error)
}

func OpenDirectory(ctx context.Context, catalog topology.Catalog, assignments []topology.Assignment, stores map[string]PhysicalStore) (*Directory, error) {
	if catalog == nil || len(assignments) == 0 {
		return nil, ErrPlacement
	}
	d := &Directory{routes: make(map[location]*Snapshot)}
	for _, a := range assignments {
		key := location{a.ModuleID, a.Namespace}
		if a.ModuleID == "" || a.Namespace == "" || !a.Policy.Valid() || !a.Initialize && len(a.InitialOwners) > 0 {
			return nil, ErrPlacement
		}
		if _, exists := d.routes[key]; exists {
			return nil, ErrPlacement
		}
		d.routes[key] = nil
		if a.Initialize {
			if len(a.InitialOwners) != int(a.Policy.Partitions) {
				return nil, ErrPlacement
			}
			for _, owner := range a.InitialOwners {
				if stores[owner] == nil {
					return nil, ErrPlacement
				}
			}
		}
	}
	for _, a := range assignments {
		created := false
		m, err := catalog.Load(ctx, a.ModuleID, a.Namespace)
		if errors.Is(err, topology.ErrMissingMap) && a.Initialize {
			err = catalog.Create(ctx, a.ModuleID, a.Namespace, topology.Map{Generation: 1, Policy: a.Policy, Owners: a.InitialOwners})
			created = err == nil
			if err != nil && !errors.Is(err, topology.ErrStaleMap) {
				return nil, err
			}
			m, err = catalog.Load(ctx, a.ModuleID, a.Namespace)
		}
		if err != nil {
			return nil, err
		}
		if !m.Valid() || m.Policy != a.Policy {
			return nil, ErrPlacement
		}
		bound := make(map[string]data.Repository, len(stores))
		for id, store := range stores {
			if store == nil {
				return nil, ErrPlacement
			}
			bound[id], err = store.BindPhysicalPlacement(ctx, a.ModuleID, a.Namespace, m.Generation, m.Policy, m.Owners, created)
			if err != nil {
				return nil, err
			}
		}
		snapshot, err := NewSnapshot(a.ModuleID, a.Namespace, uint64(m.Generation), m.Policy, m.Owners, bound)
		if err != nil {
			return nil, err
		}
		d.routes[location{a.ModuleID, a.Namespace}] = snapshot
	}
	return d, nil
}

func (d *Directory) Lookup(module, namespace string, p topology.Placement) (data.Repository, error) {
	r := d.routes[location{module, namespace}]
	if r == nil || r.policy != p {
		return nil, ErrPlacement
	}
	return r, nil
}
