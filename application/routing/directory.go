package routing

import (
	"context"
	"errors"

	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
)

type location struct{ module, namespace string }

type Directory struct{ routes map[location]*Snapshot }

func OpenDirectory(ctx context.Context, catalog topology.Catalog, assignments []topology.Assignment, stores map[string]data.Repository) (*Directory, error) {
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
			if _, err := NewSnapshot(a.ModuleID, a.Namespace, 1, a.Policy, a.InitialOwners, stores); err != nil {
				return nil, err
			}
		}
	}
	for _, a := range assignments {
		m, err := catalog.Load(ctx, a.ModuleID, a.Namespace)
		if errors.Is(err, topology.ErrMissingMap) && a.Initialize {
			err = catalog.Create(ctx, a.ModuleID, a.Namespace, topology.Map{Generation: 1, Policy: a.Policy, Owners: a.InitialOwners})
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
			if binder, ok := store.(interface {
				BindPlacement(string, string, int64) data.Repository
			}); ok {
				bound[id] = binder.BindPlacement(a.ModuleID, a.Namespace, m.Generation)
			} else {
				bound[id] = store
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
