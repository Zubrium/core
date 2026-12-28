package routing

import (
	"context"
	"errors"
	"sync"

	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
)

type location struct{ module, namespace string }

type Directory struct {
	mu      sync.RWMutex
	routes  map[location]*Snapshot
	catalog topology.Catalog
	stores  map[string]PhysicalStore
}

type PhysicalStore interface {
	BindPhysicalPlacement(context.Context, string, string, int64, topology.Placement, []string, bool) (data.Repository, error)
}

func OpenDirectory(ctx context.Context, catalog topology.Catalog, assignments []topology.Assignment, stores map[string]PhysicalStore) (*Directory, error) {
	if catalog == nil || len(assignments) == 0 {
		return nil, ErrPlacement
	}
	d := &Directory{routes: make(map[location]*Snapshot), catalog: catalog, stores: make(map[string]PhysicalStore, len(stores))}
	for id, store := range stores {
		d.stores[id] = store
	}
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
	d.mu.RLock()
	defer d.mu.RUnlock()
	r := d.routes[location{module, namespace}]
	if r == nil || r.policy != p {
		return nil, ErrPlacement
	}
	return liveRepository{directory: d, key: location{module, namespace}}, nil
}

func (d *Directory) refresh(ctx context.Context, key location) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	old := d.routes[key]
	if old == nil {
		return ErrPlacement
	}
	m, err := d.catalog.Load(ctx, key.module, key.namespace)
	if err != nil {
		return err
	}
	if !m.Valid() || m.Policy != old.policy || uint64(m.Generation) < old.generation {
		return ErrPlacement
	}
	bound := make(map[string]data.Repository, len(d.stores))
	for id, store := range d.stores {
		bound[id], err = store.BindPhysicalPlacement(ctx, key.module, key.namespace, m.Generation, m.Policy, m.Owners, false)
		if err != nil {
			return err
		}
	}
	snapshot, err := NewSnapshot(key.module, key.namespace, uint64(m.Generation), m.Policy, m.Owners, bound)
	if err != nil {
		return err
	}
	d.routes[key] = snapshot
	return nil
}

func (d *Directory) snapshot(key location) *Snapshot {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.routes[key]
}

// AddStore binds a newly verified physical shard to every configured namespace.
// Existing snapshots are retained if any binding fails.
func (d *Directory) AddStore(ctx context.Context, id string, store PhysicalStore) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !topology.ValidShardID(id) || store == nil || d.stores[id] != nil {
		return ErrPlacement
	}
	for key, snapshot := range d.routes {
		if _, err := store.BindPhysicalPlacement(ctx, key.module, key.namespace, int64(snapshot.generation), snapshot.policy, snapshot.owners, false); err != nil {
			return err
		}
	}
	d.stores[id] = store
	return nil
}

// RemoveStore is allowed only after no local snapshot references the shard.
func (d *Directory) RemoveStore(id string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, s := range d.routes {
		for _, owner := range s.owners {
			if owner == id {
				return ErrPlacement
			}
		}
	}
	delete(d.stores, id)
	return nil
}

func (d *Directory) RefreshAll(ctx context.Context) error {
	d.mu.RLock()
	keys := make([]location, 0, len(d.routes))
	for key := range d.routes {
		keys = append(keys, key)
	}
	d.mu.RUnlock()
	for _, key := range keys {
		if err := d.refresh(ctx, key); err != nil {
			return err
		}
	}
	return nil
}
