//go:build core_test_sources

package routing

import (
	"context"
	"errors"
	"testing"

	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
)

type refreshCatalog struct {
	topology.Catalog
	calls   []string
	policy  topology.Placement
	failure error
	cancel  context.CancelFunc
}

func (c *refreshCatalog) Load(_ context.Context, _, namespace string) (topology.Map, error) {
	c.calls = append(c.calls, namespace)
	if len(c.calls) == 1 {
		if c.cancel != nil {
			c.cancel()
		}
		return topology.Map{}, c.failure
	}
	return topology.Map{Generation: 2, Policy: c.policy, Owners: []string{"one"}}, nil
}

func refreshDirectory(t *testing.T, c *refreshCatalog) *Directory {
	t.Helper()
	d := &Directory{catalog: c, stores: map[string]PhysicalStore{"one": testBinding{}}, routes: map[location]*Snapshot{}}
	for _, ns := range []string{"first", "second"} {
		s, err := NewSnapshot("module", ns, 1, c.policy, []string{"one"}, map[string]data.Repository{"one": &listProbe{}})
		if err != nil {
			t.Fatal(err)
		}
		d.routes[location{"module", ns}] = s
	}
	return d
}

func TestDirectoryRefreshIsolatesNamespaces(t *testing.T) {
	failure := errors.New("catalog unavailable")
	c := &refreshCatalog{policy: topology.Placement{Strategy: topology.Single, Partitions: 1}, failure: failure}
	d := refreshDirectory(t, c)
	if err := d.RefreshAll(t.Context()); !errors.Is(err, failure) {
		t.Fatalf("expected failure, got %v", err)
	}
	if len(c.calls) != 2 {
		t.Fatalf("visited %v", c.calls)
	}
	if d.snapshot(location{"module", c.calls[0]}).generation != 1 ||
		d.snapshot(location{"module", c.calls[1]}).generation != 2 {
		t.Fatal("failed snapshot changed or independent snapshot did not refresh")
	}
}

func TestDirectoryRefreshStopsOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	failure := errors.New("catalog unavailable")
	c := &refreshCatalog{policy: topology.Placement{Strategy: topology.Single, Partitions: 1}, failure: failure, cancel: cancel}
	d := refreshDirectory(t, c)
	err := d.RefreshAll(ctx)
	if len(c.calls) != 1 || !errors.Is(err, context.Canceled) || !errors.Is(err, failure) {
		t.Fatalf("calls=%v error=%v", c.calls, err)
	}
	for _, s := range d.routes {
		if s.generation != 1 {
			t.Fatal("canceled refresh changed a snapshot")
		}
	}
}
