//go:build core_test_sources

package routing

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
)

type stalledCatalog struct {
	topology.Catalog
	entered, resume chan struct{}
	next            topology.Map
}

func (c *stalledCatalog) Load(ctx context.Context, _, _ string) (topology.Map, error) {
	close(c.entered)
	select {
	case <-ctx.Done():
		return topology.Map{}, ctx.Err()
	case <-c.resume:
		return c.next, nil
	}
}

type testBinding struct{}

func (testBinding) BindPhysicalPlacement(context.Context, string, string, int64, topology.Placement, []string, bool) (data.Repository, error) {
	return &listProbe{}, nil
}

func TestDirectoryIndependentProgress(t *testing.T) {
	p := topology.Placement{Strategy: topology.Hash, Partitions: 2}
	stalled, healthy := location{"m", "slow"}, location{"m", "healthy"}
	cat := &stalledCatalog{entered: make(chan struct{}), resume: make(chan struct{}), next: topology.Map{Generation: 2, Policy: p, Owners: []string{"two", "one"}}}
	d := &Directory{routes: map[location]*Snapshot{}, catalog: cat, stores: map[string]PhysicalStore{"one": testBinding{}, "two": testBinding{}}}
	for _, k := range []location{stalled, healthy} {
		s, err := NewSnapshot(k.module, k.namespace, 1, p, []string{"one", "one"}, map[string]data.Repository{"one": &listProbe{}})
		if err != nil {
			t.Fatal(err)
		}
		d.routes[k] = s
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- d.refresh(ctx, stalled) }()
	select {
	case <-cat.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	done := make(chan error, 1)
	go func() {
		r, e := d.Lookup("m", "healthy", p)
		if e == nil {
			_, _, _, e = r.List(ctx, "m", "healthy", "global", "id", "", nil, 2)
		}
		if e == nil {
			e = d.RemoveStore("two")
		}
		done <- e
	}()
	select {
	case e := <-done:
		if e != nil {
			t.Fatal(e)
		}
	case <-time.After(time.Second):
		t.Fatal("unrelated read or removal blocked by catalog I/O")
	}
	close(cat.resume)
	if e := <-result; !errors.Is(e, ErrPlacement) {
		t.Fatalf("removed store published: %v", e)
	}
	if d.snapshot(stalled).generation != 1 {
		t.Fatal("unverified mapping became visible")
	}
}

type counterMapCatalog struct {
	topology.Catalog
	current topology.Map
}

func (c *counterMapCatalog) Load(context.Context, string, string) (topology.Map, error) {
	return c.current, nil
}

func TestPlacementGenerationRefreshAndContradiction(t *testing.T) {
	p := topology.Placement{Strategy: topology.Hash, Partitions: 2}
	c := &counterMapCatalog{current: topology.Map{Generation: 1, Policy: p, Owners: []string{"one", "one"}}}
	d, err := OpenDirectory(t.Context(), c, []topology.Assignment{{ModuleID: "m", Namespace: "counts", Policy: p}}, map[string]PhysicalStore{"one": testBinding{}, "two": testBinding{}})
	if err != nil {
		t.Fatal(err)
	}
	repo, err := d.Lookup("m", "counts", p)
	if err != nil {
		t.Fatal(err)
	}
	c.current.Generation = 2
	c.current.Owners = []string{"two", "one"}
	for i := 0; i < 2; i++ {
		if n, e := repo.PlacementGeneration(t.Context()); e != nil || n != 2 {
			t.Fatalf("generation=%d err=%v", n, e)
		}
	}
	c.current.Owners = []string{"one", "one"}
	if _, e := repo.PlacementGeneration(t.Context()); !errors.Is(e, topology.ErrStaleMap) {
		t.Fatal(e)
	}
	if err = d.RefreshAll(t.Context()); !errors.Is(err, ErrPlacement) {
		t.Fatal(err)
	}
	if d.snapshot(location{"m", "counts"}).owners[0] != "two" {
		t.Fatal("contradictory mapping published")
	}
}
