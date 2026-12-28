//go:build core_test_sources

package routing

import (
	"context"
	"errors"
	"testing"

	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
)

type listProbe struct {
	data.Repository
	keys  []data.Key
	calls int
	err   error
}

func (p *listProbe) ListExpired(context.Context, string, string, string, string, string, int) ([]data.Key, []data.Record, string, error) {
	return p.page()
}

func (p *listProbe) List(context.Context, string, string, string, string, string, []data.ContainmentSelector, int) ([]data.Key, []data.Record, string, error) {
	return p.page()
}

func (p *listProbe) page() ([]data.Key, []data.Record, string, error) {
	p.calls++
	return p.keys, make([]data.Record, len(p.keys)), "", p.err
}

func TestSnapshotValidation(t *testing.T) {
	stores := map[string]data.Repository{"one": &listProbe{}}
	policy := topology.Placement{Strategy: topology.Hash, Partitions: 2}
	for _, owners := range [][]string{nil, {"one"}, {"one", "missing"}, {"", "one"}} {
		if _, err := NewSnapshot("m", "n", 1, policy, owners, stores); !errors.Is(err, ErrPlacement) {
			t.Fatalf("invalid owners %v", owners)
		}
	}
	owners := []string{"one", "one"}
	if _, err := NewSnapshot("m", "n", 0, policy, owners, stores); !errors.Is(err, ErrPlacement) {
		t.Fatal("zero generation")
	}
	s, err := NewSnapshot("m", "n", 1, policy, owners, stores)
	if err != nil {
		t.Fatal(err)
	}
	k := data.Key{Namespace: "n", ScopeType: "global", ScopeID: "one", RecordKey: "a"}
	if _, err = s.Get(t.Context(), "other", k); !errors.Is(err, data.ErrInvalid) {
		t.Fatal(err)
	}
	k2 := k
	k2.RecordKey = "d"
	a, _ := Partition(policy, k)
	b, _ := Partition(policy, k2)
	if a == b {
		t.Fatal("expected different partitions")
	}
	if err = s.Batch(t.Context(), "m", []data.Mutation{{Key: k}, {Key: k2}}, 2, 512, 256, 256); !errors.Is(err, data.ErrInvalid) {
		t.Fatal(err)
	}
}

func TestSnapshotExpiredScopeIsolation(t *testing.T) {
	p := topology.Placement{Strategy: topology.Affinity, Partitions: 2}
	k := data.Key{Namespace: "n", ScopeType: "global", ScopeID: "one", RecordKey: "a"}
	left, right := &listProbe{keys: []data.Key{k}}, &listProbe{}
	s, err := NewSnapshot("m", "n", 1, p, []string{"left", "right"}, map[string]data.Repository{"left": left, "right": right})
	if err != nil {
		t.Fatal(err)
	}
	list := func(ctx context.Context) error {
		keys, _, next, e := s.ListExpired(ctx, "m", "n", "global", "one", "", 2)
		if e != nil && (keys != nil || next != "") {
			t.Fatal("partial result")
		}
		return e
	}
	if err = list(t.Context()); err != nil || left.calls != 1 || right.calls != 0 {
		t.Fatalf("%v %d %d", err, left.calls, right.calls)
	}
	left.keys = []data.Key{k, k}
	if err = list(t.Context()); !errors.Is(err, ErrPlacement) {
		t.Fatal(err)
	}
	left.keys[0].ScopeID = "other"
	if err = list(t.Context()); !errors.Is(err, ErrPlacement) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err = list(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestSnapshotInternalListsUseOnlyThePartitionOwner(t *testing.T) {
	owners := []string{"a", "b", "c", "d"}
	for _, policy := range []topology.Placement{
		{Strategy: topology.Affinity, Partitions: 4},
		{Strategy: topology.Striped, Partitions: 4, Stripes: 2},
		{Strategy: topology.Hash, Partitions: 4},
	} {
		for partition, id := range []string{"0", "1", "2", "3"} {
			t.Run(string(policy.Strategy)+"/"+id, func(t *testing.T) {
				key := data.Key{Namespace: "n", ScopeType: topology.InternalScope, ScopeID: id, RecordKey: "event:head:test"}
				stores := make(map[string]data.Repository)
				for _, owner := range owners {
					stores[owner] = &listProbe{err: errors.New("unrelated shard down")}
				}
				stores[owners[partition]] = &listProbe{keys: []data.Key{key}}
				s, err := NewSnapshot("m", "n", 1, policy, owners, stores)
				if err != nil {
					t.Fatal(err)
				}
				keys, _, _, err := s.List(t.Context(), "m", "n", topology.InternalScope, id, "", nil, 1)
				if err != nil || len(keys) != 1 || keys[0] != key {
					t.Errorf("List got %v, %v", keys, err)
				}
				keys, _, _, err = s.ListExpired(t.Context(), "m", "n", topology.InternalScope, id, "", 1)
				if err != nil || len(keys) != 1 || keys[0] != key {
					t.Errorf("ListExpired got %v, %v", keys, err)
				}
			})
		}
	}
}

func TestSnapshotInternalListsRejectInvalidPartitionBeforeIO(t *testing.T) {
	probe := &listProbe{}
	s, err := NewSnapshot("m", "n", 1, topology.Placement{Strategy: topology.Hash, Partitions: 2},
		[]string{"one", "one"}, map[string]data.Repository{"one": probe})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"", "00", "-1", "2"} {
		if _, _, _, err := s.List(t.Context(), "m", "n", topology.InternalScope, id, "", nil, 1); !errors.Is(err, data.ErrInvalid) {
			t.Errorf("partition %q got %v", id, err)
		}
	}
	if probe.calls != 0 {
		t.Fatalf("read invalid partition %d times", probe.calls)
	}
}
