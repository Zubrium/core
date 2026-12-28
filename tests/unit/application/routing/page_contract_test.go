//go:build core_test_sources

package routing

import (
	"context"
	"errors"
	"fmt"
	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
	"slices"
	"testing"
)

type pagedOwner struct {
	data.Repository
	keys   []data.Key
	err    error
	broken bool
}

func (p *pagedOwner) List(_ context.Context, _, _, _, _, after string, _ []data.ContainmentSelector, limit int) ([]data.Key, []data.Record, string, error) {
	if p.err != nil {
		return nil, nil, "", p.err
	}
	var keys []data.Key
	next := ""
	for _, k := range p.keys {
		if k.RecordKey <= after {
			continue
		}
		if len(keys) == limit {
			next = keys[limit-1].RecordKey
			break
		}
		keys = append(keys, k)
	}
	if p.broken {
		next = "invalid"
	}
	return keys, make([]data.Record, len(keys)), next, nil
}

func TestFourOwnerPageContract(t *testing.T) {
	policy := topology.Placement{Strategy: topology.Hash, Partitions: 4}
	names := []string{"one", "two", "three", "four"}
	repos := map[string]data.Repository{}
	for _, name := range names {
		repos[name] = &pagedOwner{}
	}
	var want []data.Key
	for i := 0; i < 100; i++ {
		k := data.Key{Namespace: "records", ScopeType: "global", ScopeID: "a", RecordKey: fmt.Sprintf("%03d", i)}
		want = append(want, k)
		part, err := Partition(policy, k)
		if err != nil {
			t.Fatal(err)
		}
		o := repos[names[part]].(*pagedOwner)
		o.keys = append(o.keys, k)
	}
	s, e := NewSnapshot("m", "records", 1, policy, names, repos)
	if e != nil {
		t.Fatal(e)
	}
	ctx := t.Context()
	list := func(after string) ([]data.Key, []data.Record, string, error) {
		return s.List(ctx, "m", "records", "global", "a", after, nil, 7)
	}
	diag := func() (data.PartialPage, error) { return s.ListPartial(ctx, "m", "records", "global", "a", nil, 7) }
	owner := repos["three"].(*pagedOwner)
	owner.err = errors.New("offline")
	if k, v, n, e := list(""); e == nil || k != nil || v != nil || n != "" {
		t.Fatalf("incomplete page leaked %v %q %v", k, n, e)
	}
	var available []data.Key
	for _, k := range want {
		p, _ := Partition(policy, k)
		if p != 2 {
			available = append(available, k)
		}
	}
	if r, e := diag(); e != nil || r.Complete || !r.Truncated || !slices.Equal(r.MissingPartitions, []uint32{2}) || !slices.Equal(r.Keys, available[:7]) {
		t.Fatalf("partial %v %v", r, e)
	}
	owner.err = topology.ErrInvalidMap
	if _, e := diag(); !errors.Is(e, topology.ErrInvalidMap) {
		t.Errorf("invalid map masked: %v", e)
	}
	owner.err = nil
	owner.broken = true
	if _, e := diag(); !errors.Is(e, ErrPlacement) {
		t.Errorf("malformed cursor accepted: %v", e)
	}
	owner.broken = false
	var got []data.Key
	cursor := ""
	for len(got) <= len(want) {
		k, _, next, e := list(cursor)
		if e != nil {
			t.Fatal(e)
		}
		got = append(got, k...)
		if next == "" {
			break
		}
		if next <= cursor {
			t.Fatal("cursor did not advance")
		}
		cursor = next
		if len(got) == 7 {
			repos["five"] = owner
			names[2] = "five"
			s, e = NewSnapshot("m", "records", 2, policy, names, repos)
			if e != nil {
				t.Fatal(e)
			}
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("lost or duplicated records: %v", got)
	}
}
