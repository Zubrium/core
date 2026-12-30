//go:build core_test_sources

package routing

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
)

type attemptProbe struct{ attempts []Attempt }

func (p *attemptProbe) ObserveAttempt(a Attempt) { p.attempts = append(p.attempts, a) }

type failingAttemptStore struct{ data.Repository }

func (f failingAttemptStore) Get(context.Context, string, data.Key) (data.Record, error) {
	return data.Record{}, errors.New("unavailable")
}

type benchmarkAttemptObserver struct{ count atomic.Uint64 }

func (o *benchmarkAttemptObserver) ObserveAttempt(Attempt) { o.count.Add(1) }

type benchmarkAttemptStore struct{ data.Repository }

func (benchmarkAttemptStore) Get(context.Context, string, data.Key) (data.Record, error) {
	return data.Record{}, nil
}

func BenchmarkSnapshotAttemptObservation(b *testing.B) {
	key := data.Key{Namespace: "n", ScopeType: "global", ScopeID: "global", RecordKey: "key"}
	for _, enabled := range []bool{false, true} {
		name := "disabled"
		if enabled {
			name = "enabled"
		}
		b.Run(name, func(b *testing.B) {
			s, err := NewSnapshot("m", "n", 1, topology.Placement{Strategy: topology.Single, Partitions: 1}, []string{"one"}, map[string]data.Repository{"one": benchmarkAttemptStore{}})
			if err != nil {
				b.Fatal(err)
			}
			if enabled {
				s.observer = &benchmarkAttemptObserver{}
			}
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if _, err := s.Get(context.Background(), "m", key); err != nil {
						b.Error(err)
					}
				}
			})
		})
	}
}
func (f failingAttemptStore) List(context.Context, string, string, string, string, string, []data.ContainmentSelector, int) ([]data.Key, []data.Record, string, error) {
	return nil, nil, "", nil
}

func TestSnapshotObservesPhysicalAttemptsWithoutKeys(t *testing.T) {
	p := topology.Placement{Strategy: topology.Single, Partitions: 1}
	s, err := NewSnapshot("m", "n", 7, p, []string{"one"}, map[string]data.Repository{"one": failingAttemptStore{}})
	if err != nil {
		t.Fatal(err)
	}
	probe := &attemptProbe{}
	s.observer = probe
	key := data.Key{Namespace: "n", ScopeType: "global", ScopeID: "private", RecordKey: "secret"}
	_, _ = s.Get(t.Context(), "m", key)
	_, _ = s.Get(t.Context(), "wrong", key)
	_, _, _, err = s.List(t.Context(), "m", "n", "global", "private", "", nil, 1)
	if err != nil || len(probe.attempts) != 2 {
		t.Fatalf("attempts=%v err=%v", probe.attempts, err)
	}
	if !probe.attempts[0].PartitionKnown || probe.attempts[0].Shard != "one" || probe.attempts[0].Generation != 7 || !probe.attempts[1].PartitionKnown {
		t.Fatal(probe.attempts)
	}
}

func TestSnapshotAttributesListsOnlyToUniqueOwnerPartition(t *testing.T) {
	cases := []struct {
		name      string
		policy    topology.Placement
		owners    []string
		scope, id string
		known     map[string]int // -1 means the owner may serve several partitions.
	}{
		{"affinity", topology.Placement{Strategy: topology.Affinity, Partitions: 2}, []string{"a", "b"}, "global", "private", nil},
		{"internal", topology.Placement{Strategy: topology.Hash, Partitions: 2}, []string{"a", "b"}, topology.InternalScope, "1", map[string]int{"b": 1}},
		{"hash-distinct", topology.Placement{Strategy: topology.Hash, Partitions: 2}, []string{"a", "b"}, "global", "private", map[string]int{"a": 0, "b": 1}},
		{"hash-shared", topology.Placement{Strategy: topology.Hash, Partitions: 2}, []string{"a", "a"}, "global", "private", map[string]int{"a": -1}},
		{"striped-shared", topology.Placement{Strategy: topology.Striped, Partitions: 2, Stripes: 2}, []string{"a", "a"}, "global", "private", map[string]int{"a": -1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			expected := tc.known
			if expected == nil {
				parts, err := topology.ScopePartitions(tc.policy, tc.scope, tc.id)
				if err != nil {
					t.Fatal(err)
				}
				expected = map[string]int{tc.owners[parts[0]]: int(parts[0])}
			}
			stores := make(map[string]data.Repository)
			for _, owner := range tc.owners {
				stores[owner] = &listProbe{}
			}
			s, err := NewSnapshot("m", "n", 7, tc.policy, tc.owners, stores)
			if err != nil {
				t.Fatal(err)
			}
			for _, operation := range []string{"list", "expired", "partial"} {
				t.Run(operation, func(t *testing.T) {
					probe := &attemptProbe{}
					s.observer = probe
					var err error
					switch operation {
					case "list":
						_, _, _, err = s.List(t.Context(), "m", "n", tc.scope, tc.id, "", nil, 1)
					case "expired":
						_, _, _, err = s.ListExpired(t.Context(), "m", "n", tc.scope, tc.id, "", 1)
					case "partial":
						_, err = s.ListPartial(t.Context(), "m", "n", tc.scope, tc.id, nil, 1)
					}
					if err != nil || len(probe.attempts) != len(expected) {
						t.Fatalf("attempts=%v err=%v", probe.attempts, err)
					}
					seen := make(map[string]bool)
					for _, attempt := range probe.attempts {
						part, ok := expected[attempt.Shard]
						if !ok || seen[attempt.Shard] || attempt.PartitionKnown != (part >= 0) || part >= 0 && attempt.Partition != uint32(part) {
							t.Fatalf("attempt=%+v expected=%v", attempt, expected)
						}
						seen[attempt.Shard] = true
					}
				})
			}
		})
	}
}
