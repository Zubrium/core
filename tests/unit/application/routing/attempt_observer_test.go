//go:build core_test_sources

package routing

import (
	"context"
	"errors"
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
	if !probe.attempts[0].PartitionKnown || probe.attempts[0].Shard != "one" || probe.attempts[0].Generation != 7 || probe.attempts[1].PartitionKnown {
		t.Fatal(probe.attempts)
	}
}
