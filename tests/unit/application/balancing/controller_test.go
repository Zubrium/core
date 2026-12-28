//go:build core_test_sources

package balancing

import (
	"context"
	"errors"
	"testing"

	"github.com/Zubrium/core/v3/domain/topology"
)

type measurementStub struct {
	snapshot Snapshot
	err      error
}

func (s measurementStub) Snapshot(context.Context, string, string) (Snapshot, error) {
	return s.snapshot, s.err
}

type catalogStub struct {
	placement topology.Map
	err       error
}

func (s catalogStub) Load(context.Context, string, string) (topology.Map, error) {
	return s.placement, s.err
}
func (s catalogStub) Create(context.Context, string, string, topology.Map) error { return nil }
func (s catalogStub) Move(context.Context, string, string, int64, uint32, string, string) error {
	return nil
}

type submitStub struct {
	moves []topology.Migration
	err   error
}

func (s *submitStub) SubmitMigration(_ context.Context, m topology.Migration) error {
	s.moves = append(s.moves, m)
	return s.err
}

func TestControllerRevalidatesPlacementAndProducesStableIdentity(t *testing.T) {
	now, policy, shards, samples, parts := fixturePlan()
	scope := Scope{Module: "engine", Namespace: "content", Policy: policy}
	measurements := measurementStub{snapshot: Snapshot{Shards: shards, Samples: samples, Partitions: parts}}
	placement := topology.Map{Generation: 2, Policy: topology.Placement{Strategy: topology.Hash, Partitions: 2}, Owners: []string{"a", "a"}}
	submit := &submitStub{}
	controller := Controller{Measurements: measurements, Catalog: catalogStub{placement: placement}, Submitter: submit}
	first, err := controller.Tick(context.Background(), now, scope)
	if err != nil || first == nil || first.Source != "a" || first.Target != "b" || first.Module != "engine" {
		t.Fatalf("first=%+v err=%v", first, err)
	}
	second, err := controller.Tick(context.Background(), now, scope)
	if err != nil || second == nil || *first != *second || len(submit.moves) != 2 {
		t.Fatalf("replay=%+v err=%v", second, err)
	}
	placement.Generation++
	controller.Catalog = catalogStub{placement: placement}
	if _, err = controller.Tick(context.Background(), now, scope); !errors.Is(err, topology.ErrStaleMap) || len(submit.moves) != 2 {
		t.Fatalf("stale=%v", err)
	}
	placement.Generation--
	placement.Owners[1] = "b"
	controller.Catalog = catalogStub{placement: placement}
	if _, err = controller.Tick(context.Background(), now, scope); !errors.Is(err, topology.ErrStaleMap) {
		t.Fatalf("owner=%v", err)
	}
}

func TestControllerRejectsForeignScopeAndPropagatesFailures(t *testing.T) {
	now, policy, shards, samples, parts := fixturePlan()
	scope := Scope{Module: "engine", Namespace: "other", Policy: policy}
	failure := errors.New("offline")
	submit := &submitStub{}
	c := Controller{Measurements: measurementStub{snapshot: Snapshot{Shards: shards, Samples: samples, Partitions: parts}}, Catalog: catalogStub{}, Submitter: submit}
	if _, err := c.Tick(context.Background(), now, scope); !errors.Is(err, ErrMeasurements) || len(submit.moves) != 0 {
		t.Fatal(err)
	}
	c.Measurements = measurementStub{err: failure}
	if _, err := c.Tick(context.Background(), now, scope); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Tick(ctx, now, scope); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
