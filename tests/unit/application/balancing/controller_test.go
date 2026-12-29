//go:build core_test_sources

package balancing

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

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

func (s *submitStub) SubmitMigration(_ context.Context, m topology.Migration, _ []string) error {
	s.moves = append(s.moves, m)
	return s.err
}

func TestControllerRevalidatesPlacementAndProducesStableIdentity(t *testing.T) {
	now, policy, shards, samples, parts := fixturePlan()
	scope := Scope{Module: "engine", Namespace: "content", Policy: policy}
	measurements := measurementStub{snapshot: Snapshot{Shards: shards, Samples: samples, Partitions: parts}}
	placement := topology.Map{Generation: 2, Policy: topology.Placement{Strategy: topology.Hash, Partitions: 2}, Owners: []string{"a", "a"}}
	submit := &submitStub{}
	controller := Controller{Inventory: inventoryStub{ids: []string{"a", "b"}}, Now: func() time.Time { return now }, Measurements: measurements, Catalog: catalogStub{placement: placement}, Submitter: submit}
	first, err := controller.Tick(context.Background(), scope)
	if err != nil || first == nil || first.Source != "a" || first.Target != "b" || first.Module != "engine" {
		t.Fatalf("first=%+v err=%v", first, err)
	}
	second, err := controller.Tick(context.Background(), scope)
	if err != nil || second == nil || *first != *second || len(submit.moves) != 2 {
		t.Fatalf("replay=%+v err=%v", second, err)
	}
	placement.Generation++
	controller.Catalog = catalogStub{placement: placement}
	if _, err = controller.Tick(context.Background(), scope); !errors.Is(err, topology.ErrStaleMap) || len(submit.moves) != 2 {
		t.Fatalf("stale=%v", err)
	}
	placement.Generation--
	placement.Owners[1] = "b"
	controller.Catalog = catalogStub{placement: placement}
	if _, err = controller.Tick(context.Background(), scope); !errors.Is(err, topology.ErrStaleMap) {
		t.Fatalf("owner=%v", err)
	}
}

func TestControllerRejectsForeignScopeAndPropagatesFailures(t *testing.T) {
	now, policy, shards, samples, parts := fixturePlan()
	scope := Scope{Module: "engine", Namespace: "other", Policy: policy}
	failure := errors.New("offline")
	submit := &submitStub{}
	c := Controller{Inventory: inventoryStub{ids: []string{"a", "b"}}, Now: func() time.Time { return now }, Measurements: measurementStub{snapshot: Snapshot{Shards: shards, Samples: samples, Partitions: parts}}, Catalog: catalogStub{}, Submitter: submit}
	if _, err := c.Tick(context.Background(), scope); !errors.Is(err, ErrMeasurements) || len(submit.moves) != 0 {
		t.Fatal(err)
	}
	c.Measurements = measurementStub{err: failure}
	if _, err := c.Tick(context.Background(), scope); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Tick(ctx, scope); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestControllerRechecksAutomaticMove(t *testing.T) {
	now, policy, shards, samples, parts := fixturePlan()
	scope := Scope{Module: "engine", Namespace: "content", Policy: policy}
	c := Controller{Inventory: inventoryStub{ids: []string{"a", "b"}}, Now: func() time.Time { return now }, Measurements: measurementStub{snapshot: Snapshot{Shards: shards, Samples: samples, Partitions: parts}}, Catalog: catalogStub{placement: topology.Map{Generation: 2, Policy: topology.Placement{Strategy: topology.Hash, Partitions: 2}, Owners: []string{"a", "a"}}}}
	m := topology.Migration{Module: "engine", Namespace: "content", Partition: 1, Generation: 2, Source: "a", Target: "b", Automatic: true}
	cancel, err := c.ShouldCancel(context.Background(), scope, m)
	if err != nil || cancel {
		t.Fatalf("stable: %v %v", cancel, err)
	}
	parts[0].Demand = Vector{}
	cancel, err = c.ShouldCancel(context.Background(), scope, m)
	if err != nil || !cancel {
		t.Fatalf("no improvement: %v %v", cancel, err)
	}
	failure := errors.New("measurements unavailable")
	c.Measurements = measurementStub{err: failure}
	if cancel, err = c.ShouldCancel(context.Background(), scope, m); cancel || !errors.Is(err, failure) {
		t.Fatalf("measurement failure: %v %v", cancel, err)
	}
	p := Proposal{Generation: 2, Partition: 1, Source: "a", Target: "b"}
	if AutomaticID(now, scope, p) != AutomaticID(now, scope, p) ||
		AutomaticID(now, scope, p) == AutomaticID(now.Add(policy.MaxSampleAge), scope, p) {
		t.Fatal("automatic attempt identity must be stable only within its window")
	}
}

type liveMeasurement struct {
	shards []Shard
	parts  []Partition
}

func (s liveMeasurement) Snapshot(context.Context, string, string) (Snapshot, error) {
	now := time.Now()
	var samples []Sample
	for _, shard := range s.shards {
		var usage Vector
		for i := range usage {
			if shard.ID == "a" {
				usage[i] = 90
			} else {
				usage[i] = 10
			}
		}
		samples = append(samples, Sample{At: now.Add(-time.Second), Shard: shard.ID, Usage: usage, Present: AllMetrics}, Sample{At: now, Shard: shard.ID, Usage: usage, Present: AllMetrics})
	}
	return Snapshot{Shards: s.shards, Samples: samples, Partitions: s.parts}, nil
}

func TestControllerAcceptsSamplesCollectedDuringSnapshot(t *testing.T) {
	_, policy, shards, _, parts := fixturePlan()
	scope := Scope{Module: "engine", Namespace: "content", Policy: policy}
	placement := topology.Map{Generation: 2, Policy: topology.Placement{Strategy: topology.Hash, Partitions: 2}, Owners: []string{"a", "a"}}
	submit := &submitStub{}
	c := Controller{Inventory: inventoryStub{ids: []string{"a", "b"}}, Now: time.Now, Measurements: liveMeasurement{shards, parts}, Catalog: catalogStub{placement: placement}, Submitter: submit}
	move, err := c.Tick(context.Background(), scope)
	if err != nil || move == nil {
		t.Fatalf("fresh snapshot: %+v %v", move, err)
	}
	cancel, err := c.ShouldCancel(context.Background(), scope, *move)
	if err != nil || cancel {
		t.Fatalf("fresh recheck: cancel=%v err=%v", cancel, err)
	}
}

type advancingCatalog struct {
	catalogStub
	advance func()
}

func (c advancingCatalog) Load(ctx context.Context, module, namespace string) (topology.Map, error) {
	c.advance()
	return c.catalogStub.Load(ctx, module, namespace)
}

func TestControllerRechecksFreshnessAfterCatalogDelay(t *testing.T) {
	now, policy, shards, samples, parts := fixturePlan()
	clock := now
	scope := Scope{Module: "engine", Namespace: "content", Policy: policy}
	placement := topology.Map{Generation: 2, Policy: topology.Placement{Strategy: topology.Hash, Partitions: 2}, Owners: []string{"a", "a"}}
	submit := &submitStub{}
	c := Controller{Inventory: inventoryStub{ids: []string{"a", "b"}}, Now: func() time.Time { return clock }, Measurements: measurementStub{snapshot: Snapshot{Shards: shards, Samples: samples, Partitions: parts}}, Catalog: advancingCatalog{catalogStub: catalogStub{placement: placement}, advance: func() { clock = clock.Add(2 * policy.MaxSampleAge) }}, Submitter: submit}
	move, err := c.Tick(context.Background(), scope)
	if err != nil || move != nil || len(submit.moves) != 0 {
		t.Fatalf("stale data submitted after catalog delay: move=%+v err=%v", move, err)
	}
}

func TestControllerRejectsMissingClockFutureSamplesAndClockRollback(t *testing.T) {
	now, policy, shards, samples, parts := fixturePlan()
	scope := Scope{Module: "engine", Namespace: "content", Policy: policy}
	placement := topology.Map{Generation: 2, Policy: topology.Placement{Strategy: topology.Hash, Partitions: 2}, Owners: []string{"a", "a"}}
	submit := &submitStub{}
	c := Controller{Inventory: inventoryStub{ids: []string{"a", "b"}}, Measurements: measurementStub{snapshot: Snapshot{Shards: shards, Samples: samples, Partitions: parts}}, Catalog: catalogStub{placement: placement}, Submitter: submit}
	if _, err := c.Tick(context.Background(), scope); !errors.Is(err, ErrMeasurements) {
		t.Fatalf("missing clock: %v", err)
	}
	c.Now = func() time.Time { return now }
	samples[1].At = now.Add(time.Second)
	if _, err := c.Tick(context.Background(), scope); !errors.Is(err, ErrMeasurements) {
		t.Fatalf("future sample: %v", err)
	}
	samples[1].At = now
	calls := 0
	c.Now = func() time.Time {
		calls++
		if calls == 1 {
			return now
		}
		return now.Add(-time.Second)
	}
	if _, err := c.Tick(context.Background(), scope); !errors.Is(err, ErrMeasurements) || len(submit.moves) != 0 {
		t.Fatalf("clock rollback: %v", err)
	}
}

type countingMeasurement struct{ calls *int }

func (s countingMeasurement) Snapshot(context.Context, string, string) (Snapshot, error) {
	*s.calls++
	return Snapshot{}, nil
}

func TestControllerRecheckDoesNotQueryAfterCancellation(t *testing.T) {
	calls := 0
	c := Controller{Inventory: inventoryStub{ids: []string{"a", "b"}}, Measurements: countingMeasurement{&calls}, Catalog: catalogStub{}, Now: time.Now}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	scope := Scope{Module: "engine", Namespace: "content"}
	m := topology.Migration{Module: "engine", Namespace: "content", Automatic: true}
	_, err := c.ShouldCancel(ctx, scope, m)
	if !errors.Is(err, context.Canceled) || calls != 0 {
		t.Fatalf("cancel=%v source calls=%d", err, calls)
	}
}

func TestControllerDoesNotSubmitWhenWindowExpiresDuringPlanning(t *testing.T) {
	now, policy, shards, samples, parts := fixturePlan()
	scope := Scope{Module: "engine", Namespace: "content", Policy: policy}
	placement := topology.Map{Generation: 2, Policy: topology.Placement{Strategy: topology.Hash, Partitions: 2}, Owners: []string{"a", "a"}}
	submit := &submitStub{}
	calls := 0
	c := Controller{Inventory: inventoryStub{ids: []string{"a", "b"}}, Measurements: measurementStub{snapshot: Snapshot{Shards: shards, Samples: samples, Partitions: parts}}, Catalog: catalogStub{placement: placement}, Submitter: submit, Now: func() time.Time {
		calls++
		if calls >= 3 {
			return now.Add(2 * policy.MaxSampleAge)
		}
		return now
	}}
	move, err := c.Tick(context.Background(), scope)
	if err != nil || move != nil || len(submit.moves) != 0 {
		t.Fatalf("expired while planning: move=%+v err=%v", move, err)
	}
}

type deadlineSubmitter struct {
	deadline time.Time
	err      error
}

func (s *deadlineSubmitter) SubmitMigration(ctx context.Context, _ topology.Migration, _ []string) error {
	s.deadline, _ = ctx.Deadline()
	return s.err
}

func TestControllerBoundsSubmissionByMeasurementAndCallerDeadlines(t *testing.T) {
	now, policy, shards, samples, parts := fixturePlan()
	scope := Scope{Module: "engine", Namespace: "content", Policy: policy}
	placement := topology.Map{Generation: 2, Policy: topology.Placement{Strategy: topology.Hash, Partitions: 2}, Owners: []string{"a", "a"}}
	submit := &deadlineSubmitter{}
	c := Controller{Inventory: inventoryStub{ids: []string{"a", "b"}}, Measurements: measurementStub{snapshot: Snapshot{Shards: shards, Samples: samples, Partitions: parts}}, Catalog: catalogStub{placement: placement}, Submitter: submit, Now: func() time.Time { return now }}
	move, err := c.Tick(context.Background(), scope)
	want := now.Add(-time.Second).Add(policy.MaxSampleAge)
	if err != nil || move == nil || !submit.deadline.Equal(want) {
		t.Fatalf("measurement deadline: %+v %v %v", move, err, submit.deadline)
	}
	callerDeadline := now.Add(5 * time.Second)
	ctx, cancel := context.WithDeadline(context.Background(), callerDeadline)
	defer cancel()
	submit.err = context.DeadlineExceeded
	_, err = c.Tick(ctx, scope)
	if !errors.Is(err, context.DeadlineExceeded) || !submit.deadline.Equal(callerDeadline) {
		t.Fatalf("caller deadline: %v %v", err, submit.deadline)
	}
}

func TestControllerRecheckCancelsWhenWindowExpiresDuringPlanning(t *testing.T) {
	now, policy, shards, samples, parts := fixturePlan()
	calls := 0
	c := Controller{Inventory: inventoryStub{ids: []string{"a", "b"}}, Measurements: measurementStub{snapshot: Snapshot{Shards: shards, Samples: samples, Partitions: parts}}, Catalog: catalogStub{}, Now: func() time.Time {
		calls++
		if calls == 1 {
			return now
		}
		return now.Add(2 * policy.MaxSampleAge)
	}}
	scope := Scope{Module: "engine", Namespace: "content", Policy: policy}
	m := topology.Migration{Module: "engine", Namespace: "content", Partition: 1, Generation: 2, Source: "a", Target: "b", Automatic: true}
	cancel, err := c.ShouldCancel(context.Background(), scope, m)
	if err != nil || !cancel {
		t.Fatalf("expired recheck: cancel=%v err=%v", cancel, err)
	}
}

func TestControllerRejectsIncompleteAndStalePlacementObservations(t *testing.T) {
	now, policy, shards, samples, parts := fixturePlan()
	scope := Scope{Module: "engine", Namespace: "content", Policy: policy}
	base := topology.Map{Generation: 2, Policy: topology.Placement{Strategy: topology.Hash, Partitions: 2}, Owners: []string{"a", "a"}}
	t.Run("missing owner", func(t *testing.T) {
		placement := base
		placement.Owners = []string{"c", "a"}
		submit := &submitStub{}
		c := Controller{Inventory: inventoryStub{ids: []string{"a", "b"}}, Measurements: measurementStub{snapshot: Snapshot{Shards: shards, Samples: samples, Partitions: parts}}, Catalog: catalogStub{placement: placement}, Submitter: submit, Now: func() time.Time { return now }}
		move, err := c.Tick(context.Background(), scope)
		if !errors.Is(err, ErrMeasurements) || move != nil || len(submit.moves) != 0 {
			t.Fatalf("missing owner: move=%+v err=%v", move, err)
		}
	})
	t.Run("stale other partition", func(t *testing.T) {
		observed := append([]Partition(nil), parts...)
		observed[1].Owner = "b"
		submit := &submitStub{}
		c := Controller{Inventory: inventoryStub{ids: []string{"a", "b"}}, Measurements: measurementStub{snapshot: Snapshot{Shards: shards, Samples: samples, Partitions: observed}}, Catalog: catalogStub{placement: base}, Submitter: submit, Now: func() time.Time { return now }}
		move, err := c.Tick(context.Background(), scope)
		if !errors.Is(err, topology.ErrStaleMap) || move != nil || len(submit.moves) != 0 {
			t.Fatalf("stale partition: move=%+v err=%v", move, err)
		}
	})
}

func TestControllerRecheckRejectsIncompleteAndStalePlacementObservations(t *testing.T) {
	now, policy, shards, samples, parts := fixturePlan()
	scope := Scope{Module: "engine", Namespace: "content", Policy: policy}
	base := topology.Map{Generation: 2, Policy: topology.Placement{Strategy: topology.Hash, Partitions: 2}, Owners: []string{"a", "a"}}
	m := topology.Migration{Module: "engine", Namespace: "content", Partition: 1, Generation: 2, Source: "a", Target: "b", Automatic: true}
	t.Run("missing owner", func(t *testing.T) {
		placement := base
		placement.Owners = []string{"c", "a"}
		c := Controller{Inventory: inventoryStub{ids: []string{"a", "b"}}, Measurements: measurementStub{snapshot: Snapshot{Shards: shards, Samples: samples, Partitions: parts}}, Catalog: catalogStub{placement: placement}, Now: func() time.Time { return now }}
		_, err := c.ShouldCancel(context.Background(), scope, m)
		if !errors.Is(err, ErrMeasurements) {
			t.Fatalf("missing owner: %v", err)
		}
	})
	t.Run("stale other partition", func(t *testing.T) {
		observed := append([]Partition(nil), parts...)
		observed[1].Owner = "b"
		c := Controller{Inventory: inventoryStub{ids: []string{"a", "b"}}, Measurements: measurementStub{snapshot: Snapshot{Shards: shards, Samples: samples, Partitions: observed}}, Catalog: catalogStub{placement: base}, Now: func() time.Time { return now }}
		_, err := c.ShouldCancel(context.Background(), scope, m)
		if !errors.Is(err, topology.ErrStaleMap) {
			t.Fatalf("stale partition: %v", err)
		}
	})
}

func TestControllerRecheckCancelsWhenCatalogReadOutlastsWindow(t *testing.T) {
	now, policy, shards, samples, parts := fixturePlan()
	clock := now
	scope := Scope{Module: "engine", Namespace: "content", Policy: policy}
	base := topology.Map{Generation: 2, Policy: topology.Placement{Strategy: topology.Hash, Partitions: 2}, Owners: []string{"a", "a"}}
	c := Controller{Inventory: inventoryStub{ids: []string{"a", "b"}}, Measurements: measurementStub{snapshot: Snapshot{Shards: shards, Samples: samples, Partitions: parts}}, Catalog: advancingCatalog{catalogStub: catalogStub{placement: base}, advance: func() { clock = clock.Add(2 * policy.MaxSampleAge) }}, Now: func() time.Time { return clock }}
	m := topology.Migration{Module: "engine", Namespace: "content", Partition: 1, Generation: 2, Source: "a", Target: "b", Automatic: true}
	cancel, err := c.ShouldCancel(context.Background(), scope, m)
	if err != nil || !cancel {
		t.Fatalf("stale after catalog: cancel=%v err=%v", cancel, err)
	}
}

func TestControllerRecheckPropagatesCatalogFailure(t *testing.T) {
	now, policy, shards, samples, parts := fixturePlan()
	failure := errors.New("catalog unavailable")
	c := Controller{Inventory: inventoryStub{ids: []string{"a", "b"}}, Measurements: measurementStub{snapshot: Snapshot{Shards: shards, Samples: samples, Partitions: parts}}, Catalog: catalogStub{err: failure}, Now: func() time.Time { return now }}
	scope := Scope{Module: "engine", Namespace: "content", Policy: policy}
	m := topology.Migration{Module: "engine", Namespace: "content", Partition: 1, Generation: 2, Source: "a", Target: "b", Automatic: true}
	cancel, err := c.ShouldCancel(context.Background(), scope, m)
	if cancel || !errors.Is(err, failure) {
		t.Fatalf("catalog failure: cancel=%v err=%v", cancel, err)
	}
}

type inventoryStub struct {
	ids []string
	err error
}

func (s inventoryStub) ShardIDs(context.Context) ([]string, error) { return s.ids, s.err }

func TestControllerRejectsMissingSystemShardMeasurements(t *testing.T) {
	now, policy, shards, samples, parts := fixturePlan()
	scope := Scope{Module: "engine", Namespace: "content", Policy: policy}
	base := topology.Map{Generation: 2, Policy: topology.Placement{Strategy: topology.Hash, Partitions: 2}, Owners: []string{"a", "a"}}
	submit := &submitStub{}
	c := Controller{Measurements: measurementStub{snapshot: Snapshot{Shards: shards, Samples: samples, Partitions: parts}}, Catalog: catalogStub{placement: base}, Inventory: inventoryStub{ids: []string{"a", "b", "c"}}, Submitter: submit, Now: func() time.Time { return now }}
	move, err := c.Tick(context.Background(), scope)
	if !errors.Is(err, ErrMeasurements) || move != nil || len(submit.moves) != 0 {
		t.Fatalf("missing system shard: move=%+v err=%v", move, err)
	}
	m := topology.Migration{Module: "engine", Namespace: "content", Partition: 1, Generation: 2, Source: "a", Target: "b", Automatic: true}
	_, err = c.ShouldCancel(context.Background(), scope, m)
	if !errors.Is(err, ErrMeasurements) {
		t.Fatalf("recheck missing system shard: %v", err)
	}
}

func TestControllerRejectsInvalidOrUnavailableShardInventory(t *testing.T) {
	now, policy, shards, samples, parts := fixturePlan()
	scope := Scope{Module: "engine", Namespace: "content", Policy: policy}
	base := topology.Map{Generation: 2, Policy: topology.Placement{Strategy: topology.Hash, Partitions: 2}, Owners: []string{"a", "a"}}
	failure := errors.New("inventory unavailable")
	cases := []struct {
		name      string
		inventory ShardInventory
		want      error
	}{
		{"missing configuration", nil, ErrMeasurements},
		{"empty", inventoryStub{}, ErrMeasurements},
		{"duplicate", inventoryStub{ids: []string{"a", "a"}}, ErrMeasurements},
		{"unexpected snapshot shard", inventoryStub{ids: []string{"a", "c"}}, ErrMeasurements},
		{"unavailable", inventoryStub{err: failure}, failure},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			submit := &submitStub{}
			c := Controller{Measurements: measurementStub{snapshot: Snapshot{Shards: shards, Samples: samples, Partitions: parts}}, Catalog: catalogStub{placement: base}, Inventory: tc.inventory, Submitter: submit, Now: func() time.Time { return now }}
			move, err := c.Tick(context.Background(), scope)
			if !errors.Is(err, tc.want) || move != nil || len(submit.moves) != 0 {
				t.Fatalf("move=%+v err=%v", move, err)
			}
		})
	}
}

type advancingInventory struct {
	ids     []string
	advance func()
}

func (s advancingInventory) ShardIDs(context.Context) ([]string, error) {
	s.advance()
	return s.ids, nil
}

func TestControllerRejectsExpiredMeasurementsAfterInventoryRead(t *testing.T) {
	now, policy, shards, samples, parts := fixturePlan()
	clock := now
	scope := Scope{Module: "engine", Namespace: "content", Policy: policy}
	base := topology.Map{Generation: 2, Policy: topology.Placement{Strategy: topology.Hash, Partitions: 2}, Owners: []string{"a", "a"}}
	submit := &submitStub{}
	c := Controller{Measurements: measurementStub{snapshot: Snapshot{Shards: shards, Samples: samples, Partitions: parts}}, Catalog: catalogStub{placement: base}, Inventory: advancingInventory{ids: []string{"a", "b"}, advance: func() { clock = clock.Add(2 * policy.MaxSampleAge) }}, Submitter: submit, Now: func() time.Time { return clock }}
	move, err := c.Tick(context.Background(), scope)
	if err != nil || move != nil || len(submit.moves) != 0 {
		t.Fatalf("expired inventory: move=%+v err=%v", move, err)
	}
}

func TestAssessSQLiteCapacityValidatesInventoryAndFreshness(t *testing.T) {
	now, policy, shards, samples, parts := fixturePlan()
	for i := range samples {
		samples[i].Usage[Queue] = 90
	}
	scope := Scope{Module: "engine", Namespace: "content", Policy: policy}
	base := topology.Map{Generation: 2, Policy: topology.Placement{Strategy: topology.Hash, Partitions: 2}, Owners: []string{"a", "a"}}
	snapshot := Snapshot{Shards: shards, Samples: samples, Partitions: parts}
	c := Controller{Measurements: measurementStub{snapshot: snapshot}, Catalog: catalogStub{placement: base}, Inventory: inventoryStub{ids: []string{"a", "b"}}, Now: func() time.Time { return now }}
	decision, err := c.AssessSQLiteCapacity(context.Background(), scope)
	if err != nil || !decision.Needed || !decision.ValidUntil.Equal(now.Add(-time.Second).Add(policy.MaxSampleAge)) {
		t.Fatalf("valid: %+v %v", decision, err)
	}
	parts[0].Present &^= 1 << Memory
	if d, err := c.AssessSQLiteCapacity(context.Background(), scope); !errors.Is(err, ErrMeasurements) || d.Needed {
		t.Fatalf("missing partition metric: %+v %v", d, err)
	}
	parts[0].Present = AllMetrics
	parts[0].Demand[CPU] = math.NaN()
	if d, err := c.AssessSQLiteCapacity(context.Background(), scope); !errors.Is(err, ErrMeasurements) || d.Needed {
		t.Fatalf("invalid partition metric: %+v %v", d, err)
	}
	parts[0].Demand[CPU] = 30
	c.Inventory = inventoryStub{ids: []string{"a", "b", "c"}}
	if d, err := c.AssessSQLiteCapacity(context.Background(), scope); !errors.Is(err, ErrMeasurements) || d.Needed {
		t.Fatalf("missing system shard: %+v %v", d, err)
	}
	c.Inventory = inventoryStub{ids: []string{"a", "b"}}
	stale := base
	stale.Owners = []string{"a", "b"}
	c.Catalog = catalogStub{placement: stale}
	if d, err := c.AssessSQLiteCapacity(context.Background(), scope); !errors.Is(err, topology.ErrStaleMap) || d.Needed {
		t.Fatalf("stale map: %+v %v", d, err)
	}
	clock := now
	c.Catalog = catalogStub{placement: base}
	c.Now = func() time.Time { return clock }
	c.Inventory = advancingInventory{ids: []string{"a", "b"}, advance: func() { clock = clock.Add(2 * policy.MaxSampleAge) }}
	if d, err := c.AssessSQLiteCapacity(context.Background(), scope); err != nil || d.Needed {
		t.Fatalf("stale after inventory: %+v %v", d, err)
	}
}

func TestControllerRejectsOmittedPartition(t *testing.T) {
	now, policy, shards, samples, parts := fixturePlan()
	scope := Scope{Module: "engine", Namespace: "content", Policy: policy}
	placement := topology.Map{Generation: 2, Policy: topology.Placement{Strategy: topology.Hash, Partitions: 2}, Owners: []string{"a", "a"}}
	submit := &submitStub{}
	c := Controller{Inventory: inventoryStub{ids: []string{"a", "b"}}, Measurements: measurementStub{snapshot: Snapshot{Shards: shards, Samples: samples, Partitions: parts[:1]}}, Catalog: catalogStub{placement: placement}, Submitter: submit, Now: func() time.Time { return now }}
	move, err := c.Tick(context.Background(), scope)
	if !errors.Is(err, ErrMeasurements) || move != nil || len(submit.moves) != 0 {
		t.Fatalf("omitted partition: move=%+v err=%v submissions=%d", move, err, len(submit.moves))
	}
}
