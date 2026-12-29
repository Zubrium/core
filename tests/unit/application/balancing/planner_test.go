//go:build core_test_sources

package balancing

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

func fixturePlan() (time.Time, Config, []Shard, []Sample, []Partition) {
	now := time.Now()
	cfg := Config{Window: 2, MinWindowDuration: 500 * time.Millisecond, MaxSampleGap: 2 * time.Second, MaxSampleAge: time.Minute, Cooldown: time.Hour, HighWatermark: .8, MinImprovement: .1}
	a, b := Shard{ID: "a"}, Shard{ID: "b"}
	x, y := Vector{}, Vector{}
	demand := Vector{}
	for i := range a.Capacity {
		a.Resources[i] = "a"
		b.Resources[i] = "b"
		a.Capacity[i] = 100
		b.Capacity[i] = 100
		x[i] = 90
		y[i] = 10
		demand[i] = 30
	}
	samples := []Sample{{At: now.Add(-time.Second), Shard: "a", Usage: x, Present: AllMetrics}, {At: now, Shard: "a", Usage: x, Present: AllMetrics}, {At: now.Add(-time.Second), Shard: "b", Usage: y, Present: AllMetrics}, {At: now, Shard: "b", Usage: y, Present: AllMetrics}}
	return now, cfg, []Shard{a, b}, samples, []Partition{{Namespace: "content", ID: 1, Owner: "a", Generation: 2, Demand: demand, Present: AllMetrics}, {Namespace: "content", ID: 0, Owner: "a", Generation: 2, Present: AllMetrics}}
}
func TestPlanSustainedPressure(t *testing.T) {
	now, cfg, s, samples, parts := fixturePlan()
	p, err := Plan(now, cfg, s, samples, parts)
	if err != nil || p == nil || p.Source != "a" || p.Target != "b" || p.Generation != 2 || p.After >= p.Before {
		t.Fatalf("%+v %v", p, err)
	}
	samples[0].Usage = Vector{}
	if p, err = Plan(now, cfg, s, samples, parts); err != nil || p != nil {
		t.Fatalf("transient: %+v %v", p, err)
	}
}
func TestPlanSharedDiskAndCooldown(t *testing.T) {
	now, cfg, s, samples, parts := fixturePlan()
	for i := range s {
		for m := range s[i].Capacity {
			s[i].Resources[m] = "shared"
			s[i].Capacity[m] = 100
		}
	}
	if p, err := Plan(now, cfg, s, samples, parts); err != nil || p != nil {
		t.Fatalf("shared: %+v %v", p, err)
	}
	now, cfg, s, samples, parts = fixturePlan()
	parts[0].LastMoved = now.Add(-time.Minute)
	if p, err := Plan(now, cfg, s, samples, parts); err != nil || p != nil {
		t.Fatalf("cooldown: %+v %v", p, err)
	}
}
func TestPlanRequiresCompleteCurrentMeasurements(t *testing.T) {
	now, cfg, s, samples, parts := fixturePlan()
	if p, err := Plan(now, cfg, s, samples[:3], parts); err != nil || p != nil {
		t.Fatalf("missing: %+v %v", p, err)
	}
	samples[0].At = samples[0].At.Add(-time.Second)
	if p, err := Plan(now, cfg, s, samples, parts); err != nil || p != nil {
		t.Fatalf("unaligned: %+v %v", p, err)
	}
	s[0].Capacity[0] = 0
	if _, err := Plan(now, cfg, s, samples, parts); !errors.Is(err, ErrMeasurements) {
		t.Fatal(err)
	}
}

func TestPlanRejectsStaleWindow(t *testing.T) {
	now, cfg, shards, samples, parts := fixturePlan()
	// The first synchronized sample is older than the permitted window even
	// though the newest sample is fresh.
	samples[0].At = now.Add(-2 * cfg.MaxSampleAge)
	samples[2].At = samples[0].At
	if p, err := Plan(now, cfg, shards, samples, parts); err != nil || p != nil {
		t.Fatalf("stale window proposed %+v: %v", p, err)
	}

}

func TestPlanRejectsImpossibleDemand(t *testing.T) {
	now, cfg, shards, samples, parts := fixturePlan()
	// Source a and shard c share the requests resource. Partition demand is
	// smaller than the shared total but larger than a's own contribution.
	c := Shard{ID: "c"}
	var cUsage Vector
	for i := range c.Capacity {
		c.Capacity[i] = 100
		c.Resources[i] = "c"
	}
	c.Resources[Requests] = shards[0].Resources[Requests]
	cUsage[Requests] = 80
	for i := range samples {
		if samples[i].Shard == "a" {
			samples[i].Usage[Requests] = 10
		}
	}
	samples = append(samples, Sample{At: now.Add(-time.Second), Shard: "c", Usage: cUsage, Present: AllMetrics}, Sample{At: now, Shard: "c", Usage: cUsage, Present: AllMetrics})
	shards = append(shards, c)
	if p, err := Plan(now, cfg, shards, samples, parts); p != nil || !errors.Is(err, ErrMeasurements) {
		t.Fatalf("impossible demand proposed %+v: %v", p, err)
	}
}

func TestPlanDoesNotOverloadDestination(t *testing.T) {
	now, cfg, shards, samples, parts := fixturePlan()
	for i := range samples {
		for metric := range samples[i].Usage {
			if samples[i].Shard == "a" {
				samples[i].Usage[metric] = 180
			} else {
				samples[i].Usage[metric] = 70
			}
		}
	}
	for metric := range parts[0].Demand {
		parts[0].Demand[metric] = 70
	}
	if p, err := Plan(now, cfg, shards, samples, parts); err != nil || p != nil {
		t.Fatalf("overloaded destination proposed %+v: %v", p, err)
	}
}

func TestSQLiteCapacityRequiresFreshWindow(t *testing.T) {
	now, cfg, shards, samples, _ := fixturePlan()
	for i := range samples {
		for metric := range samples[i].Usage {
			samples[i].Usage[metric] = 90
		}
	}
	if needed, err := NeedsSQLiteCapacity(now, cfg, shards, samples); err != nil || !needed.Needed {
		t.Fatalf("sustained pressure: %v %v", needed, err)
	}
	samples[0].At = now.Add(-2 * cfg.MaxSampleAge)
	samples[2].At = samples[0].At
	if needed, err := NeedsSQLiteCapacity(now, cfg, shards, samples); err != nil || needed.Needed {
		t.Fatalf("stale capacity window: %v %v", needed, err)
	}
}

func TestPlanMeasurementAndCapacityBoundaries(t *testing.T) {
	now, cfg, shards, samples, parts := fixturePlan()
	cfg.MaxSampleGap = cfg.MaxSampleAge
	for i := range samples {
		if samples[i].At.Before(now) {
			samples[i].At = now.Add(-cfg.MaxSampleAge)
		}
		for metric := range samples[i].Usage {
			if samples[i].Shard == "a" {
				samples[i].Usage[metric] = 150
			} else {
				samples[i].Usage[metric] = 50
			}
		}
	}
	for metric := range parts[0].Demand {
		parts[0].Demand[metric] = 50
	}
	if p, err := Plan(now, cfg, shards, samples, parts); err != nil || p == nil || p.After != 1 {
		t.Fatalf("exact bounds: %+v %v", p, err)
	}
	if p, err := Plan(now.Add(time.Nanosecond), cfg, shards, samples, parts); err != nil || p != nil {
		t.Fatalf("expired window: %+v %v", p, err)
	}
	parts[0].Demand[Requests] = 50.0001
	if p, err := Plan(now, cfg, shards, samples, parts); err != nil || p != nil {
		t.Fatalf("capacity exceeded: %+v %v", p, err)
	}
}

func TestPlanRequiresMinimumObservationSpan(t *testing.T) {
	now, cfg, shards, samples, parts := fixturePlan()
	cfg.MinWindowDuration = 2 * time.Second
	if p, err := Plan(now, cfg, shards, samples, parts); err != nil || p != nil {
		t.Fatalf("short burst: %+v %v", p, err)
	}
	cfg.MinWindowDuration = time.Second
	if p, err := Plan(now, cfg, shards, samples, parts); err != nil || p == nil {
		t.Fatalf("boundary: %+v %v", p, err)
	}
}

func TestPlanRequiresBoundedSampleGap(t *testing.T) {
	now, cfg, shards, samples, parts := fixturePlan()
	cfg.MinWindowDuration = 500 * time.Millisecond
	cfg.MaxSampleGap = 500 * time.Millisecond
	if p, err := Plan(now, cfg, shards, samples, parts); err != nil || p != nil {
		t.Fatalf("sparse observations: %+v %v", p, err)
	}
	cfg.MaxSampleGap = time.Second
	if p, err := Plan(now, cfg, shards, samples, parts); err != nil || p == nil {
		t.Fatalf("gap boundary: %+v %v", p, err)
	}
}

func TestBalancingRejectsInvalidObservationWindows(t *testing.T) {
	now, valid, shards, samples, parts := fixturePlan()
	cases := []Config{valid, valid, valid, valid, valid, valid, valid}
	cases[0].MinWindowDuration = 0
	cases[1].MaxSampleGap = 0
	cases[2].MinWindowDuration = valid.MaxSampleAge + time.Nanosecond
	cases[3].MaxSampleGap = valid.MaxSampleAge + time.Nanosecond
	cases[4].MinWindowDuration = time.Second
	cases[4].MaxSampleGap = 500 * time.Millisecond
	cases[5].Window = 1
	cases[6].MaxSampleGap = -time.Nanosecond
	for _, cfg := range cases {
		if _, err := Plan(now, cfg, shards, samples, parts); !errors.Is(err, ErrMeasurements) {
			t.Fatalf("plan accepted invalid config %+v: %v", cfg, err)
		}
		if _, err := NeedsSQLiteCapacity(now, cfg, shards, samples); !errors.Is(err, ErrMeasurements) {
			t.Fatalf("capacity accepted invalid config %+v: %v", cfg, err)
		}
	}
}

func TestPlanRejectsMissingMetricDeclarations(t *testing.T) {
	now, cfg, shards, samples, parts := fixturePlan()
	samples[0].Present &^= 1 << CPU
	if p, err := Plan(now, cfg, shards, samples, parts); !errors.Is(err, ErrMeasurements) || p != nil {
		t.Fatalf("missing sample metric: %+v %v", p, err)
	}
	samples[0].Present = AllMetrics | (1 << metricCount)
	if p, err := Plan(now, cfg, shards, samples, parts); !errors.Is(err, ErrMeasurements) || p != nil {
		t.Fatalf("unknown metric bit: %+v %v", p, err)
	}
	samples[0].Present = AllMetrics
	parts[0].Present &^= 1 << Memory
	if p, err := Plan(now, cfg, shards, samples, parts); !errors.Is(err, ErrMeasurements) || p != nil {
		t.Fatalf("missing partition metric: %+v %v", p, err)
	}
}

func TestPlanRejectsOverlappingPartitionDemand(t *testing.T) {
	now, cfg, shards, samples, parts := fixturePlan()
	for metric := Metric(0); metric < metricCount; metric++ {
		t.Run(fmt.Sprint(metric), func(t *testing.T) {
			p := append([]Partition(nil), parts...)
			// Each partition fits on its own, but their sum exceeds the
			// source shard's measured contribution of 90.
			p[0].Demand[metric] = 60
			p[1].Demand[metric] = 40
			move, err := Plan(now, cfg, shards, samples, p)
			if move != nil || !errors.Is(err, ErrMeasurements) {
				t.Fatalf("overlapping demand: move=%+v err=%v", move, err)
			}
		})
	}
}
