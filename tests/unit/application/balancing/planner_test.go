//go:build core_test_sources

package balancing

import (
	"errors"
	"testing"
	"time"
)

func fixturePlan() (time.Time, Config, []Shard, []Sample, []Partition) {
	now := time.Now()
	cfg := Config{Window: 2, MaxSampleAge: time.Minute, Cooldown: time.Hour, HighWatermark: .8, MinImprovement: .1}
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
	samples := []Sample{{now.Add(-time.Second), "a", x}, {now, "a", x}, {now.Add(-time.Second), "b", y}, {now, "b", y}}
	return now, cfg, []Shard{a, b}, samples, []Partition{{Namespace: "content", ID: 1, Owner: "a", Generation: 2, Demand: demand}}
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
