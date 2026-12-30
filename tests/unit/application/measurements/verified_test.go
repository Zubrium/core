//go:build core_test_sources

package measurements

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/balancing"
)

type measuredStub struct{ value MeasuredSnapshot }

func (s measuredStub) ReadMeasured(ctx context.Context, _, _ string) (MeasuredSnapshot, error) {
	return s.value, ctx.Err()
}

func verifiedFixture() (MeasuredSnapshot, MeasurementPolicy) {
	at := time.Unix(100, 0).UTC()
	window := time.Second
	shard := balancing.Shard{ID: "system"}
	var usage, demand balancing.Vector
	policy := MeasurementPolicy{SourceID: "trusted", Window: window, MaxEvidence: 64, Resources: make(map[Resource]MeasurementRule)}
	var evidence []Evidence
	var resources ResourceMap
	for i := range shard.Capacity {
		m := balancing.Metric(i)
		shard.Resources[i], shard.Capacity[i], usage[i], demand[i] = "device", 100, 30, 20
		resources[i] = "device"
		policy.Resources[Resource{m, "device"}] = MeasurementRule{SampleMethod: "measured", DemandMethod: "calibrated", MaxSampleError: 1, MaxDemandError: 2, Capacity: 100}
		evidence = append(evidence, Evidence{Shard: "system", Metric: m, Resource: "device", Unit: MetricUnit(m), Method: "measured", From: at.Add(-window), To: at, AbsoluteError: 1})
		evidence = append(evidence, Evidence{Shard: "system", Partition: 1, IsPartition: true, Metric: m, Resource: "device", Unit: MetricUnit(m), Method: "calibrated", From: at.Add(-window), To: at, AbsoluteError: 2, Conservative: true})
	}
	policy.Shards = map[string]ResourceMap{"system": resources}
	return MeasuredSnapshot{SourceID: "trusted", Module: "engine", Namespace: "records", Snapshot: balancing.Snapshot{
		Shards: []balancing.Shard{shard}, Samples: []balancing.Sample{{At: at, Shard: "system", Usage: usage, Present: balancing.AllMetrics}},
		Partitions: []balancing.Partition{{Namespace: "records", ID: 1, Owner: "system", Generation: 1, Demand: demand, Present: balancing.AllMetrics}},
	}, Evidence: evidence}, policy
}

func TestVerifiedSourceChecksPhysicalEvidence(t *testing.T) {
	value, policy := verifiedFixture()
	source, err := NewVerifiedSource(measuredStub{value}, policy)
	if err != nil {
		t.Fatal(err)
	}
	got, err := source.Snapshot(t.Context(), "engine", "records")
	if err != nil || len(got.Partitions) != 1 {
		t.Fatalf("valid: %+v %v", got, err)
	}
	// Neither the returned slices nor caller-owned policy may change the source.
	got.Shards[0].ID = "changed"
	delete(policy.Resources, Resource{balancing.CPU, "device"})
	if _, err = source.Snapshot(t.Context(), "engine", "records"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = source.Snapshot(ctx, "engine", "records"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}

	cases := map[string]func(*MeasuredSnapshot){
		"source":       func(v *MeasuredSnapshot) { v.SourceID = "other" },
		"module":       func(v *MeasuredSnapshot) { v.Module = "other" },
		"namespace":    func(v *MeasuredSnapshot) { v.Namespace = "other" },
		"missing":      func(v *MeasuredSnapshot) { v.Evidence = v.Evidence[1:] },
		"duplicate":    func(v *MeasuredSnapshot) { v.Evidence[0] = v.Evidence[1] },
		"unit":         func(v *MeasuredSnapshot) { v.Evidence[0].Unit = "bytes" },
		"resource":     func(v *MeasuredSnapshot) { v.Evidence[0].Resource = "other" },
		"method":       func(v *MeasuredSnapshot) { v.Evidence[0].Method = "other" },
		"window":       func(v *MeasuredSnapshot) { v.Evidence[0].From = v.Evidence[0].From.Add(time.Nanosecond) },
		"error":        func(v *MeasuredSnapshot) { v.Evidence[0].AbsoluteError = 1.01 },
		"nan":          func(v *MeasuredSnapshot) { v.Evidence[0].AbsoluteError = math.NaN() },
		"demand bound": func(v *MeasuredSnapshot) { v.Evidence[1].Conservative = false },
		"capacity":     func(v *MeasuredSnapshot) { v.Snapshot.Shards[0].Capacity[0]++ },
		"scope":        func(v *MeasuredSnapshot) { v.Snapshot.Partitions[0].Namespace = "other" },
		"partial":      func(v *MeasuredSnapshot) { v.Snapshot.Samples[0].Present &^= 1 << balancing.CPU },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			v, p := verifiedFixture()
			mutate(&v)
			s, err := NewVerifiedSource(measuredStub{v}, p)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = s.Snapshot(t.Context(), "engine", "records"); !errors.Is(err, ErrIncomplete) {
				t.Fatalf("accepted: %v", err)
			}
		})
	}
}

func TestVerifiedSourceRequiresExplicitPolicy(t *testing.T) {
	value, _ := verifiedFixture()
	for _, mutate := range []func(*MeasurementPolicy){
		func(p *MeasurementPolicy) { p.SourceID = "" },
		func(p *MeasurementPolicy) { p.Window = 0 },
		func(p *MeasurementPolicy) { p.MaxEvidence = 0 },
		func(p *MeasurementPolicy) { p.Resources = nil },
		func(p *MeasurementPolicy) {
			r := p.Resources[Resource{balancing.CPU, "device"}]
			r.Capacity = 0
			p.Resources[Resource{balancing.CPU, "device"}] = r
		},
	} {
		_, p := verifiedFixture()
		mutate(&p)
		if _, err := NewVerifiedSource(measuredStub{value}, p); !errors.Is(err, ErrIncomplete) {
			t.Fatal("invalid policy accepted")
		}
	}
}

func TestVerifiedMeasuredReturnsDetachedEvidence(t *testing.T) {
	value, policy := verifiedFixture()
	source, err := NewVerifiedSource(measuredStub{value}, policy)
	if err != nil {
		t.Fatal(err)
	}
	first, err := source.ReadMeasured(t.Context(), "engine", "records")
	if err != nil {
		t.Fatal(err)
	}
	first.Evidence[0].Method = "changed"
	first.Snapshot.Shards[0].ID = "changed"
	first.Snapshot.Samples[0].Usage[0] = 999
	first.Snapshot.Partitions[0].Demand[0] = 999
	second, err := source.ReadMeasured(t.Context(), "engine", "records")
	if err != nil || second.Evidence[0].Method == "changed" || second.Snapshot.Shards[0].ID == "changed" ||
		second.Snapshot.Samples[0].Usage[0] == 999 || second.Snapshot.Partitions[0].Demand[0] == 999 {
		t.Fatalf("source modified through returned data: %v", err)
	}
}

func TestVerifiedSourceRejectsIncompletePhysicalInventoryAndWindows(t *testing.T) {
	for _, scenario := range []string{"missing shard", "unsynchronized windows", "excess partition demand"} {
		t.Run(scenario, func(t *testing.T) {
			value, policy := verifiedFixture()
			switch scenario {
			case "missing shard":
				policy.Shards["other"] = policy.Shards["system"]
			case "unsynchronized windows":
				policy.Shards["other"] = policy.Shards["system"]
				shard := value.Snapshot.Shards[0]
				shard.ID = "other"
				value.Snapshot.Shards = append(value.Snapshot.Shards, shard)
				sample := value.Snapshot.Samples[0]
				sample.Shard, sample.At = "other", sample.At.Add(time.Second)
				value.Snapshot.Samples = append(value.Snapshot.Samples, sample)
				for _, e := range append([]Evidence(nil), value.Evidence...) {
					if e.IsPartition {
						continue
					}
					e.Shard, e.From, e.To = "other", e.From.Add(time.Second), e.To.Add(time.Second)
					value.Evidence = append(value.Evidence, e)
				}
			case "excess partition demand":
				value.Snapshot.Partitions[0].Demand[balancing.CPU] = 31
			}
			source, err := NewVerifiedSource(measuredStub{value}, policy)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = source.ReadMeasured(t.Context(), "engine", "records"); !errors.Is(err, ErrIncomplete) {
				t.Fatalf("accepted %s: %v", scenario, err)
			}
		})
	}
}
