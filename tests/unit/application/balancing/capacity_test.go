//go:build core_test_sources

package balancing

import (
	"errors"
	"math"
	"testing"
	"time"
)

func TestSQLiteCapacityRequiresSustainedIndependentWriterPressure(t *testing.T) {
	now := time.Now()
	cfg := Config{Window: 2, MinWindowDuration: 500 * time.Millisecond, MaxSampleGap: 2 * time.Second, MaxSampleAge: time.Minute, HighWatermark: .8}
	shard := func(id string) Shard {
		s := Shard{ID: id}
		for m := Metric(0); m < metricCount; m++ {
			s.Resources[m] = id
			s.Capacity[m] = 100
		}
		return s
	}
	a, b := shard("a"), shard("b")
	sample := func(id string, at time.Time, pressure float64) Sample {
		s := Sample{Shard: id, At: at, Present: AllMetrics}
		s.Usage[LockWait] = pressure
		return s
	}
	samples := []Sample{sample("a", now.Add(-time.Second), 90), sample("a", now, 90), sample("b", now.Add(-time.Second), 90), sample("b", now, 90)}
	yes, err := NeedsSQLiteCapacity(now, cfg, []Shard{a, b}, samples)
	if err != nil || !yes.Needed {
		t.Fatalf("sustained %v %v", yes, err)
	}
	samples[0].Usage[LockWait] = 1
	if yes, err = NeedsSQLiteCapacity(now, cfg, []Shard{a, b}, samples); err != nil || yes.Needed {
		t.Fatalf("transient %v %v", yes, err)
	}
	samples[0].Usage[LockWait] = 90
	samples[3].At = now.Add(-2 * time.Minute)
	if yes, err = NeedsSQLiteCapacity(now, cfg, []Shard{a, b}, samples); err != nil || yes.Needed {
		t.Fatalf("unaligned %v %v", yes, err)
	}
	if _, err = NeedsSQLiteCapacity(now, cfg, []Shard{a}, []Sample{sample("unknown", now, 90)}); err == nil {
		t.Fatal("unknown shard accepted")
	}
}

func TestSQLiteCapacityRequiresMinimumObservationSpan(t *testing.T) {
	now := time.Now()
	cfg := Config{Window: 2, MinWindowDuration: 2 * time.Second, MaxSampleGap: 2 * time.Second, MaxSampleAge: time.Minute, HighWatermark: .8}
	shard := Shard{ID: "a"}
	for m := Metric(0); m < metricCount; m++ {
		shard.Resources[m] = "a"
		shard.Capacity[m] = 100
	}
	var usage Vector
	usage[Queue] = 90
	samples := []Sample{{At: now.Add(-time.Second), Shard: "a", Usage: usage, Present: AllMetrics}, {At: now, Shard: "a", Usage: usage, Present: AllMetrics}}
	if needed, err := NeedsSQLiteCapacity(now, cfg, []Shard{shard}, samples); err != nil || needed.Needed {
		t.Fatalf("short burst: %v %v", needed, err)
	}
	cfg.MinWindowDuration = time.Second
	if needed, err := NeedsSQLiteCapacity(now, cfg, []Shard{shard}, samples); err != nil || !needed.Needed {
		t.Fatalf("boundary: %v %v", needed, err)
	}
}

func TestSQLiteCapacityRequiresBoundedSampleGap(t *testing.T) {
	now := time.Now()
	cfg := Config{Window: 2, MinWindowDuration: 500 * time.Millisecond, MaxSampleGap: 500 * time.Millisecond, MaxSampleAge: time.Minute, HighWatermark: .8}
	shard := Shard{ID: "a"}
	for m := Metric(0); m < metricCount; m++ {
		shard.Resources[m] = "a"
		shard.Capacity[m] = 100
	}
	var usage Vector
	usage[Queue] = 90
	samples := []Sample{{At: now.Add(-time.Second), Shard: "a", Usage: usage, Present: AllMetrics}, {At: now, Shard: "a", Usage: usage, Present: AllMetrics}}
	if needed, err := NeedsSQLiteCapacity(now, cfg, []Shard{shard}, samples); err != nil || needed.Needed {
		t.Fatalf("sparse observations: %v %v", needed, err)
	}
	cfg.MaxSampleGap = time.Second
	if needed, err := NeedsSQLiteCapacity(now, cfg, []Shard{shard}, samples); err != nil || !needed.Needed {
		t.Fatalf("gap boundary: %v %v", needed, err)
	}
}

func TestSQLiteCapacityRejectsMissingAndInvalidNonQueueMetrics(t *testing.T) {
	now, cfg, shards, samples, _ := fixturePlan()
	for i := range samples {
		samples[i].Usage[Queue] = 90
	}
	samples[0].Present &^= 1 << CPU
	if d, err := NeedsSQLiteCapacity(now, cfg, shards, samples); !errors.Is(err, ErrMeasurements) || d.Needed {
		t.Fatalf("missing sample metric: %+v %v", d, err)
	}
	samples[0].Present = AllMetrics
	samples[0].Usage[CPU] = math.NaN()
	if d, err := NeedsSQLiteCapacity(now, cfg, shards, samples); !errors.Is(err, ErrMeasurements) || d.Needed {
		t.Fatalf("invalid CPU: %+v %v", d, err)
	}
	samples[0].Usage[CPU] = 90
	shards[0].Capacity[Memory] = 0
	if d, err := NeedsSQLiteCapacity(now, cfg, shards, samples); !errors.Is(err, ErrMeasurements) || d.Needed {
		t.Fatalf("missing capacity: %+v %v", d, err)
	}
}
