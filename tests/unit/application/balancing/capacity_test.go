//go:build core_test_sources

package balancing

import (
	"testing"
	"time"
)

func TestSQLiteCapacityRequiresSustainedIndependentWriterPressure(t *testing.T) {
	now := time.Now()
	cfg := Config{Window: 2, MinWindowDuration: 500 * time.Millisecond, MaxSampleGap: 2 * time.Second, MaxSampleAge: time.Minute, HighWatermark: .8}
	shard := func(id string) Shard {
		s := Shard{ID: id}
		for _, m := range []Metric{LockWait, Queue} {
			s.Resources[m] = id
			s.Capacity[m] = 100
		}
		return s
	}
	a, b := shard("a"), shard("b")
	sample := func(id string, at time.Time, pressure float64) Sample {
		s := Sample{Shard: id, At: at}
		s.Usage[LockWait] = pressure
		return s
	}
	samples := []Sample{sample("a", now.Add(-time.Second), 90), sample("a", now, 90), sample("b", now.Add(-time.Second), 90), sample("b", now, 90)}
	yes, err := NeedsSQLiteCapacity(now, cfg, []Shard{a, b}, samples)
	if err != nil || !yes {
		t.Fatalf("sustained %v %v", yes, err)
	}
	samples[0].Usage[LockWait] = 1
	if yes, err = NeedsSQLiteCapacity(now, cfg, []Shard{a, b}, samples); err != nil || yes {
		t.Fatalf("transient %v %v", yes, err)
	}
	samples[0].Usage[LockWait] = 90
	samples[3].At = now.Add(-2 * time.Minute)
	if yes, err = NeedsSQLiteCapacity(now, cfg, []Shard{a, b}, samples); err != nil || yes {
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
	for _, m := range []Metric{LockWait, Queue} {
		shard.Resources[m] = "a"
		shard.Capacity[m] = 100
	}
	var usage Vector
	usage[Queue] = 90
	samples := []Sample{{At: now.Add(-time.Second), Shard: "a", Usage: usage}, {At: now, Shard: "a", Usage: usage}}
	if needed, err := NeedsSQLiteCapacity(now, cfg, []Shard{shard}, samples); err != nil || needed {
		t.Fatalf("short burst: %v %v", needed, err)
	}
	cfg.MinWindowDuration = time.Second
	if needed, err := NeedsSQLiteCapacity(now, cfg, []Shard{shard}, samples); err != nil || !needed {
		t.Fatalf("boundary: %v %v", needed, err)
	}
}

func TestSQLiteCapacityRequiresBoundedSampleGap(t *testing.T) {
	now := time.Now()
	cfg := Config{Window: 2, MinWindowDuration: 500 * time.Millisecond, MaxSampleGap: 500 * time.Millisecond, MaxSampleAge: time.Minute, HighWatermark: .8}
	shard := Shard{ID: "a"}
	for _, m := range []Metric{LockWait, Queue} {
		shard.Resources[m] = "a"
		shard.Capacity[m] = 100
	}
	var usage Vector
	usage[Queue] = 90
	samples := []Sample{{At: now.Add(-time.Second), Shard: "a", Usage: usage}, {At: now, Shard: "a", Usage: usage}}
	if needed, err := NeedsSQLiteCapacity(now, cfg, []Shard{shard}, samples); err != nil || needed {
		t.Fatalf("sparse observations: %v %v", needed, err)
	}
	cfg.MaxSampleGap = time.Second
	if needed, err := NeedsSQLiteCapacity(now, cfg, []Shard{shard}, samples); err != nil || !needed {
		t.Fatalf("gap boundary: %v %v", needed, err)
	}
}
