package balancing

import (
	"math"
	"sort"
	"time"
)

// CapacityDecision is actionable only before ValidUntil.
type CapacityDecision struct {
	Needed     bool
	ValidUntil time.Time
	// Inventory is populated by the controller after catalog validation.
	Inventory []string
}

// NeedsSQLiteCapacity requires sustained writer-queue pressure on every shard.
// Samples contain non-overlapping shard contributions; this function sums
// contributions that name the same resource. CPU and disk pressure alone
// cannot justify another SQLite writer.
func NeedsSQLiteCapacity(now time.Time, cfg Config, shards []Shard, samples []Sample) (CapacityDecision, error) {
	if now.IsZero() || !cfg.validWindow() || !finite(cfg.HighWatermark) || cfg.HighWatermark <= 0 || len(shards) == 0 {
		return CapacityDecision{}, ErrMeasurements
	}
	byID := map[string]Shard{}
	capacity := map[string]float64{}
	key := func(m Metric, r string) string { return string(rune('A'+m)) + ":" + r }
	for _, s := range shards {
		if s.ID == "" {
			return CapacityDecision{}, ErrMeasurements
		}
		if _, ok := byID[s.ID]; ok {
			return CapacityDecision{}, ErrMeasurements
		}
		byID[s.ID] = s
		for m := Metric(0); m < metricCount; m++ {
			if s.Resources[m] == "" || !finite(s.Capacity[m]) || s.Capacity[m] <= 0 {
				return CapacityDecision{}, ErrMeasurements
			}
			k := key(m, s.Resources[m])
			if c, ok := capacity[k]; ok && c != s.Capacity[m] {
				return CapacityDecision{}, ErrMeasurements
			}
			capacity[k] = s.Capacity[m]
		}
	}
	history := map[string][]Sample{}
	for _, s := range samples {
		if _, ok := byID[s.Shard]; !ok || s.At.IsZero() || s.At.After(now) || s.Present != AllMetrics {
			return CapacityDecision{}, ErrMeasurements
		}
		for m := Metric(0); m < metricCount; m++ {
			if !finite(s.Usage[m]) {
				return CapacityDecision{}, ErrMeasurements
			}
		}
		history[s.Shard] = append(history[s.Shard], s)
	}
	var times []time.Time
	var validUntil time.Time
	windows := map[string][]Sample{}
	for id := range byID {
		h := history[id]
		sort.Slice(h, func(i, j int) bool { return h[i].At.Before(h[j].At) })
		if len(h) < cfg.Window || now.Sub(h[len(h)-1].At) > cfg.MaxSampleAge {
			return CapacityDecision{}, nil
		}
		h = h[len(h)-cfg.Window:]
		if now.Sub(h[0].At) > cfg.MaxSampleAge {
			return CapacityDecision{}, nil
		}
		expiry := h[0].At.Add(cfg.MaxSampleAge)
		if validUntil.IsZero() || expiry.Before(validUntil) {
			validUntil = expiry
		}
		if times == nil {
			times = make([]time.Time, len(h))
			for i := range h {
				times[i] = h[i].At
			}
		}
		if h[len(h)-1].At.Sub(h[0].At) < cfg.MinWindowDuration {
			return CapacityDecision{}, nil
		}
		for i := range h {
			if !h[i].At.Equal(times[i]) || i > 0 && (!h[i].At.After(h[i-1].At) || h[i].At.Sub(h[i-1].At) > cfg.MaxSampleGap) {
				return CapacityDecision{}, nil
			}
		}
		windows[id] = h
	}
	for i := 0; i < cfg.Window; i++ {
		usage := map[string]float64{}
		for id, s := range byID {
			for _, m := range []Metric{LockWait, Queue} {
				k := key(m, s.Resources[m])
				usage[k] += windows[id][i].Usage[m]
				if math.IsInf(usage[k], 0) {
					return CapacityDecision{}, ErrMeasurements
				}
			}
		}
		for _, s := range byID {
			pressure := 0.0
			for _, m := range []Metric{LockWait, Queue} {
				k := key(m, s.Resources[m])
				pressure = math.Max(pressure, usage[k]/capacity[k])
			}
			if pressure < cfg.HighWatermark {
				return CapacityDecision{}, nil
			}
		}
	}
	return CapacityDecision{Needed: true, ValidUntil: validUntil}, nil
}
