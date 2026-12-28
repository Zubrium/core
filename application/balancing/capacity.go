package balancing

import (
	"math"
	"sort"
	"time"
)

// NeedsSQLiteCapacity requires sustained writer-queue pressure on every shard.
// Samples contain non-overlapping shard contributions; this function sums
// contributions that name the same resource. CPU and disk pressure alone
// cannot justify another SQLite writer.
func NeedsSQLiteCapacity(now time.Time, cfg Config, shards []Shard, samples []Sample) (bool, error) {
	if now.IsZero() || !cfg.validWindow() || !finite(cfg.HighWatermark) || cfg.HighWatermark <= 0 || len(shards) == 0 {
		return false, ErrMeasurements
	}
	byID := map[string]Shard{}
	capacity := map[string]float64{}
	key := func(m Metric, r string) string { return string(rune('A'+m)) + ":" + r }
	for _, s := range shards {
		if s.ID == "" {
			return false, ErrMeasurements
		}
		if _, ok := byID[s.ID]; ok {
			return false, ErrMeasurements
		}
		byID[s.ID] = s
		for _, m := range []Metric{LockWait, Queue} {
			if s.Resources[m] == "" || !finite(s.Capacity[m]) || s.Capacity[m] <= 0 {
				return false, ErrMeasurements
			}
			k := key(m, s.Resources[m])
			if c, ok := capacity[k]; ok && c != s.Capacity[m] {
				return false, ErrMeasurements
			}
			capacity[k] = s.Capacity[m]
		}
	}
	history := map[string][]Sample{}
	for _, s := range samples {
		if _, ok := byID[s.Shard]; !ok || s.At.IsZero() || s.At.After(now) {
			return false, ErrMeasurements
		}
		for _, m := range []Metric{LockWait, Queue} {
			if !finite(s.Usage[m]) {
				return false, ErrMeasurements
			}
		}
		history[s.Shard] = append(history[s.Shard], s)
	}
	var times []time.Time
	windows := map[string][]Sample{}
	for id := range byID {
		h := history[id]
		sort.Slice(h, func(i, j int) bool { return h[i].At.Before(h[j].At) })
		if len(h) < cfg.Window || now.Sub(h[len(h)-1].At) > cfg.MaxSampleAge {
			return false, nil
		}
		h = h[len(h)-cfg.Window:]
		if now.Sub(h[0].At) > cfg.MaxSampleAge {
			return false, nil
		}
		if times == nil {
			times = make([]time.Time, len(h))
			for i := range h {
				times[i] = h[i].At
			}
		}
		if h[len(h)-1].At.Sub(h[0].At) < cfg.MinWindowDuration {
			return false, nil
		}
		for i := range h {
			if !h[i].At.Equal(times[i]) || i > 0 && (!h[i].At.After(h[i-1].At) || h[i].At.Sub(h[i-1].At) > cfg.MaxSampleGap) {
				return false, nil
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
					return false, ErrMeasurements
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
				return false, nil
			}
		}
	}
	return true, nil
}
