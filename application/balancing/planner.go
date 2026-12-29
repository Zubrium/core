// Package balancing proposes partition moves from sustained measurements.
// It does not change placement. The migration workflow must revalidate the
// generation, resources and operator policy before executing a proposal.
package balancing

import (
	"errors"
	"math"
	"sort"
	"time"
)

var ErrMeasurements = errors.New("invalid balancing measurements")

type Metric uint8

const (
	Requests Metric = iota
	CPU
	Memory
	DataBytes
	DiskIO
	Latency
	LockWait
	Queue
	metricCount
)

type Vector [metricCount]float64

type MetricMask uint16

const AllMetrics MetricMask = (1 << metricCount) - 1

// Resource identifies the physical resource shared by shards for each metric.
// Moving data between shards on the same resource does not relieve it.
type Shard struct {
	ID        string
	Resources [metricCount]string
	Capacity  Vector
}
type Sample struct {
	At      time.Time
	Shard   string
	Usage   Vector
	Present MetricMask
}
type Partition struct {
	Namespace  string
	ID         uint32
	Owner      string
	Generation int64
	Demand     Vector
	Present    MetricMask
	LastMoved  time.Time
}
type Config struct {
	Window            int
	MinWindowDuration time.Duration
	MaxSampleGap      time.Duration
	MaxSampleAge      time.Duration
	Cooldown          time.Duration
	HighWatermark     float64
	MinImprovement    float64
}
type Proposal struct {
	Namespace      string
	Partition      uint32
	Generation     int64
	Source, Target string
	Before, After  float64
	// ValidUntil is the earliest expiry of the samples used by the proposal.
	ValidUntil time.Time
}

func finite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0 }

// validWindow requires an explicit attainable observation span and sampling gap.
func (c Config) validWindow() bool {
	if c.Window < 2 || c.MaxSampleAge <= 0 || c.MinWindowDuration <= 0 || c.MaxSampleGap <= 0 ||
		c.MinWindowDuration > c.MaxSampleAge || c.MaxSampleGap > c.MaxSampleAge {
		return false
	}
	requiredIntervals := 1 + (int64(c.MinWindowDuration)-1)/int64(c.MaxSampleGap)
	return requiredIntervals <= int64(c.Window-1)
}

// Plan uses the minimum observed pressure over the window to reject transient
// overload. Forecasts use the latest sample. Latency and lock-wait demand are
// estimates supplied by the measurement adapter, in the same units as capacity.
func Plan(now time.Time, cfg Config, shards []Shard, samples []Sample, partitions []Partition) (*Proposal, error) {
	if now.IsZero() || !cfg.validWindow() || cfg.Cooldown < 0 ||
		!finite(cfg.HighWatermark) || cfg.HighWatermark <= 0 || !finite(cfg.MinImprovement) || cfg.MinImprovement <= 0 {
		return nil, ErrMeasurements
	}
	byID := map[string]Shard{}
	capacity := map[string]float64{}
	resourceKey := func(m Metric, id string) string { return string(rune('A'+m)) + ":" + id }
	for _, s := range shards {
		if s.ID == "" {
			return nil, ErrMeasurements
		}
		if _, ok := byID[s.ID]; ok {
			return nil, ErrMeasurements
		}
		byID[s.ID] = s
		for m := Metric(0); m < metricCount; m++ {
			if s.Resources[m] == "" || !finite(s.Capacity[m]) || s.Capacity[m] <= 0 {
				return nil, ErrMeasurements
			}
			k := resourceKey(m, s.Resources[m])
			if c, ok := capacity[k]; ok && c != s.Capacity[m] {
				return nil, ErrMeasurements
			}
			capacity[k] = s.Capacity[m]
		}
	}
	history := map[string][]Sample{}
	for _, s := range samples {
		if _, ok := byID[s.Shard]; !ok || s.At.IsZero() || s.At.After(now) || s.Present != AllMetrics {
			return nil, ErrMeasurements
		}
		for _, v := range s.Usage {
			if !finite(v) {
				return nil, ErrMeasurements
			}
		}
		history[s.Shard] = append(history[s.Shard], s)
	}
	if len(byID) < 2 {
		return nil, nil
	}
	var times []time.Time
	var validUntil time.Time
	windows := make(map[string][]Sample, len(byID))
	for id := range byID {
		h := history[id]
		sort.Slice(h, func(i, j int) bool { return h[i].At.Before(h[j].At) })
		if len(h) < cfg.Window || now.Sub(h[len(h)-1].At) > cfg.MaxSampleAge {
			return nil, nil
		}
		h = h[len(h)-cfg.Window:]
		// Every sample used to establish sustained pressure must be fresh.
		if now.Sub(h[0].At) > cfg.MaxSampleAge {
			return nil, nil
		}
		expiry := h[0].At.Add(cfg.MaxSampleAge)
		if validUntil.IsZero() || expiry.Before(validUntil) {
			validUntil = expiry
		}
		if h[len(h)-1].At.Sub(h[0].At) < cfg.MinWindowDuration {
			return nil, nil
		}
		for i := 1; i < len(h); i++ {
			if !h[i].At.After(h[i-1].At) {
				return nil, ErrMeasurements
			}
			if h[i].At.Sub(h[i-1].At) > cfg.MaxSampleGap {
				return nil, nil
			}
		}
		if times == nil {
			times = make([]time.Time, len(h))
			for i := range h {
				times[i] = h[i].At
			}
		} else {
			for i := range h {
				if !h[i].At.Equal(times[i]) {
					return nil, nil
				}
			}
		}
		windows[id] = h
	}
	observations := make([]map[string]float64, cfg.Window)
	for i := range observations {
		observations[i] = map[string]float64{}
		for id, shard := range byID {
			for m := Metric(0); m < metricCount; m++ {
				k := resourceKey(m, shard.Resources[m])
				observations[i][k] += windows[id][i].Usage[m]
				if !finite(observations[i][k]) {
					return nil, ErrMeasurements
				}
			}
		}
	}
	usage := observations[len(observations)-1]
	sustained := map[string]bool{}
	for id, shard := range byID {
		sustained[id] = true
		for _, observed := range observations {
			peak := 0.0
			for m := Metric(0); m < metricCount; m++ {
				k := resourceKey(m, shard.Resources[m])
				peak = math.Max(peak, observed[k]/capacity[k])
			}
			if peak < cfg.HighWatermark {
				sustained[id] = false
			}
		}
	}
	pressure := func(u map[string]float64) float64 {
		peak := 0.0
		for k, v := range u {
			peak = math.Max(peak, v/capacity[k])
		}
		return peak
	}
	before := pressure(usage)
	var best *Proposal
	seen := map[struct {
		ns string
		id uint32
	}]bool{}
	demandBySource := make(map[string]Vector)
	for _, p := range partitions {
		src, ok := byID[p.Owner]
		key := struct {
			ns string
			id uint32
		}{p.Namespace, p.ID}
		if !ok || p.Namespace == "" || p.Generation <= 0 || p.Present != AllMetrics || seen[key] || p.LastMoved.After(now) {
			return nil, ErrMeasurements
		}
		seen[key] = true
		latest := windows[p.Owner][cfg.Window-1]
		assigned := demandBySource[p.Owner]
		for metric, v := range p.Demand {
			// Shared resource totals contain other shards. A partition cannot
			// account for more than its own source shard contribution. The
			// sum of its partitions must also fit that contribution.
			assigned[metric] += v
			if !finite(v) || !finite(assigned[metric]) || assigned[metric] > latest.Usage[metric] {
				return nil, ErrMeasurements
			}
		}
		demandBySource[p.Owner] = assigned
		if !sustained[p.Owner] || !p.LastMoved.IsZero() && now.Sub(p.LastMoved) < cfg.Cooldown {
			continue
		}
		for _, dst := range shards {
			if dst.ID == src.ID {
				continue
			}
			projected := make(map[string]float64, len(usage))
			for k, v := range usage {
				projected[k] = v
			}
			valid := true
			for m := Metric(0); m < metricCount; m++ {
				a, b := resourceKey(m, src.Resources[m]), resourceKey(m, dst.Resources[m])
				if a == b {
					if projected[b] > capacity[b] {
						valid = false
						break
					}
					continue
				}
				if projected[a] < p.Demand[m] {
					valid = false
					break
				}
				projected[a] -= p.Demand[m]
				projected[b] += p.Demand[m]
				if !finite(projected[b]) || projected[b] > capacity[b] {
					valid = false
					break
				}
			}
			if !valid {
				continue
			}
			after := pressure(projected)
			if before-after < cfg.MinImprovement {
				continue
			}
			candidate := Proposal{Namespace: p.Namespace, Partition: p.ID, Generation: p.Generation, Source: src.ID, Target: dst.ID, Before: before, After: after, ValidUntil: validUntil}
			if best == nil || after < best.After || after == best.After && (candidate.Namespace < best.Namespace ||
				candidate.Namespace == best.Namespace && (candidate.Partition < best.Partition || candidate.Partition == best.Partition && candidate.Target < best.Target)) {
				best = &candidate
			}
		}
	}
	return best, nil
}
