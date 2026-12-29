// Package metrics exposes raw process measurements for trusted infrastructure
// adapters. Process measurements are not partition attribution.
package metrics

import (
	"errors"
	"math"
	"time"
)

var ErrUnavailable = errors.New("process measurements unavailable")

// ProcessSample contains cumulative CPU and storage counters and instantaneous
// resident memory. Identity changes when the sampled process is replaced.
type ProcessSample struct {
	Identity                                                  string
	From, To                                                  time.Time
	CPUSeconds                                                float64
	ResidentBytes, ReadBytes, WriteBytes, CancelledWriteBytes uint64
}

// ProcessDelta reports rates between two observations of the same process.
// Memory remains an endpoint observation, not an interval average.
type ProcessDelta struct {
	From, To                                                     time.Time
	CPUSecondsPerSecond, ReadBytesPerSecond, WriteBytesPerSecond float64
	ResidentBytesAtEnd                                           uint64
}

func Delta(a, b ProcessSample) (ProcessDelta, error) {
	if a.Identity == "" || a.Identity != b.Identity || a.From.IsZero() || a.To.Before(a.From) ||
		b.To.Before(b.From) || !b.From.After(a.To) || a.CPUSeconds < 0 ||
		math.IsNaN(a.CPUSeconds) || math.IsNaN(b.CPUSeconds) ||
		math.IsInf(a.CPUSeconds, 0) || math.IsInf(b.CPUSeconds, 0) || b.CPUSeconds < a.CPUSeconds ||
		b.ReadBytes < a.ReadBytes || b.WriteBytes < a.WriteBytes || b.CancelledWriteBytes < a.CancelledWriteBytes {
		return ProcessDelta{}, ErrUnavailable
	}
	seconds := b.To.Sub(a.To).Seconds()
	if seconds <= 0 {
		return ProcessDelta{}, ErrUnavailable
	}
	return ProcessDelta{From: a.To, To: b.To, CPUSecondsPerSecond: (b.CPUSeconds - a.CPUSeconds) / seconds,
		ReadBytesPerSecond:  float64(b.ReadBytes-a.ReadBytes) / seconds,
		WriteBytesPerSecond: float64(b.WriteBytes-a.WriteBytes) / seconds, ResidentBytesAtEnd: b.ResidentBytes}, nil
}
