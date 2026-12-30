// Package measurements records bounded, payload-free observations for trusted
// balancing adapters. It does not infer physical resource usage.
package measurements

import (
	"errors"
	"math"
	"sync"
	"time"

	"github.com/Zubrium/core/v3/application/routing"
)

var ErrIncomplete = errors.New("operation observation window incomplete")

// Series identifies an owner and, when known, its partition.
type Series struct {
	Module, Namespace, Shard string
	Partition                uint32
	PartitionKnown           bool
	Generation               uint64
}

type Total struct {
	Count   uint64
	Elapsed time.Duration
}

type bucket struct {
	id             int64
	used, overflow bool
	series         map[Series]Total
}

// AttemptRecorder stores completion-time buckets. Reads require whole,
// completed buckets within retention. Overflow fails closed.
type AttemptRecorder struct {
	mu                     sync.Mutex
	width                  time.Duration
	maxSeries              int
	buckets                []bucket
	now                    func() time.Time
	started, stopped, last int64
	invalid                bool
}

func NewAttemptRecorder(width time.Duration, buckets, maxSeries int) (*AttemptRecorder, error) {
	if width <= 0 || buckets < 2 || maxSeries < 1 {
		return nil, ErrIncomplete
	}
	return &AttemptRecorder{width: width, maxSeries: maxSeries, buckets: make([]bucket, buckets), now: time.Now}, nil
}

// Start must be called after installing the recorder on the directory. Only
// complete buckets beginning after Start are readable.
func (r *AttemptRecorder) Start() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.started != 0 || r.stopped != 0 {
		return ErrIncomplete
	}
	r.started = r.now().UnixNano()
	if r.started <= 0 {
		r.invalid = true
		return ErrIncomplete
	}
	r.last = r.started
	return nil
}

// Stop freezes the observation window. The recorder cannot be restarted.
func (r *AttemptRecorder) Stop() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.started != 0 && r.stopped == 0 {
		r.stopped = r.now().UnixNano()
		if r.stopped < r.last {
			r.invalid = true
		}
	}
}

func (r *AttemptRecorder) ObserveAttempt(a routing.Attempt) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now().UnixNano()
	if r.started == 0 || r.stopped != 0 {
		return
	}
	if now < r.last || a.Elapsed < 0 || a.Module == "" || a.Namespace == "" || a.Shard == "" || a.Generation == 0 {
		r.invalid = true
		return
	}
	r.last = now
	id := now / int64(r.width)
	b := &r.buckets[id%int64(len(r.buckets))]
	if !b.used || b.id != id {
		*b = bucket{id: id, used: true, series: make(map[Series]Total)}
	}
	key := Series{a.Module, a.Namespace, a.Shard, a.Partition, a.PartitionKnown, a.Generation}
	t, ok := b.series[key]
	if !ok && len(b.series) >= r.maxSeries || t.Count == math.MaxUint64 || int64(t.Elapsed) > math.MaxInt64-int64(a.Elapsed) {
		b.overflow = true
		return
	}
	t.Count++
	t.Elapsed += a.Elapsed
	b.series[key] = t
}

// Read returns independent totals for [from,to). Unattributed calls remain
// explicitly marked and must not be assigned to an individual partition.
func (r *AttemptRecorder) Read(from, to time.Time) (map[Series]Total, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	start, end, width := from.UnixNano(), to.UnixNano(), int64(r.width)
	now := r.now().UnixNano()
	if now < r.last || r.stopped != 0 && now < r.stopped {
		r.invalid = true
	}
	// No buckets can be overwritten after Stop. Retention is relative to the
	// last active bucket, while wall-clock rollback is still rejected.
	retentionAt := now
	if r.stopped != 0 {
		retentionAt = r.stopped
	}
	if r.invalid || r.started == 0 || start < r.started || end <= start || start%width != 0 || end%width != 0 || end > retentionAt/width*width || (end-start)/width > int64(len(r.buckets)) {
		return nil, ErrIncomplete
	}
	r.last = now
	// The current bucket may already have overwritten the oldest slot.
	if start/width < retentionAt/width-int64(len(r.buckets))+1 {
		return nil, ErrIncomplete
	}
	out := make(map[Series]Total)
	for id := start / width; id < end/width; id++ {
		b := &r.buckets[id%int64(len(r.buckets))]
		if b.used && b.id > id {
			return nil, ErrIncomplete
		}
		// A bucket without calls is zero only inside the continuous active
		// interval and retention range checked above.
		if !b.used || b.id < id {
			continue
		}
		if b.overflow {
			return nil, ErrIncomplete
		}
		for key, value := range b.series {
			t := out[key]
			if math.MaxUint64-t.Count < value.Count || int64(t.Elapsed) > math.MaxInt64-int64(value.Elapsed) {
				return nil, ErrIncomplete
			}
			t.Count += value.Count
			t.Elapsed += value.Elapsed
			out[key] = t
		}
	}
	return out, nil
}

var _ routing.OperationObserver = (*AttemptRecorder)(nil)
