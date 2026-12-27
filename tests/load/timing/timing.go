//go:build core_load_harness && core_test_sources

// Package timing aggregates durations in the test-only SQLite overlay.
package timing

import (
	"sync/atomic"
	"time"
)

type Timer struct {
	count, total, max, slow, high, tail atomic.Uint64
}

func (t *Timer) Start() func() {
	start := time.Now()
	return func() { t.record(time.Since(start)) }
}

func (t *Timer) record(d time.Duration) {
	ns := uint64(d)
	t.count.Add(1)
	t.total.Add(ns)
	for v := t.max.Load(); ns > v; v = t.max.Load() {
		if t.max.CompareAndSwap(v, ns) {
			break
		}
	}
	if d > 10*time.Millisecond {
		t.slow.Add(1)
	}
	if d > 100*time.Millisecond {
		t.high.Add(1)
	}
	if d > 250*time.Millisecond {
		t.tail.Add(1)
	}
}

var Writer, Begin, Exec, Row, Commit, Put, FileSync, DirSync Timer

func Snapshot() map[string]map[string]uint64 {
	out := make(map[string]map[string]uint64)
	for name, t := range map[string]*Timer{"writer": &Writer, "begin": &Begin, "exec": &Exec, "row": &Row, "commit": &Commit, "put": &Put, "file_sync": &FileSync, "dir_sync": &DirSync} {
		out[name] = map[string]uint64{"count": t.count.Load(), "total_ns": t.total.Load(), "max_ns": t.max.Load(), "over_10ms": t.slow.Load(), "over_100ms": t.high.Load(), "over_250ms": t.tail.Load()}
	}
	return out
}
