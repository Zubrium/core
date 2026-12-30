//go:build core_load_harness && core_test_sources

package main

import "testing"

func TestTimingDiagnostics(t *testing.T) {
	if got := timingPercentiles(nil); got != nil {
		t.Fatalf("empty samples: %v", got)
	}
	got := timingPercentiles([]int64{4000, 1000, 3000, 2000})
	if got["p50_ms"] != 2 || got["p95_ms"] != 3 || got["p99_ms"] != 3 {
		t.Fatalf("percentiles: %v", got)
	}
	delta := counterDelta(map[string]int64{"ok": 3, "reset": 7, "missing": 1}, map[string]int64{"ok": 8, "reset": 2, "new": 4})
	if len(delta) != 1 || delta["ok"] != 5 {
		t.Fatalf("counter delta: %v", delta)
	}
}
