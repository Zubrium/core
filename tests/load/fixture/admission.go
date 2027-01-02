//go:build core_load_harness && core_test_sources

package fixture

import (
	"context"
	"sync/atomic"
	"time"

	core "github.com/Zubrium/core/v3/presentation/lib"
)

// Keep admission measurements independent of cache labels and do not block
// the resource scheduler on logging, aggregation or report I/O.
type admissionStats struct {
	lanes            [3]waitStats
	pinned           [3]waitStats
	writers          [3]waitStats
	starts           waitStats
	fatal, uncertain atomic.Uint64
}

type waitStats struct {
	count, totalNS, over100ms, over250ms, rejected atomic.Uint64
}

func (w *waitStats) record(out core.TelemetryOutcome, elapsed time.Duration) {
	w.count.Add(1)
	w.totalNS.Add(uint64(elapsed))
	if elapsed > 100*time.Millisecond {
		w.over100ms.Add(1)
	}
	if elapsed > 250*time.Millisecond {
		w.over250ms.Add(1)
	}
	if out == core.TelemetryOverloaded {
		w.rejected.Add(1)
	}
}

func (w *waitStats) snapshot() map[string]uint64 {
	return map[string]uint64{"count": w.count.Load(), "total_ns": w.totalNS.Load(), "over_100ms": w.over100ms.Load(), "over_250ms": w.over250ms.Load(), "rejected": w.rejected.Load()}
}

func (a *admissionStats) Observe(_ context.Context, op core.TelemetryOperation, out core.TelemetryOutcome, d time.Duration) {
	switch op {
	case core.TelemetryResourceCritical, core.TelemetryResourceInteractive, core.TelemetryResourceBackground:
		a.lanes[op-core.TelemetryResourceCritical].record(out, d)
	case core.TelemetryResourcePinnedCritical, core.TelemetryResourcePinnedInteractive, core.TelemetryResourcePinnedBackground:
		a.pinned[op-core.TelemetryResourcePinnedCritical].record(out, d)
	case core.TelemetryResourceWriterCritical, core.TelemetryResourceWriterInteractive, core.TelemetryResourceWriterBackground:
		a.writers[op-core.TelemetryResourceWriterCritical].record(out, d)
	case core.TelemetryCoordinatorStart:
		a.starts.record(out, d)
	}
}
func (a *admissionStats) Emit(_ context.Context, event core.TelemetryEvent, _ core.TelemetryOutcome) {
	switch event {
	case core.TelemetryCoordinatorFatal:
		a.fatal.Add(1)
	case core.TelemetryCoordinatorAcknowledgementUnconfirmed:
		a.uncertain.Add(1)
	}
}

type measuredSpan struct {
	stats *admissionStats
	op    core.TelemetryOperation
	start time.Time
}

func (a *admissionStats) Start(ctx context.Context, op core.TelemetryOperation) (context.Context, core.TelemetrySpan) {
	return ctx, measuredSpan{a, op, time.Now()}
}
func (s measuredSpan) End(out core.TelemetryOutcome) {
	s.stats.Observe(context.Background(), s.op, out, time.Since(s.start))
}
func (a *admissionStats) snapshot() map[string]any {
	return map[string]any{"critical": a.lanes[0].snapshot(), "interactive": a.lanes[1].snapshot(), "background": a.lanes[2].snapshot(),
		"writer_critical": a.writers[0].snapshot(), "writer_interactive": a.writers[1].snapshot(), "writer_background": a.writers[2].snapshot(),
		"pinned_critical": a.pinned[0].snapshot(), "pinned_interactive": a.pinned[1].snapshot(), "pinned_background": a.pinned[2].snapshot(),
		"coordinator_start": a.starts.snapshot(), "fatal": a.fatal.Load(), "unconfirmed": a.uncertain.Load()}
}
