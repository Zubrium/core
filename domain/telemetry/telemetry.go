// Package telemetry defines bounded, product-neutral Core diagnostics.
// Values contain no credentials, payloads, identifiers, queries or paths.
package telemetry

import (
	"context"
	"time"
)

type Operation uint8

const (
	ResourceCritical Operation = iota + 1
	ResourceInteractive
	ResourceBackground
	CoordinatorStart
	ResourcePinnedCritical
	ResourcePinnedInteractive
	ResourcePinnedBackground
	ResourceWriterCritical
	ResourceWriterInteractive
	ResourceWriterBackground
)

type Outcome uint8

const (
	Success Outcome = iota + 1
	Overloaded
	Cancelled
	Failed
)

type Event uint8

const (
	CoordinatorFatal Event = iota + 1
	CoordinatorAcknowledgementUnconfirmed
)

// Observer implementations must be concurrency-safe and must not block.
// Start returns a derived context and a span that is ended exactly once.
type Observer interface {
	Observe(context.Context, Operation, Outcome, time.Duration)
	Emit(context.Context, Event, Outcome)
	Start(context.Context, Operation) (context.Context, Span)
}
type Span interface{ End(Outcome) }
