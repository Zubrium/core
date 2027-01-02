// Package resource bounds Core work across priority classes.
package resource

import (
	"context"
	"errors"
	"fmt"
	"github.com/Zubrium/core/v3/domain/telemetry"
	"sync"
	"time"
)

var (
	ErrInvalid      = errors.New("invalid resource configuration")
	ErrOverloaded   = errors.New("core resource queue is full or timed out")
	ErrQueueFull    = fmt.Errorf("%w: queue capacity exhausted", ErrOverloaded)
	ErrQueueTimeout = fmt.Errorf("%w: queue wait expired", ErrOverloaded)
	ErrClosed       = errors.New("core resource manager is closed")
)

type Class uint8

const (
	Critical Class = iota
	Interactive
	Background
	classCount
)

// Lane bounds active work and waiting requests. Reserved slots cannot be used
// by other classes. All remaining slots are shared.
type Lane struct {
	MaxConcurrent int
	Reserved      int
	Queue         int
	Wait          time.Duration
}
type Config struct {
	Total, PinnedConnections          int
	Critical, Interactive, Background Lane
}
type waiter struct {
	ready    chan struct{}
	ctx      context.Context
	deadline time.Time
	failure  error
	granted  bool
}
type Manager struct {
	observer           telemetry.Observer
	mu                 sync.Mutex
	lanes              [classCount]Lane
	active             [classCount]int
	admitted, rejected [classCount]uint64
	waited             [classCount]time.Duration
	queues             [classCount][]*waiter
	total, used, turn  int
	closed             bool
	pinned             *Manager
}

// Critical and interactive work receive more turns for shared capacity.
// Background work retains its reservation and a turn in every cycle.
var schedule = [...]Class{Critical, Interactive, Critical, Background, Interactive}

func New(cfg Config) (*Manager, error) {
	lanes := [classCount]Lane{cfg.Critical, cfg.Interactive, cfg.Background}
	if cfg.Total < 1 || cfg.PinnedConnections < 0 || cfg.PinnedConnections > cfg.Total {
		return nil, ErrInvalid
	}
	reserved := 0
	for _, l := range lanes {
		if l.MaxConcurrent < 1 || l.MaxConcurrent > cfg.Total || l.Reserved < 0 || l.Reserved > l.MaxConcurrent ||
			l.Queue < 0 || l.Wait <= 0 || l.Reserved > cfg.Total-reserved {
			return nil, ErrInvalid
		}
		reserved += l.Reserved
	}
	if cfg.Critical.Reserved < 1 || cfg.Interactive.Reserved < 1 ||
		(cfg.Background.Reserved == 0 && reserved == cfg.Total) {
		return nil, ErrInvalid
	}
	m := &Manager{lanes: lanes, total: cfg.Total}
	if cfg.PinnedConnections > 0 {
		// Pinned connections have their own bounded, weighted queue. SQL work
		// on those connections still acquires the ordinary admission budget.
		for i := range lanes {
			lanes[i].Reserved = 0
			if lanes[i].MaxConcurrent > cfg.PinnedConnections {
				lanes[i].MaxConcurrent = cfg.PinnedConnections
			}
		}
		m.pinned = &Manager{lanes: lanes, total: cfg.PinnedConnections}
	}
	return m, nil
}

// AcquirePinned reserves a physical connection for an external-I/O lifetime.
// Its caller must acquire ordinary admission separately for SQL operations.
func (m *Manager) AcquirePinned(ctx context.Context, c Class) (release func(), result error) {
	if m == nil || m.pinned == nil {
		return nil, ErrInvalid
	}
	if m.observer != nil && ctx != nil && c < classCount {
		start := time.Now()
		defer func() {
			m.observeAcquire(ctx, telemetry.ResourcePinnedCritical+telemetry.Operation(c), result, time.Since(start))
		}()
	}
	return m.pinned.Acquire(ctx, c)
}

func (m *Manager) observeAcquire(ctx context.Context, op telemetry.Operation, err error, elapsed time.Duration) {
	outcome := telemetry.Success
	switch {
	case errors.Is(err, ErrOverloaded):
		outcome = telemetry.Overloaded
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		outcome = telemetry.Cancelled
	case err != nil:
		outcome = telemetry.Failed
	}
	m.observer.Observe(ctx, op, outcome, elapsed)
}

func (m *Manager) eligible(c Class) bool {
	if m.used >= m.total || m.active[c] >= m.lanes[c].MaxConcurrent {
		return false
	}
	free := m.total - m.used - 1
	for other := Class(0); other < classCount; other++ {
		if other != c && m.active[other] < m.lanes[other].Reserved {
			free -= m.lanes[other].Reserved - m.active[other]
		}
	}
	return free >= 0
}

// dispatch grants queued requests in weighted round-robin order.
func (m *Manager) dispatch() {
	for {
		found := false
		for n := 0; n < len(schedule); n++ {
			c := schedule[m.turn]
			m.turn = (m.turn + 1) % len(schedule)
			if len(m.queues[c]) == 0 {
				continue
			}
			w := m.queues[c][0]
			if err := w.ctx.Err(); err != nil {
				w.failure = err
			} else if !time.Now().Before(w.deadline) {
				w.failure = ErrQueueTimeout
			}
			if w.failure == nil && !m.eligible(c) {
				continue
			}
			m.queues[c][0] = nil
			m.queues[c] = m.queues[c][1:]
			if w.failure != nil {
				close(w.ready)
				found = true
				break
			}
			m.active[c]++
			m.used++
			w.granted = true
			close(w.ready)
			found = true
			break
		}
		if !found {
			return
		}
	}
}
func (m *Manager) release(c Class) {
	m.mu.Lock()
	m.active[c]--
	m.used--
	if !m.closed {
		m.dispatch()
	}
	m.mu.Unlock()
}
func (m *Manager) lease(c Class) func() {
	var once sync.Once
	return func() { once.Do(func() { m.release(c) }) }
}

// NewObserved attaches an optional diagnostics sink before the manager is used.
func NewObserved(cfg Config, observer telemetry.Observer) (*Manager, error) {
	m, err := New(cfg)
	if err != nil {
		return nil, err
	}
	m.observer = observer
	return m, nil
}

func (m *Manager) Acquire(ctx context.Context, c Class) (release func(), result error) {
	if m != nil && m.observer != nil && ctx != nil && c < classCount {
		start := time.Now()
		defer func() {
			m.observeAcquire(ctx, telemetry.ResourceCritical+telemetry.Operation(c), result, time.Since(start))
		}()
	}
	return m.acquire(ctx, c)
}

func (m *Manager) acquire(ctx context.Context, c Class) (func(), error) {
	if m == nil || ctx == nil || c >= classCount {
		return nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		m.mu.Unlock()
		return nil, err
	}
	m.dispatch()
	if err := ctx.Err(); err != nil {
		m.mu.Unlock()
		return nil, err
	}
	if len(m.queues[c]) == 0 && m.eligible(c) {
		m.active[c]++
		m.used++
		m.admitted[c]++
		m.mu.Unlock()
		return m.lease(c), nil
	}
	if len(m.queues[c]) >= m.lanes[c].Queue {
		m.rejected[c]++
		m.mu.Unlock()
		return nil, ErrQueueFull
	}
	queuedAt := time.Now()
	deadline := queuedAt.Add(m.lanes[c].Wait)
	w := &waiter{ready: make(chan struct{}), ctx: ctx, deadline: deadline}
	m.queues[c] = append(m.queues[c], w)
	m.dispatch()
	m.mu.Unlock()
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	var failure error
	select {
	case <-w.ready:
	case <-ctx.Done():
		failure = ctx.Err()
	case <-timer.C:
		failure = ErrQueueTimeout
	}
	m.mu.Lock()
	// The ready signal and cancellation can both be ready. Recheck under
	// the lock before transferring ownership of the permit to the caller.
	if err := ctx.Err(); err != nil {
		failure = err
	} else if w.failure != nil {
		failure = w.failure
	} else if !time.Now().Before(deadline) {
		failure = ErrQueueTimeout
	}
	m.waited[c] += time.Since(queuedAt)
	if errors.Is(failure, ErrOverloaded) {
		m.rejected[c]++
	}
	if w.granted {
		if failure != nil {
			m.active[c]--
			m.used--
			if !m.closed {
				m.dispatch()
			}
			m.mu.Unlock()
			return nil, failure
		}
		m.admitted[c]++
		m.mu.Unlock()
		return m.lease(c), nil
	}
	// A shutdown closes the channel without granting the request.
	for i, queued := range m.queues[c] {
		if queued == w {
			copy(m.queues[c][i:], m.queues[c][i+1:])
			m.queues[c][len(m.queues[c])-1] = nil
			m.queues[c] = m.queues[c][:len(m.queues[c])-1]
			break
		}
	}
	if m.closed {
		failure = ErrClosed
	} else {
		m.dispatch()
	}
	m.mu.Unlock()
	if failure == nil {
		failure = ErrClosed
	}
	return nil, failure
}

// Close rejects new work and wakes all queued callers. Existing leases can
// still be released safely.
func (m *Manager) Close() {
	if m == nil {
		return
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	for c := range m.queues {
		for _, w := range m.queues[c] {
			close(w.ready)
		}
		m.queues[c] = nil
	}
	m.pinned.Close()
	m.mu.Unlock()
}

type classKey struct{}

// WithClass labels an internal operation before it reaches the resource gate.
func WithClass(ctx context.Context, class Class) context.Context {
	if ctx == nil {
		return nil
	}
	return context.WithValue(ctx, classKey{}, class)
}
func ClassOf(ctx context.Context) Class {
	if ctx != nil {
		if c, ok := ctx.Value(classKey{}).(Class); ok {
			return c
		}
	}
	return Interactive
}

// NewSerial uses the configured queue and wait bounds for a single
// non-preemptible writer. The weighted scheduler selects the next writer.
func NewSerial(cfg Config) (*Manager, error) {
	return NewSerialObserved(cfg, nil)
}

// writerObserver translates the serial manager's ordinary admission events.
// The normal SQL admission path does not need to distinguish writer managers.
type writerObserver struct{ telemetry.Observer }

func (o writerObserver) Observe(ctx context.Context, op telemetry.Operation, outcome telemetry.Outcome, elapsed time.Duration) {
	if op >= telemetry.ResourceCritical && op <= telemetry.ResourceBackground {
		op = telemetry.ResourceWriterCritical + op - telemetry.ResourceCritical
	}
	o.Observer.Observe(ctx, op, outcome, elapsed)
}

// NewSerialObserved reports writer admission separately from ordinary SQL
// admission. The observer must not block.
func NewSerialObserved(cfg Config, observer telemetry.Observer) (*Manager, error) {
	validated, err := New(cfg)
	if err != nil {
		return nil, err
	}
	validated.Close()
	lanes := [classCount]Lane{cfg.Critical, cfg.Interactive, cfg.Background}
	for i := range lanes {
		lanes[i].MaxConcurrent = 1
		lanes[i].Reserved = 0
	}
	if observer != nil {
		observer = writerObserver{observer}
	}
	return &Manager{lanes: lanes, total: 1, observer: observer}, nil
}

// LaneStats is a point-in-time view. Counters start at manager creation.
// Rejected counts capacity and queue timeout refusals, excluding cancellation.
type LaneStats struct {
	Lane     string `json:"lane"`
	Active   int    `json:"active"`
	Queued   int    `json:"queued"`
	Limit    int    `json:"limit"`
	Admitted uint64 `json:"admitted"`
	Rejected uint64 `json:"rejected"`
	WaitMS   int64  `json:"wait_ms"`
}

func (m *Manager) Snapshot() []LaneStats {
	m.mu.Lock()
	out := make([]LaneStats, classCount)
	for i, name := range [...]string{"critical", "interactive", "background"} {
		out[i] = LaneStats{Lane: name, Active: m.active[i], Queued: len(m.queues[i]), Limit: m.lanes[i].MaxConcurrent, Admitted: m.admitted[i], Rejected: m.rejected[i], WaitMS: m.waited[i].Milliseconds()}
	}
	m.mu.Unlock()
	if m.pinned != nil {
		for _, lane := range m.pinned.Snapshot() {
			lane.Lane = "pinned_" + lane.Lane
			out = append(out, lane)
		}
	}
	return out
}
