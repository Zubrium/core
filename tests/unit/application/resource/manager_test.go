//go:build core_test_sources

package resource

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/domain/telemetry"
)

type acquireObservation struct {
	op      telemetry.Operation
	outcome telemetry.Outcome
}

type acquireObserver struct{ events chan acquireObservation }

func (o acquireObserver) Observe(_ context.Context, op telemetry.Operation, outcome telemetry.Outcome, _ time.Duration) {
	o.events <- acquireObservation{op, outcome}
}
func (acquireObserver) Emit(context.Context, telemetry.Event, telemetry.Outcome) {}
func (acquireObserver) Start(ctx context.Context, _ telemetry.Operation) (context.Context, telemetry.Span) {
	return ctx, nil
}

func TestPinnedAdmissionObservationsAreSeparate(t *testing.T) {
	cfg := testConfig()
	cfg.PinnedConnections = 1
	cfg.Interactive.Queue = 0
	observer := acquireObserver{make(chan acquireObservation, 4)}
	m, err := NewObserved(cfg, observer)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	release, err := m.AcquirePinned(t.Context(), Interactive)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if _, err := m.AcquirePinned(t.Context(), Interactive); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("pinned overflow: %v", err)
	}
	ordinary, err := m.Acquire(t.Context(), Interactive)
	if err != nil {
		t.Fatal(err)
	}
	ordinary()
	for _, want := range []acquireObservation{
		{telemetry.ResourcePinnedInteractive, telemetry.Success},
		{telemetry.ResourcePinnedInteractive, telemetry.Overloaded},
		{telemetry.ResourceInteractive, telemetry.Success},
	} {
		if got := <-observer.events; got != want {
			t.Fatalf("observation=%+v want=%+v", got, want)
		}
	}
}

func TestPinnedAdmissionCancellationIsObserved(t *testing.T) {
	cfg := testConfig()
	cfg.PinnedConnections = 1
	observer := acquireObserver{make(chan acquireObservation, 4)}
	m, err := NewObserved(cfg, observer)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	release, err := m.AcquirePinned(t.Context(), Interactive)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	<-observer.events
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		r, err := m.AcquirePinned(ctx, Interactive)
		if err == nil {
			r()
		}
		done <- err
	}()
	waitQueued(t, m.pinned, Interactive, 1)
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
	if got := <-observer.events; got != (acquireObservation{telemetry.ResourcePinnedInteractive, telemetry.Cancelled}) {
		t.Fatalf("observation: %+v", got)
	}
	release()
	next, err := m.AcquirePinned(t.Context(), Interactive)
	if err != nil {
		t.Fatal(err)
	}
	next()
	if got := <-observer.events; got != (acquireObservation{telemetry.ResourcePinnedInteractive, telemetry.Success}) {
		t.Fatalf("reacquisition: %+v", got)
	}
}

func testConfig() Config {
	lane := Lane{MaxConcurrent: 3, Reserved: 1, Queue: 2, Wait: time.Second}
	return Config{Total: 3, Critical: lane, Interactive: lane, Background: Lane{MaxConcurrent: 2, Queue: 2, Wait: time.Second}}
}

func TestPinnedAdmissionCancellationAndClose(t *testing.T) {
	cfg := testConfig()
	cfg.PinnedConnections = 1
	m, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	release, err := m.AcquirePinned(t.Context(), Interactive)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	result := make(chan error, 1)
	go func() {
		r, e := m.AcquirePinned(ctx, Interactive)
		if e == nil {
			r()
		}
		result <- e
	}()
	waitQueued(t, m.pinned, Interactive, 1)
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
	go func() {
		r, e := m.AcquirePinned(t.Context(), Interactive)
		if e == nil {
			r()
		}
		result <- e
	}()
	waitQueued(t, m.pinned, Interactive, 1)
	m.Close()
	if err := <-result; !errors.Is(err, ErrClosed) {
		t.Fatalf("close: %v", err)
	}
	release()
	release()
}
func waitQueued(t *testing.T, m *Manager, c Class, n int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for {
		m.mu.Lock()
		size := len(m.queues[c])
		m.mu.Unlock()
		if size == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("queue %d: got %d want %d", c, size, n)
		}
		time.Sleep(time.Millisecond)
	}
}
func TestResourceReservationsCancellationAndShutdown(t *testing.T) {
	m, err := New(testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	ctx := context.Background()
	background, err := m.Acquire(ctx, Background)
	if err != nil {
		t.Fatal(err)
	}
	critical, err := m.Acquire(ctx, Critical)
	if err != nil {
		t.Fatal(err)
	}
	interactive, err := m.Acquire(ctx, Interactive)
	if err != nil {
		t.Fatal(err)
	}
	defer background()
	defer critical()
	defer interactive()
	cancelled, cancel := context.WithCancel(ctx)
	result := make(chan error, 1)
	go func() {
		release, e := m.Acquire(cancelled, Background)
		if e == nil {
			release()
		}
		result <- e
	}()
	waitQueued(t, m, Background, 1)
	cancel()
	if err = <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
	go func() {
		release, e := m.Acquire(ctx, Critical)
		if e == nil {
			release()
		}
		result <- e
	}()
	waitQueued(t, m, Critical, 1)
	m.Close()
	if err = <-result; !errors.Is(err, ErrClosed) {
		t.Fatalf("shutdown: %v", err)
	}
	if _, err = m.Acquire(ctx, Interactive); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed: %v", err)
	}
}
func TestResourceQueueLimitsAndTimeout(t *testing.T) {
	cfg := testConfig()
	cfg.Critical.Queue = 1
	cfg.Critical.Wait = 30 * time.Millisecond
	m, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	ctx := context.Background()
	var releases []func()
	for i := 0; i < 1; i++ {
		r, e := m.Acquire(ctx, Critical)
		if e != nil {
			t.Fatal(e)
		}
		releases = append(releases, r)
	}
	// Critical can use shared capacity but cannot consume the interactive reservation.
	r, e := m.Acquire(ctx, Critical)
	if e != nil {
		t.Fatal(e)
	}
	releases = append(releases, r)
	defer func() {
		for _, release := range releases {
			release()
		}
	}()
	result := make(chan error, 1)
	go func() {
		release, e := m.Acquire(ctx, Critical)
		if e == nil {
			release()
		}
		result <- e
	}()
	waitQueued(t, m, Critical, 1)
	if _, err = m.Acquire(ctx, Critical); !errors.Is(err, ErrOverloaded) || !errors.Is(err, ErrQueueFull) {
		t.Fatalf("queue overflow: %v", err)
	}
	if err = <-result; !errors.Is(err, ErrOverloaded) || !errors.Is(err, ErrQueueTimeout) {
		t.Fatalf("timeout: %v", err)
	}
}
func TestResourceConfigRejectsMissingReservations(t *testing.T) {
	cfg := testConfig()
	cfg.Critical.Reserved = 0
	if _, err := New(cfg); !errors.Is(err, ErrInvalid) {
		t.Fatalf("critical: %v", err)
	}
	cfg = testConfig()
	cfg.Total = 2
	if _, err := New(cfg); !errors.Is(err, ErrInvalid) {
		t.Fatalf("total: %v", err)
	}
}

func TestManagerOperatorSnapshot(t *testing.T) {
	cfg := testConfig()
	cfg.Background.Queue = 1
	m, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	held, err := m.Acquire(t.Context(), Background)
	if err != nil {
		t.Fatal(err)
	}
	defer held()
	done := make(chan error, 1)
	go func() {
		release, err := m.Acquire(t.Context(), Background)
		if err == nil {
			release()
		}
		done <- err
	}()
	waitQueued(t, m, Background, 1)
	if _, err := m.Acquire(t.Context(), Background); !errors.Is(err, ErrOverloaded) {
		t.Fatal(err)
	}
	view := m.Snapshot()
	if len(view) != 3 || view[Background].Queued != 1 || view[Background].Active != 1 || view[Background].Admitted != 1 || view[Background].Rejected != 1 {
		t.Fatalf("%+v", view)
	}
	view[Background].Admitted = 500
	held()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if v := m.Snapshot()[Background]; v.Active != 0 || v.Queued != 0 || v.Admitted != 2 || v.Rejected != 1 {
		t.Fatalf("%+v", v)
	}
}

// A waiter may be granted while its caller is waiting to reacquire the manager
// mutex. Cancellation must still win before the permit is returned.
func TestResourceCancellationWinsOverQueuedGrant(t *testing.T) {
	m, err := NewSerial(testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	for i := 0; i < 100; i++ {
		_, err := m.Acquire(t.Context(), Critical)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		result := make(chan error, 1)
		go func() {
			release, err := m.Acquire(ctx, Critical)
			if release != nil {
				release()
			}
			result <- err
		}()
		waitQueued(t, m, Critical, 1)
		// Run the same state transition as release while the canceled caller
		// cannot yet complete its acquisition.
		m.mu.Lock()
		cancel()
		m.active[Critical]--
		m.used--
		m.dispatch()
		m.mu.Unlock()
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatalf("iteration %d: canceled acquisition returned %v", i, err)
		}
		if s := m.Snapshot()[Critical]; s.Active != 0 || s.Queued != 0 {
			t.Fatalf("iteration %d: leaked permit: %+v", i, s)
		}
	}
}

// The first Err check can complete before the manager lock is acquired.
// This context makes that interleaving deterministic.
type admissionCheckContext struct {
	context.Context
	checked chan struct{}
	resume  chan struct{}
	first   bool
}

func (c *admissionCheckContext) Err() error {
	err := c.Context.Err()
	if !c.first {
		c.first = true
		close(c.checked)
		<-c.resume
	}
	return err
}

func TestResourceCancellationBeforeImmediateGrant(t *testing.T) {
	m, err := New(testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	parent, cancel := context.WithCancel(t.Context())
	defer cancel()
	ctx := &admissionCheckContext{Context: parent, checked: make(chan struct{}), resume: make(chan struct{})}
	m.mu.Lock()
	result := make(chan error, 1)
	go func() {
		release, err := m.Acquire(ctx, Critical)
		if release != nil {
			release()
		}
		result <- err
	}()
	<-ctx.checked
	cancel()
	close(ctx.resume)
	m.mu.Unlock()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled acquisition returned %v", err)
	}
	if s := m.Snapshot()[Critical]; s.Active != 0 || s.Admitted != 0 {
		t.Fatalf("canceled acquisition changed admission stats: %+v", s)
	}
}

func TestResourceExpiredWaiterCannotReceivePermit(t *testing.T) {
	cfg := testConfig()
	cfg.Critical.Wait = 20 * time.Millisecond
	m, err := NewSerial(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if _, err := m.Acquire(t.Context(), Critical); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		release, err := m.Acquire(t.Context(), Critical)
		if release != nil {
			release()
		}
		result <- err
	}()
	waitQueued(t, m, Critical, 1)
	m.mu.Lock()
	// Keep the caller from completing its timeout while capacity becomes free.
	time.Sleep(2 * cfg.Critical.Wait)
	m.active[Critical]--
	m.used--
	m.dispatch()
	m.mu.Unlock()
	if err := <-result; !errors.Is(err, ErrQueueTimeout) || !errors.Is(err, ErrOverloaded) {
		t.Fatalf("expired acquisition: %v", err)
	}
	if s := m.Snapshot()[Critical]; s.Active != 0 || s.Queued != 0 || s.Admitted != 1 || s.Rejected != 1 {
		t.Fatalf("expired acquisition changed admission stats: %+v", s)
	}
}

func TestSerialAdmissionObservationsAreSeparate(t *testing.T) {
	cfg := testConfig()
	cfg.Interactive.Queue = 0
	observer := acquireObserver{make(chan acquireObservation, 3)}
	m, err := NewSerialObserved(cfg, observer)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	release, err := m.Acquire(t.Context(), Interactive)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if _, err := m.Acquire(t.Context(), Interactive); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("writer overflow: %v", err)
	}
	for _, want := range []acquireObservation{
		{telemetry.ResourceWriterInteractive, telemetry.Success},
		{telemetry.ResourceWriterInteractive, telemetry.Overloaded},
	} {
		if got := <-observer.events; got != want {
			t.Fatalf("observation=%+v want=%+v", got, want)
		}
	}
}
