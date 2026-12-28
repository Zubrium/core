//go:build core_test_sources

package resource

import (
	"context"
	"errors"
	"testing"
	"time"
)

func testConfig() Config {
	lane := Lane{MaxConcurrent: 3, Reserved: 1, Queue: 2, Wait: time.Second}
	return Config{Total: 3, Critical: lane, Interactive: lane, Background: Lane{MaxConcurrent: 2, Queue: 2, Wait: time.Second}}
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
	if _, err = m.Acquire(ctx, Critical); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("queue overflow: %v", err)
	}
	if err = <-result; !errors.Is(err, ErrOverloaded) {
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
