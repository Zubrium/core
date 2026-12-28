//go:build core_test_sources

package resource

import (
	"context"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/domain/data"
)

func TestKeyQueueWaitsThenAdmits(t *testing.T) {
	l, err := NewKeyLimiter(KeyLimitConfig{MaxPerKey: 1, MaxActiveKeys: 2, MaxQueued: 64, MaxQueuedPerKey: 64, MaxQueuedKeys: 640, WaitTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	key := data.Key{Namespace: "records", ScopeType: "global", ScopeID: "a", RecordKey: "1"}
	release, err := l.Acquire(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		releaseNext, err := l.Acquire(context.Background(), key)
		if err == nil {
			releaseNext()
		}
		done <- err
	}()
	select {
	case err := <-done:
		release()
		t.Fatalf("request did not wait for key: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	release()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("waiter was not admitted")
	}
}

func waitQueueLength(t *testing.T, l *KeyLimiter, n int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		l.mu.Lock()
		got := len(l.queue)
		l.mu.Unlock()
		if got == n {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("queue did not reach %d", n)
}

func TestKeyQueueFIFOIndependentAndCancellation(t *testing.T) {
	l, err := NewKeyLimiter(KeyLimitConfig{MaxPerKey: 1, MaxActiveKeys: 3, MaxQueued: 2, MaxQueuedPerKey: 2, MaxQueuedKeys: 4, WaitTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	a := data.Key{Namespace: "records", ScopeType: "global", ScopeID: "a", RecordKey: "1"}
	b := a
	b.RecordKey = "2"
	first, err := l.Acquire(context.Background(), a)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		release, err := l.Acquire(ctx, a, b)
		if err == nil {
			release()
		}
		done <- err
	}()
	waitQueueLength(t, l, 1)
	// The older batch reserves b. A later request cannot overtake it.
	ctx2, cancel2 := context.WithCancel(context.Background())
	done2 := make(chan error, 1)
	go func() {
		release, err := l.Acquire(ctx2, b)
		if err == nil {
			release()
		}
		done2 <- err
	}()
	waitQueueLength(t, l, 2)
	c := a
	c.RecordKey = "3"
	independent, err := l.Acquire(context.Background(), c)
	if err != nil {
		t.Fatalf("independent key: %v", err)
	}
	independent()
	if _, err := l.Acquire(context.Background(), a); err != ErrOverloaded {
		t.Fatalf("queue limit: %v", err)
	}
	cancel()
	if err := <-done; err != context.Canceled {
		t.Fatalf("cancel: %v", err)
	}
	select {
	case err := <-done2:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("independent waiter did not resume")
	}
	cancel2()
	first()
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.active) != 0 || len(l.queue) != 0 || len(l.perKey) != 0 || l.queuedKeys != 0 {
		t.Fatal("resources leaked")
	}
}

func TestKeyQueueTimeoutAndGrantCancelRace(t *testing.T) {
	cfg := KeyLimitConfig{MaxPerKey: 1, MaxActiveKeys: 2, MaxQueued: 8, MaxQueuedPerKey: 8, MaxQueuedKeys: 16, WaitTimeout: 5 * time.Millisecond}
	l, err := NewKeyLimiter(cfg)
	if err != nil {
		t.Fatal(err)
	}
	key := data.Key{Namespace: "records", ScopeType: "global", ScopeID: "a", RecordKey: "1"}
	first, err := l.Acquire(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.Acquire(context.Background(), key); err != ErrOverloaded {
		t.Fatalf("timeout: %v", err)
	}
	first()
	cfg.WaitTimeout = time.Second
	l, err = NewKeyLimiter(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		first, err := l.Acquire(context.Background(), key)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			release, err := l.Acquire(ctx, key)
			if err == nil {
				release()
			}
			done <- err
		}()
		waitQueueLength(t, l, 1)
		go first()
		cancel()
		if err := <-done; err != nil && err != context.Canceled {
			t.Fatal(err)
		}
		probe, err := l.Acquire(context.Background(), key)
		if err != nil {
			t.Fatalf("iteration %d leaked grant: %v", i, err)
		}
		probe()
	}
}

func TestKeyQueueRequiresExplicitBounds(t *testing.T) {
	valid := KeyLimitConfig{MaxPerKey: 1, MaxActiveKeys: 2, MaxQueued: 2, MaxQueuedPerKey: 1, MaxQueuedKeys: 2, WaitTimeout: time.Second}
	cases := []KeyLimitConfig{valid, valid, valid, valid}
	cases[0].MaxQueued = 0
	cases[1].MaxQueuedPerKey = 0
	cases[2].MaxQueuedKeys = 0
	cases[3].WaitTimeout = 0
	for _, cfg := range cases {
		if _, err := NewKeyLimiter(cfg); err != ErrInvalid {
			t.Fatalf("invalid config accepted: %+v (%v)", cfg, err)
		}
	}
}

func TestKeyQueueFIFOAndPerKeyBound(t *testing.T) {
	l, err := NewKeyLimiter(KeyLimitConfig{MaxPerKey: 1, MaxActiveKeys: 2, MaxQueued: 3, MaxQueuedPerKey: 2, MaxQueuedKeys: 3, WaitTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	key := data.Key{Namespace: "records", ScopeType: "global", ScopeID: "a", RecordKey: "1"}
	first, err := l.Acquire(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	type result struct {
		id      int
		release func()
		err     error
	}
	results := make(chan result, 2)
	for id := 1; id <= 2; id++ {
		go func(id int) {
			release, err := l.Acquire(context.Background(), key)
			results <- result{id, release, err}
		}(id)
		waitQueueLength(t, l, id)
	}
	if _, err := l.Acquire(context.Background(), key); err != ErrOverloaded {
		t.Fatalf("per-key limit: %v", err)
	}
	first()
	one := <-results
	if one.err != nil || one.id != 1 {
		t.Fatalf("first admission: %+v", one)
	}
	select {
	case two := <-results:
		t.Fatalf("second admitted early: %+v", two)
	default:
	}
	one.release()
	two := <-results
	if two.err != nil || two.id != 2 {
		t.Fatalf("second admission: %+v", two)
	}
	two.release()
}

func TestKeyQueueReferenceLimitAndBatchAtomicity(t *testing.T) {
	l, err := NewKeyLimiter(KeyLimitConfig{MaxPerKey: 1, MaxActiveKeys: 3, MaxQueued: 3, MaxQueuedPerKey: 3, MaxQueuedKeys: 2, WaitTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	a := data.Key{Namespace: "records", ScopeType: "global", ScopeID: "a", RecordKey: "1"}
	b := a
	b.RecordKey = "2"
	c := a
	c.RecordKey = "3"
	first, err := l.Acquire(context.Background(), a)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		release, err := l.Acquire(ctx, a, b)
		if err == nil {
			release()
		}
		done <- err
	}()
	waitQueueLength(t, l, 1)
	if _, err := l.Acquire(context.Background(), a, c); err != ErrOverloaded {
		t.Fatalf("reference budget: %v", err)
	}
	l.mu.Lock()
	if l.active[b] != 0 {
		t.Fatal("waiting batch acquired a partial key")
	}
	l.mu.Unlock()
	cancel()
	if err := <-done; err != context.Canceled {
		t.Fatalf("cancel: %v", err)
	}
	first()
}

func TestKeyQueueDoesNotAdmitAfterDeadline(t *testing.T) {
	l, err := NewKeyLimiter(KeyLimitConfig{MaxPerKey: 1, MaxActiveKeys: 1, MaxQueued: 1, MaxQueuedPerKey: 1, MaxQueuedKeys: 1, WaitTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	key := data.Key{Namespace: "records", ScopeType: "global", ScopeID: "a", RecordKey: "1"}
	_, err = l.Acquire(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		release, err := l.Acquire(context.Background(), key)
		if err == nil {
			release()
		}
		done <- err
	}()
	waitQueueLength(t, l, 1)
	l.mu.Lock()
	// Force the queued deadline to elapse before the release is processed.
	l.queue[0].deadline = time.Now().Add(-time.Second)
	l.ungrant(map[data.Key]struct{}{key: {}})
	l.drain()
	l.mu.Unlock()
	if err := <-done; err != ErrOverloaded {
		t.Fatalf("admitted after deadline: %v", err)
	}
}
