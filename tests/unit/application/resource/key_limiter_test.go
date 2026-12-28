//go:build core_test_sources

package resource

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/domain/data"
)

func TestKeyLimiterAtomicBatchAndIndependentKeys(t *testing.T) {
	l, err := NewKeyLimiter(KeyLimitConfig{MaxPerKey: 1, MaxActiveKeys: 2, MaxQueued: 64, MaxQueuedPerKey: 64, MaxQueuedKeys: 640, WaitTimeout: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	a := data.Key{Namespace: "records", ScopeType: "global", ScopeID: "a", RecordKey: "1"}
	b := a
	b.RecordKey = "2"
	c := a
	c.ScopeID = "b"
	release, err := l.Acquire(context.Background(), a)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = l.Acquire(context.Background(), b, a); err != ErrOverloaded {
		t.Fatalf("batch conflict %v", err)
	}
	other, err := l.Acquire(context.Background(), b, b)
	if err != nil {
		t.Fatalf("partial acquisition leaked: %v", err)
	}
	if _, err = l.Acquire(context.Background(), c); err != ErrOverloaded {
		t.Fatalf("key bound: %v", err)
	}
	other()
	other()
	release()
	done, err := l.Acquire(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	done()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = l.Acquire(ctx, a); err != context.Canceled {
		t.Fatalf("cancel: %v", err)
	}
}

func TestKeyLimiterConcurrentBound(t *testing.T) {
	l, err := NewKeyLimiter(KeyLimitConfig{MaxPerKey: 3, MaxActiveKeys: 4, MaxQueued: 64, MaxQueuedPerKey: 64, MaxQueuedKeys: 640, WaitTimeout: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	key := data.Key{Namespace: "records", ScopeType: "global", ScopeID: "a", RecordKey: "1"}
	var active, peak atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			release, err := l.Acquire(context.Background(), key)
			if err == ErrOverloaded {
				return
			}
			if err != nil {
				t.Error(err)
				return
			}
			n := active.Add(1)
			for old := peak.Load(); n > old && !peak.CompareAndSwap(old, n); old = peak.Load() {
			}
			active.Add(-1)
			release()
		}()
	}
	close(start)
	wg.Wait()
	if peak.Load() > 3 {
		t.Fatalf("peak %d", peak.Load())
	}
}
