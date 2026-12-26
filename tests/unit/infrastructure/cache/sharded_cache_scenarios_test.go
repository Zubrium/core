//go:build core_test_sources

package cache

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	appcache "github.com/Zubrium/core/v2/application/cache"
)

func TestCoreCacheScenario(t *testing.T) {
	t.Run("CONC-005", func(t *testing.T) {
		sharded := NewSharded(4, 0, 1<<20, 1, time.Now)
		sharded.coalesce.enabled = true
		sharded.coalesce.maxWaiters = 32
		sharded.coalesce.timeout = 5 * time.Second

		var loads atomic.Int64
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := 0; i < 24; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				value, err := sharded.GetOrLoad("cold", time.Minute, func() ([]byte, error) {
					loads.Add(1)
					time.Sleep(10 * time.Millisecond)
					return []byte("payload"), nil
				})
				if err != nil || !bytes.Equal(value, []byte("payload")) {
					t.Errorf("unexpected loaded value %q, err=%v", value, err)
				}
			}()
		}
		close(start)
		wg.Wait()
		if got := loads.Load(); got != 1 {
			t.Fatalf("cold key loaded %d times, want 1", got)
		}
		stats := sharded.Stats()
		if stats.Leader != 1 || stats.Joined != 23 {
			t.Fatalf("coalescing stats = %+v, want 1 leader and 23 joined", stats)
		}
	})

	t.Run("CONC-006", func(t *testing.T) {
		sharded := NewSharded(2, 0, 4<<20, 1, time.Now)
		small := bytes.Repeat([]byte("a"), 1<<10)
		large := bytes.Repeat([]byte("b"), 1<<20)
		sharded.Put("small", small, time.Minute)
		sharded.Put("large", large, time.Minute)

		smallView, ok := sharded.GetView("small")
		if !ok {
			t.Fatal("small view missing")
		}
		largeView, ok := sharded.GetView("large")
		if !ok {
			t.Fatal("large view missing")
		}
		if !smallView.Intact() || !largeView.Intact() {
			t.Fatal("fresh views must be intact")
		}
		allocsSmall := testing.AllocsPerRun(100, func() { v, _ := sharded.GetView("small"); _ = v.Close() })
		allocsLarge := testing.AllocsPerRun(100, func() { v, _ := sharded.GetView("large"); _ = v.Close() })
		if allocsLarge > allocsSmall+2 {
			t.Fatalf("zero-copy view allocations scale with object size: small=%f large=%f", allocsSmall, allocsLarge)
		}
		defer smallView.Close()
		defer largeView.Close()
		copyOfValue := largeView.Bytes()
		copyOfValue[0] = 'X'
		if !largeView.Intact() || largeView.Bytes()[0] != 'b' {
			t.Fatal("cache view exposes mutable data")
		}
	})

	t.Run("CONC-007", func(t *testing.T) {
		sharded := NewSharded(2, 0, 1<<20, 1, time.Now)
		for index := 0; index < 6; index++ {
			sharded.Put(fmt.Sprintf("key-%d", index), []byte("value"), time.Minute)
		}
		sharded.InvalidateBatch([]string{"key-0", "key-1", "key-2", "key-3", "key-4"}, 8, 0)
		if sharded.Stats().Entries != 1 {
			t.Fatalf("batch invalidation left %d entries, want 1", sharded.Stats().Entries)
		}
		if _, ok := sharded.Get("key-5"); !ok {
			t.Fatal("unrelated key was removed by batch invalidation")
		}
		// More notifications than one batch can carry within the window forces a
		// full clear: stale entries must never survive an overflow.
		sharded.Put("overflow", []byte("value"), time.Minute)
		sharded.InvalidateBatch([]string{"key-5", "overflow"}, 1, 0)
		if sharded.Stats().Entries != 0 {
			t.Fatalf("overflow did not clear the cache: %d entries remain", sharded.Stats().Entries)
		}
		if sharded.Stats().Overflow != 1 {
			t.Fatalf("overflow counter = %d, want 1", sharded.Stats().Overflow)
		}
	})

	t.Run("CONC-006-shards", func(t *testing.T) {
		sharded := NewSharded(4, 0, 1024, 1, time.Now)
		for index := 0; index < 100; index++ {
			sharded.Put(fmt.Sprintf("key-%d", index), bytes.Repeat([]byte("x"), 32), time.Minute)
		}
		if stats := sharded.Stats(); stats.Bytes > 1024 {
			t.Fatalf("sharded cache exceeded byte budget: %d", stats.Bytes)
		}
	})
}

func TestCachePinnedBudgetAndInvalidation(t *testing.T) {
	c := NewSharded(4, 0, 12, 1, time.Now)
	c.Put("a", []byte("12345"), time.Minute)
	first, ok := c.GetView("a")
	if !ok {
		t.Fatal("missing first view")
	}
	second, ok := c.GetView("a")
	if !ok {
		t.Fatal("missing second view")
	}
	c.Delete("a")
	if got := c.Stats().Bytes; got != 6 {
		t.Fatalf("pinned bytes = %d", got)
	}
	c.Put("b", []byte("123456"), time.Minute)
	if _, ok := c.Get("b"); ok {
		t.Fatal("admitted buffer beyond pinned budget")
	}
	_ = first.Close()
	if got := c.Stats().Bytes; got != 6 {
		t.Fatalf("shared buffer charged incorrectly: %d", got)
	}
	_ = second.Close()
	_ = second.Close()
	if got := c.Stats().Bytes; got != 0 {
		t.Fatalf("released bytes = %d", got)
	}
	c.Put("b", []byte("123456"), time.Minute)
	view, ok := c.GetView("b")
	if !ok {
		t.Fatal("buffer not admitted after release")
	}
	c.Clear()
	if got := c.Stats().Bytes; got != 7 {
		t.Fatalf("clear lost active pin: %d", got)
	}
	var buf [3]byte
	if n, err := view.ReadAt(buf[:], 2); n != 3 || err != nil || string(buf[:]) != "345" {
		t.Fatalf("pinned range: %q, %v", buf, err)
	}
	_ = view.Close()
	if got := c.Stats().Bytes; got != 0 {
		t.Fatalf("clear leaked bytes: %d", got)
	}
}

func TestCacheInvalidationDuringLoad(t *testing.T) {
	for _, coalesce := range []bool{false, true} {
		c := NewSharded(2, 0, 1024, 1, time.Now)
		c.ConfigureCoalescing(coalesce, 8, time.Second)
		started, resume := make(chan struct{}), make(chan struct{})
		done := make(chan error, 1)
		go func() {
			_, err := c.GetOrLoad("key", time.Minute, func() ([]byte, error) {
				close(started)
				<-resume
				return []byte("old"), nil
			})
			done <- err
		}()
		<-started
		c.Delete("key")
		close(resume)
		if err := <-done; err != appcache.ErrInvalidated {
			t.Fatalf("coalesce=%v: %v", coalesce, err)
		}
		if _, ok := c.Get("key"); ok {
			t.Fatal("stale load repopulated cache")
		}
	}
}

func TestCacheUnrelatedInvalidationDoesNotInterruptLoad(t *testing.T) {
	for _, coalesce := range []bool{false, true} {
		c := NewSharded(2, 10, 1024, 1, time.Now)
		c.ConfigureCoalescing(coalesce, 8, time.Second)
		started, resume := make(chan struct{}), make(chan struct{})
		done := make(chan error, 1)
		go func() {
			value, err := c.GetOrLoad("loading", time.Minute, func() ([]byte, error) {
				close(started)
				<-resume
				return []byte("value"), nil
			})
			if err == nil && string(value) != "value" {
				err = errors.New("unexpected loaded value")
			}
			done <- err
		}()
		<-started
		c.Delete("other")
		close(resume)
		if err := <-done; err != nil {
			t.Fatalf("coalesce=%v: unrelated invalidation interrupted load: %v", coalesce, err)
		}
	}
}
