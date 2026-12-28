//go:build core_test_sources

package data

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/resource"
	domain "github.com/Zubrium/core/v3/domain/data"
)

func TestReadCoalescingIsBoundedAndCancellationIsIndependent(t *testing.T) {
	c, err := newReadCoalescer(ReadCoalescingConfig{MaxKeys: 1, MaxWaiters: 3, Timeout: time.Second * 5})
	if err != nil {
		t.Fatal(err)
	}
	key := readFlightKey{Key: domain.Key{Namespace: "records", ScopeType: "global", ScopeID: "one", RecordKey: "a"}, Policy: domain.ReadPolicy{Mode: domain.ReadYourWrites, MinimumRevision: domain.Revision("p:1")}}
	// Use a valid persisted revision independent of its wire representation.
	key.Policy.MinimumRevision, err = domain.PersistentRevision(1)
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	started := make(chan struct{})
	calls := 0
	load := func(ctx context.Context) (domain.Record, error) {
		calls++
		close(started)
		select {
		case <-release:
			return domain.Record{Payload: []byte(`{"x":1}`), IndexData: []byte(`{}`)}, nil
		case <-ctx.Done():
			return domain.Record{}, ctx.Err()
		}
	}
	type result struct {
		r   domain.Record
		err error
	}
	results := make(chan result, 3)
	first, cancel := context.WithCancel(context.Background())
	for _, ctx := range []context.Context{first, context.Background(), context.Background()} {
		go func(ctx context.Context) { r, e := c.read(ctx, key, load); results <- result{r, e} }(ctx)
	}
	<-started
	deadline := time.Now().Add(time.Second)
	for {
		c.mu.Lock()
		n := c.flights[key].waiters
		c.mu.Unlock()
		if n == 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("waiters did not join")
		}
		time.Sleep(time.Millisecond)
	}
	if _, err = c.read(context.Background(), key, load); !errors.Is(err, resource.ErrOverloaded) {
		t.Fatalf("waiter limit: %v", err)
	}
	other := key
	other.Key.RecordKey = "b"
	if _, err = c.read(context.Background(), other, load); !errors.Is(err, resource.ErrOverloaded) {
		t.Fatalf("key limit: %v", err)
	}
	cancel()
	r := <-results
	if !errors.Is(r.err, context.Canceled) {
		t.Fatalf("cancel: %v", r.err)
	}
	close(release)
	a, b := <-results, <-results
	if a.err != nil || b.err != nil || calls != 1 {
		t.Fatalf("results %v %v calls=%d", a.err, b.err, calls)
	}
	a.r.Payload[0] = '!'
	a.r.IndexData[0] = '!'
	if b.r.Payload[0] != '{' || b.r.IndexData[0] != '{' {
		t.Fatal("shared result buffer")
	}
}

func TestReadCoalescingRejectsStrongAndInvalidPolicies(t *testing.T) {
	c, err := newReadCoalescer(ReadCoalescingConfig{MaxKeys: 1, MaxWaiters: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []domain.ReadPolicy{{Mode: domain.ReadStrong}, {Mode: domain.ReadYourWrites}, {Mode: domain.ReadBoundedStaleness, MaxStaleness: time.Second}} {
		_, err = c.read(context.Background(), readFlightKey{Policy: p}, func(context.Context) (domain.Record, error) { t.Fatal("unexpected load"); return domain.Record{}, nil })
		if !errors.Is(err, ErrModuleDataInvalid) {
			t.Fatal(err)
		}
	}
}
