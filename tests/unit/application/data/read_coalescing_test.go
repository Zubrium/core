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

type limitedCoalescingRepository struct {
	domain.Repository
	entered chan struct{}
	release chan struct{}
}

func (r *limitedCoalescingRepository) GetWithPolicy(ctx context.Context, _ string, _ domain.Key, _ domain.ReadPolicy) (domain.Record, error) {
	select {
	case r.entered <- struct{}{}:
	case <-ctx.Done():
		return domain.Record{}, ctx.Err()
	}
	select {
	case <-r.release:
		return domain.Record{Payload: []byte(`{}`)}, nil
	case <-ctx.Done():
		return domain.Record{}, ctx.Err()
	}
}

func TestCoalescingSharesOneKeyAdmission(t *testing.T) {
	repo := &limitedCoalescingRepository{entered: make(chan struct{}, 2), release: make(chan struct{})}
	released := false
	defer func() {
		if !released {
			close(repo.release)
		}
	}()
	limits := ModuleDataLimits{MaxEphemeralRecords: 1024, MaxEphemeralBytes: 64 << 20, MaxPayloadBytes: 1024, MaxIndexBytes: 1024, MaxBatchBytes: 2048, MaxPageBytes: 4096, MaxSelectors: 4, MaxSelectorValues: 8, MaxPageSize: 10, MaxBatchOperations: 10}
	ns := ModuleDataNamespace{Name: "records", Mode: StoragePersistent, Placement: Placement{Strategy: "single", Partitions: 1}, ScopeTypes: []string{"global"}, AllowReplicaReads: true, KeyLimit: &KeyLimitConfig{MaxPerKey: 1, MaxActiveKeys: 2, MaxQueued: 64, MaxQueuedPerKey: 64, MaxQueuedKeys: 640, WaitTimeout: time.Second}, ReadCoalescing: &ReadCoalescingConfig{MaxKeys: 1, MaxWaiters: 2, Timeout: 5 * time.Second}}
	store, err := NewStore(repo, repo, ModuleDataDescriptor{ModuleID: "engine.test", Namespaces: []ModuleDataNamespace{ns}}, limits)
	if err != nil {
		t.Fatal(err)
	}
	revision, _ := domain.PersistentRevision(1)
	policy := domain.ReadPolicy{Mode: domain.ReadYourWrites, MinimumRevision: revision}
	key := domain.Key{Namespace: "records", ScopeType: "global", ScopeID: "a", RecordKey: "one"}
	results := make(chan error, 2)
	go func() { _, e := store.GetWithPolicy(t.Context(), key, policy); results <- e }()
	select {
	case <-repo.entered:
	case <-time.After(time.Second):
		t.Fatal("first read did not start")
	}
	go func() { _, e := store.GetWithPolicy(t.Context(), key, policy); results <- e }()
	deadline := time.After(time.Second)
	for {
		select {
		case e := <-results:
			t.Fatalf("read completed before shared load: %v", e)
		case <-deadline:
			t.Fatal("second caller did not join")
		default:
		}
		reads := store.namespaces["records"].reads
		reads.mu.Lock()
		flight := reads.flights[readFlightKey{Key: key, Policy: policy}]
		joined := flight != nil && flight.waiters == 2
		reads.mu.Unlock()
		if joined {
			break
		}
		time.Sleep(time.Millisecond)
	}
	close(repo.release)
	released = true
	for i := 0; i < 2; i++ {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-repo.entered:
		t.Fatal("duplicate storage read")
	default:
	}
}
