//go:build core_test_sources

package db

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/domain/topology"
)

type testPrimaryResolver struct {
	mu    sync.Mutex
	lease topology.PrimaryLease
	err   error
}

func (r *testPrimaryResolver) ResolvePrimary(_ context.Context, _ topology.Resource) (topology.PrimaryLease, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lease, r.err
}
func (r *testPrimaryResolver) set(l topology.PrimaryLease, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lease, r.err = l, err
}

type testPrimaryPool struct {
	Pool
	closed atomic.Int32
	tx     *testPrimaryTx
}

func (p *testPrimaryPool) Close() error                      { p.closed.Add(1); return nil }
func (p *testPrimaryPool) Begin(context.Context) (Tx, error) { return p.tx, nil }

type testPrimaryTx struct {
	Tx
	commits, rollbacks atomic.Int32
}

func (t *testPrimaryTx) Commit(context.Context) error   { t.commits.Add(1); return nil }
func (t *testPrimaryTx) Rollback(context.Context) error { t.rollbacks.Add(1); return nil }

func TestFollowingPoolFencesOldTransactions(t *testing.T) {
	ctx := context.Background()
	resource := topology.Resource{Kind: "database", ID: "test", Identity: "identity"}
	lease := topology.PrimaryLease{Resource: resource, Endpoint: "one", Generation: 1, ValidUntil: time.Now().Add(50 * time.Millisecond), WriteFenced: true}
	resolver := &testPrimaryResolver{lease: lease}
	first := &testPrimaryPool{tx: &testPrimaryTx{}}
	second := &testPrimaryPool{tx: &testPrimaryTx{}}
	p, err := NewFollowingPool(ctx, resource, resolver, func(_ context.Context, l topology.PrimaryLease) (Pool, error) {
		if l.Generation == 1 {
			return first, nil
		}
		return second, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	tx, err := p.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Until(lease.ValidUntil) + time.Millisecond)
	lease.Endpoint = "two"
	lease.Generation = 2
	lease.ValidUntil = time.Now().Add(time.Minute)
	resolver.set(lease, nil)
	if err = p.UsePrimary(ctx, func(context.Context, Pool) {}); err != nil {
		t.Fatal(err)
	}
	if first.closed.Load() != 0 {
		t.Fatal("closed pool with active transaction")
	}
	if err = tx.Commit(ctx); !errors.Is(err, topology.ErrPrimaryChanged) {
		t.Fatalf("commit: %v", err)
	}
	if first.tx.commits.Load() != 0 || first.tx.rollbacks.Load() != 1 || first.closed.Load() != 1 {
		t.Fatal("old transaction not fenced and released")
	}
	if err = p.Close(); err != nil {
		t.Fatal(err)
	}
	if second.closed.Load() != 1 {
		t.Fatal("new pool not closed")
	}
}
func TestFollowingPoolRejectsUntrustedLeases(t *testing.T) {
	resource := topology.Resource{Kind: "database", ID: "test", Identity: "identity"}
	valid := topology.PrimaryLease{Resource: resource, Endpoint: "one", Generation: 1, ValidUntil: time.Now().Add(time.Minute), WriteFenced: true}
	cases := []topology.PrimaryLease{valid, valid, valid, valid}
	cases[0].WriteFenced = false
	cases[1].Resource.ID = "other"
	cases[2].Generation = 0
	cases[3].ValidUntil = time.Now().Add(-time.Second)
	for _, lease := range cases {
		_, err := NewFollowingPool(context.Background(), resource, &testPrimaryResolver{lease: lease}, func(context.Context, topology.PrimaryLease) (Pool, error) {
			t.Fatal("untrusted lease opened")
			return nil, nil
		})
		if !errors.Is(err, topology.ErrPrimaryUnavailable) {
			t.Fatalf("lease %+v: %v", lease, err)
		}
	}
}
func TestFollowingPoolRejectsStaleDiscovery(t *testing.T) {
	ctx := context.Background()
	resource := topology.Resource{Kind: "database", ID: "test", Identity: "identity"}
	lease := topology.PrimaryLease{Resource: resource, Endpoint: "one", Generation: 2, ValidUntil: time.Now().Add(30 * time.Millisecond), WriteFenced: true}
	resolver := &testPrimaryResolver{lease: lease}
	p, err := NewFollowingPool(ctx, resource, resolver, func(context.Context, topology.PrimaryLease) (Pool, error) { return &testPrimaryPool{}, nil })
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Until(lease.ValidUntil) + time.Millisecond)
	lease.ValidUntil = time.Now().Add(time.Minute)
	lease.Generation = 1
	resolver.set(lease, nil)
	if err = p.UsePrimary(ctx, func(context.Context, Pool) { t.Fatal("stale generation used") }); !errors.Is(err, topology.ErrPrimaryChanged) {
		t.Fatal(err)
	}
	lease.Generation = 2
	lease.Endpoint = "other"
	resolver.set(lease, nil)
	if err = p.UsePrimary(ctx, func(context.Context, Pool) { t.Fatal("changed endpoint used") }); !errors.Is(err, topology.ErrPrimaryChanged) {
		t.Fatal(err)
	}
	resolver.set(lease, errors.New("unavailable"))
	if err = p.UsePrimary(ctx, func(context.Context, Pool) { t.Fatal("unavailable used") }); !errors.Is(err, topology.ErrPrimaryUnavailable) {
		t.Fatal(err)
	}
	if err = p.Close(); err != nil {
		t.Fatal(err)
	}
}
