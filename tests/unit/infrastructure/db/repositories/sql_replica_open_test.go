//go:build core_test_sources

package repositories

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/readrouting"
	"github.com/Zubrium/core/v3/infrastructure/db"
)

type replicaTestPool struct {
	db.Pool
	closed atomic.Int32
}

func (p *replicaTestPool) Close() error { p.closed.Add(1); return nil }

func TestReplicaOpenWaiterCanCancel(t *testing.T) {
	started, resume := make(chan struct{}), make(chan struct{})
	pool := &replicaTestPool{}
	r := &SQLReplica{Open: func(context.Context) (db.Pool, error) {
		close(started)
		<-resume
		return pool, nil
	}}
	first := make(chan error, 1)
	go func() { _, err := r.get(context.Background()); first <- err }()
	<-started
	ctx, cancel := context.WithCancel(context.Background())
	waiter := make(chan error, 1)
	go func() { _, err := r.get(ctx); waiter <- err }()
	cancel()
	select {
	case err := <-waiter:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("waiter: %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		close(resume)
		t.Fatal("canceled waiter blocked on pool opening")
	}
	close(resume)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil || pool.closed.Load() != 1 {
		t.Fatalf("close: %v, count %d", err, pool.closed.Load())
	}
}

func TestReplicaCloseCancelsOpeningAndClosesLatePool(t *testing.T) {
	started := make(chan struct{})
	pool := &replicaTestPool{}
	r := &SQLReplica{Open: func(ctx context.Context) (db.Pool, error) {
		close(started)
		<-ctx.Done()
		return pool, nil
	}}
	result := make(chan error, 1)
	go func() { _, err := r.get(context.Background()); result <- err }()
	<-started
	done := make(chan error, 1)
	go func() { done <- r.Close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("close blocked on opening")
	}
	select {
	case err := <-result:
		if !errors.Is(err, readrouting.ErrPolicy) {
			t.Fatalf("open after close: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("opening did not stop")
	}
	if pool.closed.Load() != 1 {
		t.Fatalf("late pool closed %d times", pool.closed.Load())
	}
}

func TestReplicaFailedOpenClosesPartialPoolAndCanRetry(t *testing.T) {
	failed, healthy := &replicaTestPool{}, &replicaTestPool{}
	failure := errors.New("connection failed")
	var calls atomic.Int32
	r := &SQLReplica{Open: func(context.Context) (db.Pool, error) {
		if calls.Add(1) == 1 {
			return failed, failure
		}
		return healthy, nil
	}}
	if _, err := r.get(context.Background()); !errors.Is(err, failure) || failed.closed.Load() != 1 {
		t.Fatalf("failed open: %v, closed %d", err, failed.closed.Load())
	}
	for i := 0; i < 2; i++ {
		p, err := r.get(context.Background())
		if err != nil || p != healthy {
			t.Fatalf("retry: %v, %v", p, err)
		}
	}
	if err := r.Close(); err != nil || healthy.closed.Load() != 1 || calls.Load() != 2 {
		t.Fatalf("close: %v, closed %d, opens %d", err, healthy.closed.Load(), calls.Load())
	}
}
