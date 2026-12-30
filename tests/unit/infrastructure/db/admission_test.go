//go:build core_test_sources

package db

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/resource"
	"github.com/Zubrium/core/v3/domain/files"
)

type admissionTestPool struct{ Pool }
type admissionTestConn struct{ Conn }
type admissionTestRow struct{}
type failedAcquirePool struct{ Pool }
type blockingAdvisoryPool struct {
	admissionTestPool
	entered chan struct{}
	resume  chan struct{}
}
type blockingAdvisoryConn struct {
	admissionTestConn
	pool blockingAdvisoryPool
}

func (p blockingAdvisoryPool) Acquire(context.Context) (Conn, error) {
	return blockingAdvisoryConn{pool: p}, nil
}
func (c blockingAdvisoryConn) Exec(ctx context.Context, _ string, _ ...any) (CommandTag, error) {
	c.pool.entered <- struct{}{}
	select {
	case <-c.pool.resume:
		return nil, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

var errPhysicalAcquire = errors.New("physical connection unavailable")

func (failedAcquirePool) Acquire(context.Context) (Conn, error) { return nil, errPhysicalAcquire }

func (admissionTestPool) Acquire(context.Context) (Conn, error)        { return admissionTestConn{}, nil }
func (admissionTestPool) QueryRow(context.Context, string, ...any) Row { return admissionTestRow{} }
func (admissionTestConn) Release()                                     {}
func (admissionTestConn) QueryRow(context.Context, string, ...any) Row { return admissionTestRow{} }
func (admissionTestRow) Scan(...any) error                             { return nil }

func TestSQLPinnedConnectionsDoNotStarveQueries(t *testing.T) {
	lane := resource.Lane{MaxConcurrent: 3, Reserved: 1, Queue: 4, Wait: 50 * time.Millisecond}
	m, err := resource.New(resource.Config{Total: 3, PinnedConnections: 2, Critical: lane, Interactive: lane, Background: resource.Lane{MaxConcurrent: 2, Queue: 4, Wait: time.Second}})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	p := LimitedPool{Pool: admissionTestPool{}, Manager: m}
	ctx := context.Background()
	first, err := p.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Release()
	second, err := p.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Release()
	if err := p.QueryRow(ctx, "SELECT 1").Scan(); err != nil {
		t.Fatalf("independent query blocked by pinned connections: %v", err)
	}
}

func TestSQLPinnedConnectionUsesQueryAdmission(t *testing.T) {
	lane := resource.Lane{MaxConcurrent: 3, Reserved: 1, Queue: 0, Wait: time.Second}
	m, err := resource.New(resource.Config{Total: 3, PinnedConnections: 1, Critical: lane, Interactive: lane, Background: resource.Lane{MaxConcurrent: 2, Queue: 0, Wait: time.Second}})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	p := LimitedPool{Pool: admissionTestPool{}, Manager: m}
	conn, err := p.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	var releases []func()
	for _, class := range []resource.Class{resource.Critical, resource.Critical, resource.Interactive} {
		release, err := m.Acquire(t.Context(), class)
		if err != nil {
			t.Fatal(err)
		}
		releases = append(releases, release)
	}
	if err := conn.QueryRow(t.Context(), "SELECT 1").Scan(); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("pinned query bypassed SQL admission: %v", err)
	}
	for _, release := range releases {
		release()
	}
	if err := conn.QueryRow(t.Context(), "SELECT 1").Scan(); err != nil {
		t.Fatal(err)
	}
}

func TestSQLPinnedConnectionLimitAndRelease(t *testing.T) {
	lane := resource.Lane{MaxConcurrent: 3, Reserved: 1, Queue: 0, Wait: time.Second}
	m, err := resource.New(resource.Config{Total: 3, PinnedConnections: 1, Critical: lane, Interactive: lane, Background: resource.Lane{MaxConcurrent: 2, Queue: 0, Wait: time.Second}})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	p := LimitedPool{Pool: admissionTestPool{}, Manager: m}
	conn, err := p.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Acquire(t.Context()); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("limit: %v", err)
	}
	conn.Release()
	conn.Release()
	second, err := p.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	second.Release()
	m.Close()
	if _, err := p.Acquire(t.Context()); !errors.Is(err, files.ErrUnavailable) {
		t.Fatalf("closed: %v", err)
	}
}

func TestSQLPinnedConnectionFailureReleasesPermit(t *testing.T) {
	lane := resource.Lane{MaxConcurrent: 3, Reserved: 1, Queue: 0, Wait: time.Second}
	m, err := resource.New(resource.Config{Total: 3, PinnedConnections: 1, Critical: lane, Interactive: lane, Background: resource.Lane{MaxConcurrent: 2, Wait: time.Second}})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	for i := 0; i < 2; i++ {
		if _, err := (LimitedPool{Pool: failedAcquirePool{}, Manager: m}).Acquire(t.Context()); !errors.Is(err, errPhysicalAcquire) {
			t.Fatalf("attempt %d: %v", i, err)
		}
	}
	for _, lane := range m.Snapshot() {
		if lane.Lane == "pinned_interactive" && (lane.Active != 0 || lane.Admitted != 2) {
			t.Fatalf("pinned status: %+v", lane)
		}
	}
}

func TestSQLAdvisoryWaitDoesNotBlockHolderQueries(t *testing.T) {
	lane := resource.Lane{MaxConcurrent: 3, Reserved: 1, Queue: 0, Wait: time.Second}
	m, err := resource.New(resource.Config{Total: 3, PinnedConnections: 2, Critical: lane, Interactive: lane, Background: resource.Lane{MaxConcurrent: 2, Wait: time.Second}})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	pool := blockingAdvisoryPool{entered: make(chan struct{}, 2), resume: make(chan struct{})}
	var workers sync.WaitGroup
	defer func() { close(pool.resume); workers.Wait() }()
	p := LimitedPool{Pool: pool, Manager: m}
	critical, err := m.Acquire(t.Context(), resource.Critical)
	if err != nil {
		t.Fatal(err)
	}
	defer critical()
	results := make(chan error, 2)
	for i := 0; i < 2; i++ {
		conn, err := p.Acquire(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		workers.Add(1)
		go func() { defer workers.Done(); defer conn.Release(); results <- LockAdvisory(t.Context(), conn, "test") }()
	}
	for i := 0; i < 2; i++ {
		select {
		case <-pool.entered:
		case err := <-results:
			t.Fatalf("advisory returned early: %v", err)
		case <-time.After(time.Second):
			t.Fatal("advisory wait did not start")
		}
	}
	if err := p.QueryRow(t.Context(), "SELECT 1").Scan(); err != nil {
		t.Fatalf("holder query blocked: %v", err)
	}
}

func TestSQLAdmissionPreservesOverloadCause(t *testing.T) {
	lane := resource.Lane{MaxConcurrent: 3, Reserved: 1, Queue: 0, Wait: time.Second}
	manager, err := resource.NewSerial(resource.Config{Total: 3, Critical: lane, Interactive: lane, Background: resource.Lane{MaxConcurrent: 1, Reserved: 1, Wait: time.Second}})
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()
	release, err := manager.Acquire(t.Context(), resource.Interactive)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	_, err = (LimitedPool{Manager: manager}).acquire(t.Context())
	for _, cause := range []error{ErrOverloaded, files.ErrUnavailable, resource.ErrOverloaded, resource.ErrQueueFull} {
		if !errors.Is(err, cause) {
			t.Fatalf("%v does not preserve %v", err, cause)
		}
	}
}
