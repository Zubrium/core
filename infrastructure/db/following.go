package db

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/Zubrium/core/v3/domain/topology"
)

// PrimaryOpener must verify the actual server identity, writable role,
// privileges and schema before returning a pool. The resolver must provide an
// externally enforced fence against stale writers.
type PrimaryOpener func(context.Context, topology.PrimaryLease) (Pool, error)

type primaryPool struct {
	lease     topology.PrimaryLease
	pool      Pool
	refs      int
	retired   bool
	done      chan struct{}
	closeErr  error
	closeOnce sync.Once
}

// FollowingPool follows short-lived, fenced primary leases. Existing
// transactions cannot commit through a superseded generation.
type FollowingPool struct {
	resource    topology.Resource
	resolver    topology.PrimaryResolver
	open        PrimaryOpener
	gate        chan struct{}
	mu          sync.Mutex
	current     *primaryPool
	all         map[*primaryPool]struct{}
	closeErrors []error
	closed      bool
}

func NewFollowingPool(ctx context.Context, resource topology.Resource, resolver topology.PrimaryResolver, open PrimaryOpener) (*FollowingPool, error) {
	if ctx == nil || resource.Kind == "" || resource.ID == "" || resource.Identity == "" || resolver == nil || open == nil {
		return nil, topology.ErrPrimaryUnavailable
	}
	p := &FollowingPool{resource: resource, resolver: resolver, open: open, gate: make(chan struct{}, 1), all: make(map[*primaryPool]struct{})}
	entry, err := p.acquire(ctx)
	if err != nil {
		return nil, err
	}
	p.release(entry)
	return p, nil
}

func (p *FollowingPool) acquire(ctx context.Context) (*primaryPool, error) {
	if ctx == nil {
		return nil, topology.ErrPrimaryUnavailable
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, topology.ErrPrimaryUnavailable
	}
	if e := p.current; e != nil && time.Now().Before(e.lease.ValidUntil) {
		e.refs++
		p.mu.Unlock()
		return e, nil
	}
	p.mu.Unlock()
	select {
	case p.gate <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-p.gate }()
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, topology.ErrPrimaryUnavailable
	}
	if e := p.current; e != nil && time.Now().Before(e.lease.ValidUntil) {
		e.refs++
		p.mu.Unlock()
		return e, nil
	}
	old := p.current
	p.mu.Unlock()
	lease, err := p.resolver.ResolvePrimary(ctx, p.resource)
	if err != nil || lease.Resource != p.resource || lease.Endpoint == "" || lease.Generation == 0 || !lease.WriteFenced || !time.Now().Before(lease.ValidUntil) {
		return nil, topology.ErrPrimaryUnavailable
	}
	if old != nil {
		if lease.Generation < old.lease.Generation || lease.Generation == old.lease.Generation && lease.Endpoint != old.lease.Endpoint {
			return nil, topology.ErrPrimaryChanged
		}
		if lease.Generation == old.lease.Generation {
			p.mu.Lock()
			if p.closed {
				p.mu.Unlock()
				return nil, topology.ErrPrimaryUnavailable
			}
			old.lease = lease
			old.refs++
			p.mu.Unlock()
			return old, nil
		}
	}
	pool, err := p.open(ctx, lease)
	if err != nil {
		return nil, err
	}
	if pool == nil {
		return nil, topology.ErrPrimaryUnavailable
	}
	if !time.Now().Before(lease.ValidUntil) {
		_ = pool.Close()
		return nil, topology.ErrPrimaryUnavailable
	}
	entry := &primaryPool{lease: lease, pool: pool, refs: 1, done: make(chan struct{})}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		_ = pool.Close()
		return nil, topology.ErrPrimaryUnavailable
	}
	p.current = entry
	p.all[entry] = struct{}{}
	closeOld := false
	if old != nil {
		old.retired = true
		closeOld = old.refs == 0
	}
	p.mu.Unlock()
	if closeOld {
		p.closeEntry(old)
	}
	return entry, nil
}

func (p *FollowingPool) closeEntry(e *primaryPool) {
	e.closeOnce.Do(func() {
		e.closeErr = e.pool.Close()
		p.mu.Lock()
		delete(p.all, e)
		if e.closeErr != nil {
			p.closeErrors = append(p.closeErrors, e.closeErr)
		}
		close(e.done)
		p.mu.Unlock()
	})
}
func (p *FollowingPool) release(e *primaryPool) {
	p.mu.Lock()
	e.refs--
	closeNow := e.retired && e.refs == 0
	p.mu.Unlock()
	if closeNow {
		p.closeEntry(e)
	}
}
func (p *FollowingPool) ensureCurrent(ctx context.Context, e *primaryPool) error {
	current, err := p.acquire(ctx)
	if err != nil {
		return err
	}
	defer p.release(current)
	if current != e {
		return topology.ErrPrimaryChanged
	}
	return nil
}
func (p *FollowingPool) Close() error {
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		if p.current != nil {
			p.current.retired = true
		}
	}
	entries := make([]*primaryPool, 0, len(p.all))
	for e := range p.all {
		entries = append(entries, e)
	}
	var closeNow *primaryPool
	if p.current != nil && p.current.refs == 0 {
		closeNow = p.current
		p.current = nil
	}
	p.mu.Unlock()
	if closeNow != nil {
		p.closeEntry(closeNow)
	}
	for _, e := range entries {
		<-e.done
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return errors.Join(p.closeErrors...)
}

type followingRow struct {
	Row
	once    sync.Once
	release func()
}

func (r *followingRow) Scan(dest ...any) error {
	defer r.once.Do(r.release)
	return r.Row.Scan(dest...)
}

type followingRows struct {
	Rows
	once    sync.Once
	release func()
}

func (r *followingRows) Next() bool {
	ok := r.Rows.Next()
	if !ok {
		_ = r.Close()
	}
	return ok
}
func (r *followingRows) Close() error {
	var err error
	r.once.Do(func() { err = r.Rows.Close(); r.release() })
	return err
}

func (p *FollowingPool) Exec(ctx context.Context, q string, args ...any) (CommandTag, error) {
	e, err := p.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer p.release(e)
	return e.pool.Exec(ctx, q, args...)
}
func (p *FollowingPool) QueryRow(ctx context.Context, q string, args ...any) Row {
	e, err := p.acquire(ctx)
	if err != nil {
		return failedRow{err}
	}
	return &followingRow{Row: e.pool.QueryRow(ctx, q, args...), release: func() { p.release(e) }}
}
func (p *FollowingPool) Query(ctx context.Context, q string, args ...any) (Rows, error) {
	e, err := p.acquire(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := e.pool.Query(ctx, q, args...)
	if err != nil {
		p.release(e)
		return nil, err
	}
	return &followingRows{Rows: rows, release: func() { p.release(e) }}, nil
}
func (p *FollowingPool) Begin(ctx context.Context) (Tx, error) {
	e, err := p.acquire(ctx)
	if err != nil {
		return nil, err
	}
	tx, err := e.pool.Begin(ctx)
	if err != nil {
		p.release(e)
		return nil, err
	}
	return &followingTx{Tx: tx, p: p, e: e}, nil
}

type followingTx struct {
	Tx
	p    *FollowingPool
	e    *primaryPool
	once sync.Once
}

func (t *followingTx) release() { t.once.Do(func() { t.p.release(t.e) }) }
func (t *followingTx) Commit(ctx context.Context) error {
	defer t.release()
	if err := t.p.ensureCurrent(ctx, t.e); err != nil {
		_ = t.Tx.Rollback(context.Background())
		return err
	}
	return t.Tx.Commit(ctx)
}
func (t *followingTx) Rollback(ctx context.Context) error {
	defer t.release()
	return t.Tx.Rollback(ctx)
}
func (t *followingTx) Exec(ctx context.Context, q string, args ...any) (CommandTag, error) {
	if err := t.p.ensureCurrent(ctx, t.e); err != nil {
		return nil, err
	}
	return t.Tx.Exec(ctx, q, args...)
}
func (t *followingTx) QueryRow(ctx context.Context, q string, args ...any) Row {
	if err := t.p.ensureCurrent(ctx, t.e); err != nil {
		return failedRow{err}
	}
	return t.Tx.QueryRow(ctx, q, args...)
}
func (t *followingTx) Query(ctx context.Context, q string, args ...any) (Rows, error) {
	if err := t.p.ensureCurrent(ctx, t.e); err != nil {
		return nil, err
	}
	return t.Tx.Query(ctx, q, args...)
}
func (t *followingTx) NextModuleDataRevision(ctx context.Context) (int64, error) {
	if err := t.p.ensureCurrent(ctx, t.e); err != nil {
		return 0, err
	}
	return t.Tx.NextModuleDataRevision(ctx)
}
func (t *followingTx) EnsureModuleDataRevision(ctx context.Context, n int64) error {
	if err := t.p.ensureCurrent(ctx, t.e); err != nil {
		return err
	}
	return t.Tx.EnsureModuleDataRevision(ctx, n)
}
func (p *FollowingPool) Acquire(ctx context.Context) (Conn, error) {
	e, err := p.acquire(ctx)
	if err != nil {
		return nil, err
	}
	c, err := e.pool.Acquire(ctx)
	if err != nil {
		p.release(e)
		return nil, err
	}
	return &followingConn{Conn: c, p: p, e: e}, nil
}

type followingConn struct {
	Conn
	p    *FollowingPool
	e    *primaryPool
	once sync.Once
}

func (c *followingConn) Release() { c.once.Do(func() { c.Conn.Release(); c.p.release(c.e) }) }
func (c *followingConn) Discard() { c.once.Do(func() { c.Conn.Discard(); c.p.release(c.e) }) }
func (c *followingConn) Exec(ctx context.Context, q string, args ...any) (CommandTag, error) {
	if err := c.p.ensureCurrent(ctx, c.e); err != nil {
		return nil, err
	}
	return c.Conn.Exec(ctx, q, args...)
}
func (c *followingConn) QueryRow(ctx context.Context, q string, args ...any) Row {
	if err := c.p.ensureCurrent(ctx, c.e); err != nil {
		return failedRow{err}
	}
	return c.Conn.QueryRow(ctx, q, args...)
}
func (c *followingConn) Query(ctx context.Context, q string, args ...any) (Rows, error) {
	if err := c.p.ensureCurrent(ctx, c.e); err != nil {
		return nil, err
	}
	return c.Conn.Query(ctx, q, args...)
}
func (c *followingConn) Begin(ctx context.Context) (Tx, error) {
	if err := c.p.ensureCurrent(ctx, c.e); err != nil {
		return nil, err
	}
	tx, err := c.Conn.Begin(ctx)
	if err != nil {
		return nil, err
	}
	// The connection owns the pool reference until Release or Discard.
	return &followingConnTx{Tx: tx, c: c}, nil
}

type followingConnTx struct {
	Tx
	c *followingConn
}

func (t *followingConnTx) Commit(ctx context.Context) error {
	if err := t.c.p.ensureCurrent(ctx, t.c.e); err != nil {
		_ = t.Tx.Rollback(context.Background())
		return err
	}
	return t.Tx.Commit(ctx)
}

var _ Pool = (*FollowingPool)(nil)

// UsePrimary holds a pool lease for the callback, bounded by the current
// discovery lease. It is intended for long-lived notification listeners.
func (p *FollowingPool) UsePrimary(ctx context.Context, fn func(context.Context, Pool)) error {
	if fn == nil {
		return topology.ErrPrimaryUnavailable
	}
	e, err := p.acquire(ctx)
	if err != nil {
		return err
	}
	defer p.release(e)
	p.mu.Lock()
	until := e.lease.ValidUntil
	p.mu.Unlock()
	child, cancel := context.WithDeadline(ctx, until)
	defer cancel()
	fn(child, e.pool)
	return nil
}
