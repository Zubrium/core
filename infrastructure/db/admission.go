package db

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/Zubrium/core/v3/application/resource"
	"github.com/Zubrium/core/v3/domain/files"
)

// ErrOverloaded is returned before an operation is submitted to the database.
var ErrOverloaded = fmt.Errorf("%w: %w", files.ErrUnavailable, resource.ErrOverloaded)

// LimitedPool bounds SQL operations and holds a lease for the lifetime of
// transactions and result sets. Explicit connections use a separate budget.
type LimitedPool struct {
	Pool
	Manager *resource.Manager
}

func (p LimitedPool) acquire(ctx context.Context) (func(), error) {
	release, err := p.Manager.Acquire(ctx, resource.ClassOf(ctx))
	return admissionResult(release, err)
}

func admissionResult(release func(), err error) (func(), error) {
	if errors.Is(err, resource.ErrOverloaded) {
		return nil, fmt.Errorf("%w: %w", ErrOverloaded, err)
	}
	if err == resource.ErrClosed {
		return nil, fmt.Errorf("%w: %w", files.ErrUnavailable, err)
	}
	return release, err
}

type failedRow struct{ err error }

func (r failedRow) Scan(...any) error { return r.err }

type leasedRow struct {
	Row
	release func()
}

func (r leasedRow) Scan(dest ...any) error { defer r.release(); return r.Row.Scan(dest...) }

type leasedRows struct {
	Rows
	release func()
}

func (r *leasedRows) Next() bool {
	ok := r.Rows.Next()
	if !ok {
		_ = r.Close()
	}
	return ok
}
func (r *leasedRows) Close() error { defer r.release(); return r.Rows.Close() }
func (p LimitedPool) Exec(ctx context.Context, q string, args ...any) (CommandTag, error) {
	ctx, writeDone, err := prepareWrite(ctx, p.Pool, q, args...)
	if err != nil {
		return nil, err
	}
	defer writeDone()
	release, err := p.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	return p.Pool.Exec(ctx, q, args...)
}
func (p LimitedPool) QueryRow(ctx context.Context, q string, args ...any) Row {
	release, err := p.acquire(ctx)
	if err != nil {
		return failedRow{err}
	}
	return leasedRow{p.Pool.QueryRow(ctx, q, args...), release}
}
func (p LimitedPool) Query(ctx context.Context, q string, args ...any) (Rows, error) {
	release, err := p.acquire(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := p.Pool.Query(ctx, q, args...)
	if err != nil {
		release()
		return nil, err
	}
	return &leasedRows{rows, release}, nil
}

type leasedTx struct {
	Tx
	release func()
}

func (t *leasedTx) Commit(ctx context.Context) error   { defer t.release(); return t.Tx.Commit(ctx) }
func (t *leasedTx) Rollback(ctx context.Context) error { defer t.release(); return t.Tx.Rollback(ctx) }
func (p LimitedPool) Begin(ctx context.Context) (Tx, error) {
	ctx, writeDone, err := prepareWrite(ctx, p.Pool, "")
	if err != nil {
		return nil, err
	}
	release, err := p.acquire(ctx)
	if err != nil {
		writeDone()
		return nil, err
	}
	tx, err := p.Pool.Begin(ctx)
	if err != nil {
		release()
		writeDone()
		return nil, err
	}
	return &leasedTx{tx, sync.OnceFunc(func() { writeDone(); release() })}, nil
}

type leasedConn struct {
	Conn
	manager *resource.Manager
	release func()
	once    sync.Once
}

func (c *leasedConn) acquire(ctx context.Context) (func(), error) {
	return (LimitedPool{Manager: c.manager}).acquire(ctx)
}

func (c *leasedConn) Exec(ctx context.Context, q string, args ...any) (CommandTag, error) {
	ctx, writeDone, err := prepareWrite(ctx, c.Conn, q, args...)
	if err != nil {
		return nil, err
	}
	defer writeDone()
	release, err := c.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	return c.Conn.Exec(ctx, q, args...)
}

func (c *leasedConn) QueryRow(ctx context.Context, q string, args ...any) Row {
	release, err := c.acquire(ctx)
	if err != nil {
		return failedRow{err}
	}
	return leasedRow{c.Conn.QueryRow(ctx, q, args...), release}
}

func (c *leasedConn) Query(ctx context.Context, q string, args ...any) (Rows, error) {
	release, err := c.acquire(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := c.Conn.Query(ctx, q, args...)
	if err != nil {
		release()
		return nil, err
	}
	return &leasedRows{rows, release}, nil
}

func (c *leasedConn) Begin(ctx context.Context) (Tx, error) {
	ctx, writeDone, err := prepareWrite(ctx, c.Conn, "")
	if err != nil {
		return nil, err
	}
	release, err := c.acquire(ctx)
	if err != nil {
		writeDone()
		return nil, err
	}
	tx, err := c.Conn.Begin(ctx)
	if err != nil {
		release()
		writeDone()
		return nil, err
	}
	return &leasedTx{tx, sync.OnceFunc(func() { writeDone(); release() })}, nil
}

func (c *leasedConn) Release() { c.once.Do(func() { defer c.release(); c.Conn.Release() }) }
func (c *leasedConn) Discard() { c.once.Do(func() { defer c.release(); c.Conn.Discard() }) }
func (p LimitedPool) Acquire(ctx context.Context) (Conn, error) {
	release, err := admissionResult(p.Manager.AcquirePinned(ctx, resource.ClassOf(ctx)))
	if err != nil {
		return nil, err
	}
	conn, err := p.Pool.Acquire(ctx)
	if err != nil {
		release()
		return nil, err
	}
	return &leasedConn{Conn: conn, manager: p.Manager, release: release}, nil
}

var _ Pool = LimitedPool{}
