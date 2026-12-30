package db

import (
	"context"
)

// WriteGuard checks externally enforced durability and fencing before writes
// and transaction commits. Read-only operations do not require a valid proof.
type WriteGuard interface{ Check(context.Context) error }

type GuardedPool struct {
	Pool
	Guard WriteGuard
}

func (p GuardedPool) PrepareWrite(ctx context.Context, query string, args ...any) (context.Context, func(), error) {
	return prepareWrite(ctx, p.Pool, query, args...)
}

func (p GuardedPool) Exec(ctx context.Context, q string, args ...any) (CommandTag, error) {
	if err := p.Guard.Check(ctx); err != nil {
		return nil, err
	}
	return p.Pool.Exec(ctx, q, args...)
}
func (p GuardedPool) QueryRow(ctx context.Context, q string, args ...any) Row {
	if !readStatement(q) {
		if err := p.Guard.Check(ctx); err != nil {
			return failedRow{err}
		}
	}
	return p.Pool.QueryRow(ctx, q, args...)
}
func (p GuardedPool) Query(ctx context.Context, q string, args ...any) (Rows, error) {
	if !readStatement(q) {
		if err := p.Guard.Check(ctx); err != nil {
			return nil, err
		}
	}
	return p.Pool.Query(ctx, q, args...)
}
func (p GuardedPool) Begin(ctx context.Context) (Tx, error) {
	tx, err := p.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &guardedTx{Tx: tx, guard: p.Guard}, nil
}
func (p GuardedPool) Acquire(ctx context.Context) (Conn, error) {
	c, err := p.Pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	return guardedConn{Conn: c, guard: p.Guard}, nil
}

type guardedConn struct {
	Conn
	guard WriteGuard
}

func (c guardedConn) PrepareWrite(ctx context.Context, query string, args ...any) (context.Context, func(), error) {
	return prepareWrite(ctx, c.Conn, query, args...)
}

func (c guardedConn) Exec(ctx context.Context, q string, args ...any) (CommandTag, error) {
	if err := c.guard.Check(ctx); err != nil {
		return nil, err
	}
	return c.Conn.Exec(ctx, q, args...)
}
func (c guardedConn) QueryRow(ctx context.Context, q string, args ...any) Row {
	if !readStatement(q) {
		if err := c.guard.Check(ctx); err != nil {
			return failedRow{err}
		}
	}
	return c.Conn.QueryRow(ctx, q, args...)
}
func (c guardedConn) Query(ctx context.Context, q string, args ...any) (Rows, error) {
	if !readStatement(q) {
		if err := c.guard.Check(ctx); err != nil {
			return nil, err
		}
	}
	return c.Conn.Query(ctx, q, args...)
}
func (c guardedConn) Begin(ctx context.Context) (Tx, error) {
	tx, err := c.Conn.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &guardedTx{Tx: tx, guard: c.guard}, nil
}

type guardedTx struct {
	Tx
	guard WriteGuard
	dirty bool
}

func (t *guardedTx) Exec(ctx context.Context, q string, args ...any) (CommandTag, error) {
	if !readStatement(q) {
		if err := t.guard.Check(ctx); err != nil {
			return nil, err
		}
		t.dirty = true
	}
	return t.Tx.Exec(ctx, q, args...)
}
func (t *guardedTx) QueryRow(ctx context.Context, q string, args ...any) Row {
	if !readStatement(q) {
		if err := t.guard.Check(ctx); err != nil {
			return failedRow{err}
		}
		t.dirty = true
	}
	return t.Tx.QueryRow(ctx, q, args...)
}
func (t *guardedTx) Query(ctx context.Context, q string, args ...any) (Rows, error) {
	if !readStatement(q) {
		if err := t.guard.Check(ctx); err != nil {
			return nil, err
		}
		t.dirty = true
	}
	return t.Tx.Query(ctx, q, args...)
}
func (t *guardedTx) NextModuleDataRevision(ctx context.Context) (int64, error) {
	if err := t.guard.Check(ctx); err != nil {
		return 0, err
	}
	t.dirty = true
	return t.Tx.NextModuleDataRevision(ctx)
}
func (t *guardedTx) EnsureModuleDataRevision(ctx context.Context, n int64) error {
	if err := t.guard.Check(ctx); err != nil {
		return err
	}
	t.dirty = true
	return t.Tx.EnsureModuleDataRevision(ctx, n)
}
func (t *guardedTx) Commit(ctx context.Context) error {
	if t.dirty {
		if err := t.guard.Check(ctx); err != nil {
			_ = t.Tx.Rollback(context.Background())
			return err
		}
	}
	return t.Tx.Commit(ctx)
}

var _ Pool = GuardedPool{}
