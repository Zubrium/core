package postgres

import (
	"context"
	"errors"
	"math"

	sqldb "github.com/Zubrium/core/v3/infrastructure/db"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func WrapPostgreSQL(pool *pgxpool.Pool) sqldb.Pool { return openGORMPostgres(pool) }

func WrapPostgreSQLConn(conn *pgxpool.Conn) sqldb.Conn {
	if conn == nil {
		return nil
	}
	return &postgresConn{conn: conn}
}

type postgresTag struct{ pgconn.CommandTag }

func (t postgresTag) RowsAffected() int64 { return t.CommandTag.RowsAffected() }

type postgresRows struct{ pgx.Rows }

func (r postgresRows) Close() error { r.Rows.Close(); return nil }

type postgresTx struct{ pgx.Tx }

func (t postgresTx) SupportsModuleDataReturning() bool { return true }

func (t postgresTx) Exec(ctx context.Context, query string, args ...any) (sqldb.CommandTag, error) {
	tag, err := t.Tx.Exec(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return postgresTag{tag}, nil
}
func (t postgresTx) QueryRow(ctx context.Context, query string, args ...any) sqldb.Row {
	return t.Tx.QueryRow(ctx, query, args...)
}
func (t postgresTx) Query(ctx context.Context, query string, args ...any) (sqldb.Rows, error) {
	rows, err := t.Tx.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return postgresRows{rows}, nil
}
func (t postgresTx) NextModuleDataRevision(ctx context.Context) (int64, error) {
	var revision int64
	err := t.Tx.QueryRow(ctx, `SELECT nextval('data.revision_seq') FROM (SELECT pg_advisory_xact_lock_shared(734981031)) AS revision_guard`).Scan(&revision)
	return revision, err
}
func (t postgresTx) Commit(ctx context.Context) error   { return t.Tx.Commit(ctx) }
func (t postgresTx) Rollback(ctx context.Context) error { return t.Tx.Rollback(ctx) }

type postgresConn struct{ conn *pgxpool.Conn }

func (c *postgresConn) Exec(ctx context.Context, query string, args ...any) (sqldb.CommandTag, error) {
	tag, err := c.conn.Exec(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return postgresTag{tag}, nil
}
func (c *postgresConn) QueryRow(ctx context.Context, query string, args ...any) sqldb.Row {
	return c.conn.QueryRow(ctx, query, args...)
}
func (c *postgresConn) Query(ctx context.Context, query string, args ...any) (sqldb.Rows, error) {
	rows, err := c.conn.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return postgresRows{rows}, nil
}
func (c *postgresConn) Begin(ctx context.Context) (sqldb.Tx, error) {
	tx, err := c.conn.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return postgresTx{tx}, nil
}
func (c *postgresConn) Release() {
	if c.conn != nil {
		c.conn.Release()
		c.conn = nil
	}
}
func (c *postgresConn) Discard() {
	if c.conn == nil {
		return
	}
	ctx := context.Background()
	_ = c.conn.Hijack().Close(ctx)
	c.conn = nil
}

// EnsureModuleDataRevision reserves imported revisions without allowing a
// concurrent allocator to race the sequence advance.
func (t postgresTx) EnsureModuleDataRevision(ctx context.Context, n int64) error {
	if n <= 0 || n == math.MaxInt64 {
		return errors.New("invalid revision floor")
	}
	var ok bool
	return t.QueryRow(ctx, `SELECT data.ensure_revision_floor($1)`, n).Scan(&ok)
}
