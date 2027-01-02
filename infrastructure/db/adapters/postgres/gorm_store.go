package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"

	sqldb "github.com/Zubrium/core/v3/infrastructure/db"
	"github.com/Zubrium/core/v3/infrastructure/db/adapters"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// gormPostgres uses GORM only for raw SQL and transaction management. The pgx
// pool remains the connection owner, including its dedicated notification path.
type gormPostgres struct {
	pool *pgxpool.Pool
	sql  *sql.DB
	db   *gorm.DB
	err  error
}

func openGORMPostgres(pool *pgxpool.Pool) *gormPostgres {
	p := &gormPostgres{pool: pool}
	if pool == nil {
		p.err = errors.New("nil PostgreSQL pool")
		return p
	}
	p.sql = stdlib.OpenDBFromPool(pool)
	p.db, p.err = gorm.Open(postgres.New(postgres.Config{Conn: p.sql}), &gorm.Config{
		SkipDefaultTransaction: true, DisableAutomaticPing: true,
		DisableForeignKeyConstraintWhenMigrating: true, Logger: logger.Discard,
	})
	return p
}

func bindGORM(query string, args []any) (string, []any, error) {
	protected, literals := adapters.ProtectSQLLiterals(query)
	var bound []any
	var bindErr error
	protected = adapters.PositionalParameter.ReplaceAllStringFunc(protected, func(s string) string {
		n, err := strconv.Atoi(s[1:])
		if err != nil || n < 1 || n > len(args) {
			bindErr = errors.New("invalid SQL parameter")
			return s
		}
		value := args[n-1]
		switch v := value.(type) {
		case []string:
			encoded, e := pgtype.NewMap().Encode(pgtype.TextArrayOID, pgtype.TextFormatCode, v, nil)
			if e != nil {
				bindErr = e
				return s
			}
			value = string(encoded)
		case []uuid.UUID:
			values := make([]string, len(v))
			for i := range v {
				values[i] = v[i].String()
			}
			encoded, e := pgtype.NewMap().Encode(pgtype.TextArrayOID, pgtype.TextFormatCode, values, nil)
			if e != nil {
				bindErr = e
				return s
			}
			value = string(encoded)
		case json.RawMessage:
			value = []byte(v)
		}
		bound = append(bound, value)
		return "?"
	})
	if bindErr != nil {
		return "", nil, bindErr
	}
	return adapters.RestoreSQLLiterals(protected, literals), bound, nil
}

type gormRow struct {
	row *sql.Row
	err error
}

func (r gormRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	return scanGORM(r.row.Scan, dest...)
}

type gormRows struct{ *sql.Rows }

func (r gormRows) Scan(dest ...any) error { return scanGORM(r.Rows.Scan, dest...) }

type arrayScanner struct {
	target any
	oid    uint32
}

func (s arrayScanner) Scan(value any) error {
	if value == nil {
		return nil
	}
	var data []byte
	switch v := value.(type) {
	case string:
		data = []byte(v)
	case []byte:
		data = v
	default:
		return fmt.Errorf("unsupported SQL array %T", value)
	}
	return pgtype.NewMap().Scan(s.oid, pgtype.TextFormatCode, data, s.target)
}
func scanGORM(scan func(...any) error, dest ...any) error {
	converted := append([]any(nil), dest...)
	for i, v := range converted {
		switch v.(type) {
		case *[]string:
			converted[i] = arrayScanner{v, pgtype.TextArrayOID}
		case *[]uuid.UUID:
			converted[i] = arrayScanner{v, pgtype.UUIDArrayOID}
		}
	}
	err := scan(converted...)
	if errors.Is(err, sql.ErrNoRows) {
		return sqldb.ErrNoRows
	}
	return err
}

type gormExecutor struct {
	db  *gorm.DB
	err error
}

func (e gormExecutor) Exec(ctx context.Context, query string, args ...any) (sqldb.CommandTag, error) {
	if e.err != nil {
		return nil, e.err
	}
	q, a, err := bindGORM(query, args)
	if err != nil {
		return nil, err
	}
	result := e.db.WithContext(ctx).Exec(q, a...)
	if result.Error != nil {
		return nil, result.Error
	}
	return adapters.GormResult(result.RowsAffected), nil
}
func (e gormExecutor) QueryRow(ctx context.Context, query string, args ...any) sqldb.Row {
	if e.err != nil {
		return gormRow{err: e.err}
	}
	q, a, err := bindGORM(query, args)
	if err != nil {
		return gormRow{err: err}
	}
	result := e.db.WithContext(ctx).Raw(q, a...)
	return gormRow{row: result.Row(), err: result.Error}
}
func (e gormExecutor) Query(ctx context.Context, query string, args ...any) (sqldb.Rows, error) {
	if e.err != nil {
		return nil, e.err
	}
	q, a, err := bindGORM(query, args)
	if err != nil {
		return nil, err
	}
	rows, err := e.db.WithContext(ctx).Raw(q, a...).Rows()
	if err != nil {
		return nil, err
	}
	return gormRows{rows}, nil
}
func (p *gormPostgres) executor() gormExecutor { return gormExecutor{p.db, p.err} }
func (p *gormPostgres) Exec(ctx context.Context, q string, a ...any) (sqldb.CommandTag, error) {
	return p.executor().Exec(ctx, q, a...)
}

// Pool-level single-row reads use pgx directly. Transactions still use their
// own executor so a read cannot escape the transaction.
func (p *gormPostgres) QueryRow(ctx context.Context, q string, a ...any) sqldb.Row {
	if p.err != nil {
		return gormRow{err: p.err}
	}
	return nativeRow{row: p.pool.QueryRow(ctx, q, a...)}
}

type nativeRow struct{ row pgx.Row }

func (r nativeRow) Scan(dest ...any) error {
	err := r.row.Scan(dest...)
	if errors.Is(err, pgx.ErrNoRows) {
		return sqldb.ErrNoRows
	}
	return err
}
func (p *gormPostgres) Query(ctx context.Context, q string, a ...any) (sqldb.Rows, error) {
	return p.executor().Query(ctx, q, a...)
}
func (p *gormPostgres) Begin(ctx context.Context) (sqldb.Tx, error) {
	return beginGORM(ctx, p.executor())
}
func (p *gormPostgres) Acquire(ctx context.Context) (sqldb.Conn, error) {
	if p.err != nil {
		return nil, p.err
	}
	c, err := p.sql.Conn(ctx)
	if err != nil {
		return nil, err
	}
	db := p.db.Session(&gorm.Session{Initialized: true, NewDB: true})
	db.Statement.ConnPool = c
	return &gormConn{gormExecutor: gormExecutor{db: db}, conn: c}, nil
}
func (p *gormPostgres) Close() error {
	if p.sql != nil {
		_ = p.sql.Close()
	}
	if p.pool != nil {
		p.pool.Close()
	}
	return nil
}

type gormConn struct {
	gormExecutor
	conn *sql.Conn
}

func (c *gormConn) Begin(ctx context.Context) (sqldb.Tx, error) {
	return beginGORM(ctx, c.gormExecutor)
}
func (c *gormConn) Release() {
	if c.conn != nil {
		_ = c.conn.Close()
		c.conn = nil
	}
}
func (c *gormConn) Discard() {
	if c.conn != nil {
		_ = c.conn.Raw(func(any) error { return driver.ErrBadConn })
		_ = c.conn.Close()
		c.conn = nil
	}
}

type gormTx struct{ gormExecutor }

func (t *gormTx) SupportsModuleDataReturning() bool { return true }

func beginGORM(ctx context.Context, e gormExecutor) (sqldb.Tx, error) {
	if e.err != nil {
		return nil, e.err
	}
	tx := e.db.WithContext(ctx).Begin()
	if tx.Error != nil {
		return nil, tx.Error
	}
	return &gormTx{gormExecutor{db: tx}}, nil
}
func (t *gormTx) NextModuleDataRevision(ctx context.Context) (int64, error) {
	var n int64
	err := t.QueryRow(ctx, `SELECT nextval('data.revision_seq') FROM (SELECT pg_advisory_xact_lock_shared(734981031)) AS revision_guard`).Scan(&n)
	return n, err
}
func (t *gormTx) Commit(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		_ = t.db.Rollback().Error
		return err
	}
	return t.db.Commit().Error
}
func (t *gormTx) Rollback(context.Context) error { return t.db.Rollback().Error }

// EnsureModuleDataRevision reserves imported revisions without allowing a
// concurrent allocator to race the sequence advance.
func (t *gormTx) EnsureModuleDataRevision(ctx context.Context, n int64) error {
	if n <= 0 || n == math.MaxInt64 {
		return errors.New("invalid revision floor")
	}
	var ok bool
	return t.QueryRow(ctx, `SELECT data.ensure_revision_floor($1)`, n).Scan(&ok)
}
