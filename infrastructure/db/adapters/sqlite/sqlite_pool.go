package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"sync"

	"github.com/Zubrium/core/v3/application/resource"
	sqldb "github.com/Zubrium/core/v3/infrastructure/db"
	"github.com/Zubrium/core/v3/infrastructure/db/adapters"
	"gorm.io/gorm"
	modernsqlite "modernc.org/sqlite"
)

type sqlExecutor interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

type sqlitePool struct{ database *SQLiteDatabase }
type writerLeaseKey struct{}
type sqliteTx struct {
	database      *SQLiteDatabase
	tx            *gorm.DB
	mu            sync.Mutex
	closed        bool
	notifications []string
	releaseWriter func()
	writerOnce    sync.Once
}

func (t *sqliteTx) SupportsModuleDataReturning() bool { return false }

type sqliteConn struct {
	database *SQLiteDatabase
	conn     *sql.Conn
	orm      *gorm.DB
	mu       sync.Mutex
	locks    map[string]func()
	closed   bool
}
type sqliteRow struct{ scan func(...any) error }
type sqliteRows struct{ rows *sql.Rows }
type sqliteTag struct{ affected int64 }

func (d *SQLiteDatabase) RelationalPool() sqldb.Pool { return sqlitePool{database: d} }

// PrepareWrite waits for SQLite's single writer before consuming a shared
// SQL permit. Advisory locks and notifications do not use the SQLite writer.
func (p sqlitePool) PrepareWrite(ctx context.Context, query string, args ...any) (context.Context, func(), error) {
	return p.database.prepareWrite(ctx, query, args...)
}

func (c *sqliteConn) PrepareWrite(ctx context.Context, query string, args ...any) (context.Context, func(), error) {
	if c == nil || c.conn == nil {
		return nil, nil, errors.New("SQLite connection is unavailable")
	}
	return c.database.prepareWrite(ctx, query, args...)
}

func (d *SQLiteDatabase) prepareWrite(ctx context.Context, query string, args ...any) (context.Context, func(), error) {
	if query != "" {
		if _, ok := adapters.Notification(query, args); ok || adapters.IsTransactionAdvisoryLock(query) {
			return ctx, func() {}, nil
		}
		if _, _, ok := adapters.AdvisoryCall(query, args); ok {
			return ctx, func() {}, nil
		}
	}
	if ctx == nil || d == nil {
		return nil, nil, errors.New("invalid SQLite writer configuration")
	}
	if ctx.Value(writerLeaseKey{}) == d {
		return ctx, func() {}, nil
	}
	release, err := d.acquireWriter(ctx)
	if err != nil {
		return nil, nil, err
	}
	return context.WithValue(ctx, writerLeaseKey{}, d), sync.OnceFunc(release), nil
}

func (p sqlitePool) Exec(ctx context.Context, query string, args ...any) (sqldb.CommandTag, error) {
	if p.database == nil || p.database.SQL == nil {
		return nil, errors.New("nil SQLite database")
	}
	if payload, ok := adapters.Notification(query, args); ok {
		p.database.publish([]string{payload})
		return sqliteTag{}, nil
	}
	if adapters.IsTransactionAdvisoryLock(query) {
		return sqliteTag{}, nil
	}
	rewritten, bound, err := rewriteSQL(query, args)
	if err != nil {
		return nil, err
	}
	release, err := p.database.acquireWriter(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	return sqliteGORMExec(ctx, p.database.orm, rewritten, bound...)
}

func (p sqlitePool) QueryRow(ctx context.Context, query string, args ...any) sqldb.Row {
	if p.database == nil || p.database.SQL == nil {
		return adapters.ErrorRow{Err: errors.New("nil SQLite database")}
	}
	if _, ok := adapters.Notification(query, args); ok {
		return adapters.ValueRow{Values: []any{int64(1)}}
	}
	if adapters.IsTransactionAdvisoryLock(query) {
		return adapters.ValueRow{Values: []any{int64(1)}}
	}
	if key, kind, ok := adapters.AdvisoryCall(query, args); ok {
		return p.database.advisoryRow(ctx, nil, key, kind)
	}
	rewritten, bound, err := rewriteSQL(query, args)
	if err != nil {
		return adapters.ErrorRow{Err: err}
	}
	return sqliteRow{scan: func(dest ...any) error {
		return adapters.NormalizeScanError(classifySQLiteError, p.database.orm.WithContext(ctx).Raw(rewritten, bound...).Row().Scan, dest...)
	}}
}

func (p sqlitePool) Query(ctx context.Context, query string, args ...any) (sqldb.Rows, error) {
	if p.database == nil || p.database.SQL == nil {
		return nil, errors.New("nil SQLite database")
	}
	rewritten, bound, err := rewriteSQL(query, args)
	if err != nil {
		return nil, err
	}
	rows, err := p.database.orm.WithContext(ctx).Raw(rewritten, bound...).Rows()
	if err != nil {
		return nil, classifySQLiteError(err)
	}
	return sqliteRows{rows: rows}, nil
}

func (p sqlitePool) Begin(ctx context.Context) (sqldb.Tx, error) {
	if p.database == nil || p.database.SQL == nil {
		return nil, errors.New("nil SQLite database")
	}
	release, err := p.database.acquireWriter(ctx)
	if err != nil {
		return nil, err
	}
	tx := p.database.orm.WithContext(ctx).Begin()
	if err := tx.Error; err != nil {
		release()
		return nil, classifySQLiteError(err)
	}
	return &sqliteTx{database: p.database, tx: tx, releaseWriter: release}, nil
}

// SQLite transactions start with BEGIN IMMEDIATE. Queue local writers before
// acquiring a connection so competing transactions cannot starve each other.
func (d *SQLiteDatabase) acquireWriter(ctx context.Context) (func(), error) {
	if ctx == nil || d.writerGate == nil || d.busyTimeout <= 0 {
		return nil, errors.New("invalid SQLite writer configuration")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if ctx.Value(writerLeaseKey{}) == d {
		return func() {}, nil
	}
	wait, cancel := context.WithTimeout(ctx, d.busyTimeout)
	defer cancel()
	if d.writerManager != nil {
		release, err := d.writerManager.Acquire(wait, resource.ClassOf(ctx))
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("%w: %w", sqldb.ErrBusy, err)
		}
		return release, nil
	}
	select {
	case d.writerGate <- struct{}{}:
		return func() { <-d.writerGate }, nil
	case <-wait.Done():
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, sqldb.ErrBusy
	}
}

func (t *sqliteTx) releaseWriterLock() {
	t.writerOnce.Do(func() {
		if t.releaseWriter != nil {
			t.releaseWriter()
		}
	})
}

func (p sqlitePool) Acquire(ctx context.Context) (sqldb.Conn, error) {
	if p.database == nil || p.database.SQL == nil {
		return nil, errors.New("nil SQLite database")
	}
	conn, err := p.database.SQL.Conn(ctx)
	if err != nil {
		return nil, classifySQLiteError(err)
	}
	orm := p.database.orm.Session(&gorm.Session{Initialized: true, NewDB: true})
	orm.Statement.ConnPool = conn
	return &sqliteConn{database: p.database, conn: conn, orm: orm, locks: make(map[string]func())}, nil
}

func (p sqlitePool) Close() error {
	if p.database == nil {
		return nil
	}
	return p.database.Close()
}

func (t *sqliteTx) Exec(ctx context.Context, query string, args ...any) (sqldb.CommandTag, error) {
	if t == nil || t.tx == nil {
		return nil, errors.New("SQLite transaction is unavailable")
	}
	if payload, ok := adapters.Notification(query, args); ok {
		t.mu.Lock()
		t.notifications = append(t.notifications, payload)
		t.mu.Unlock()
		return sqliteTag{}, nil
	}
	if adapters.IsTransactionAdvisoryLock(query) {
		return sqliteTag{}, nil
	}
	rewritten, bound, err := rewriteSQL(query, args)
	if err != nil {
		return nil, err
	}
	return sqliteGORMExec(ctx, t.tx, rewritten, bound...)
}

func (t *sqliteTx) QueryRow(ctx context.Context, query string, args ...any) sqldb.Row {
	if t == nil || t.tx == nil {
		return adapters.ErrorRow{Err: errors.New("SQLite transaction is unavailable")}
	}
	if _, ok := adapters.Notification(query, args); ok {
		return adapters.ValueRow{Values: []any{int64(1)}}
	}
	if adapters.IsTransactionAdvisoryLock(query) {
		return adapters.ValueRow{Values: []any{int64(1)}}
	}
	rewritten, bound, err := rewriteSQL(query, args)
	if err != nil {
		return adapters.ErrorRow{Err: err}
	}
	return sqliteRow{scan: func(dest ...any) error {
		return adapters.NormalizeScanError(classifySQLiteError, t.tx.WithContext(ctx).Raw(rewritten, bound...).Row().Scan, dest...)
	}}
}

func (t *sqliteTx) Query(ctx context.Context, query string, args ...any) (sqldb.Rows, error) {
	if t == nil || t.tx == nil {
		return nil, errors.New("SQLite transaction is unavailable")
	}
	rewritten, bound, err := rewriteSQL(query, args)
	if err != nil {
		return nil, err
	}
	rows, err := t.tx.WithContext(ctx).Raw(rewritten, bound...).Rows()
	if err != nil {
		return nil, classifySQLiteError(err)
	}
	return sqliteRows{rows: rows}, nil
}

func (t *sqliteTx) NextModuleDataRevision(ctx context.Context) (int64, error) {
	if t == nil || t.tx == nil {
		return 0, errors.New("SQLite transaction is unavailable")
	}
	var revision int64
	err := t.tx.WithContext(ctx).Raw(`UPDATE data_revision_seq SET value=value+1 WHERE singleton=1 RETURNING value`).Row().Scan(&revision)
	if err != nil {
		return 0, fmt.Errorf("allocate SQLite module data revision: %w", classifySQLiteError(err))
	}
	return revision, nil
}

func (t *sqliteTx) Commit(ctx context.Context) error {
	if t == nil || t.tx == nil {
		return errors.New("SQLite transaction is unavailable")
	}
	defer t.releaseWriterLock()
	if err := ctx.Err(); err != nil {
		_ = t.Rollback(context.Background())
		return err
	}
	if err := t.tx.Commit().Error; err != nil {
		return classifySQLiteError(err)
	}
	t.mu.Lock()
	notifications := append([]string(nil), t.notifications...)
	t.closed = true
	t.mu.Unlock()
	t.database.publish(notifications)
	return nil
}

func (t *sqliteTx) Rollback(_ context.Context) error {
	if t == nil || t.tx == nil {
		return nil
	}
	defer t.releaseWriterLock()
	err := t.tx.Rollback().Error
	t.mu.Lock()
	t.closed = true
	t.notifications = nil
	t.mu.Unlock()
	if errors.Is(err, sql.ErrTxDone) {
		return nil
	}
	return classifySQLiteError(err)
}

func (c *sqliteConn) Exec(ctx context.Context, query string, args ...any) (sqldb.CommandTag, error) {
	if c == nil || c.conn == nil {
		return nil, errors.New("SQLite connection is unavailable")
	}
	if key, kind, ok := adapters.AdvisoryCall(query, args); ok {
		if kind == "lock" {
			if err := c.acquire(ctx, key); err != nil {
				return nil, err
			}
			return sqliteTag{}, nil
		}
		if kind == "unlock" {
			return sqliteTag{}, errors.New("advisory unlock requires QueryRow")
		}
	}
	if adapters.IsTransactionAdvisoryLock(query) {
		return sqliteTag{}, nil
	}
	if payload, ok := adapters.Notification(query, args); ok {
		c.database.publish([]string{payload})
		return sqliteTag{}, nil
	}
	rewritten, bound, err := rewriteSQL(query, args)
	if err != nil {
		return nil, err
	}
	release, err := c.database.acquireWriter(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	return sqliteGORMExec(ctx, c.orm, rewritten, bound...)
}

func (c *sqliteConn) QueryRow(ctx context.Context, query string, args ...any) sqldb.Row {
	if c == nil || c.conn == nil {
		return adapters.ErrorRow{Err: errors.New("SQLite connection is unavailable")}
	}
	if key, kind, ok := adapters.AdvisoryCall(query, args); ok {
		return c.database.advisoryRow(ctx, c, key, kind)
	}
	rewritten, bound, err := rewriteSQL(query, args)
	if err != nil {
		return adapters.ErrorRow{Err: err}
	}
	return sqliteRow{scan: func(dest ...any) error {
		return adapters.NormalizeScanError(classifySQLiteError, c.orm.WithContext(ctx).Raw(rewritten, bound...).Row().Scan, dest...)
	}}
}

func (c *sqliteConn) Query(ctx context.Context, query string, args ...any) (sqldb.Rows, error) {
	if c == nil || c.conn == nil {
		return nil, errors.New("SQLite connection is unavailable")
	}
	rewritten, bound, err := rewriteSQL(query, args)
	if err != nil {
		return nil, err
	}
	rows, err := c.orm.WithContext(ctx).Raw(rewritten, bound...).Rows()
	if err != nil {
		return nil, classifySQLiteError(err)
	}
	return sqliteRows{rows: rows}, nil
}

func (c *sqliteConn) Begin(ctx context.Context) (sqldb.Tx, error) {
	if c == nil || c.conn == nil {
		return nil, errors.New("SQLite connection is unavailable")
	}
	release, err := c.database.acquireWriter(ctx)
	if err != nil {
		return nil, err
	}
	tx := c.orm.WithContext(ctx).Begin()
	if err := tx.Error; err != nil {
		release()
		return nil, classifySQLiteError(err)
	}
	return &sqliteTx{database: c.database, tx: tx, releaseWriter: release}, nil
}

func (c *sqliteConn) Release() {
	if c == nil {
		return
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	for key, release := range c.locks {
		release()
		delete(c.locks, key)
	}
	conn := c.conn
	c.conn = nil
	c.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
}

func (c *sqliteConn) Discard() { c.Release() }

func (c *sqliteConn) acquire(ctx context.Context, key string) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return errors.New("SQLite connection is unavailable")
	}
	if _, exists := c.locks[key]; exists {
		c.mu.Unlock()
		return nil
	}
	c.mu.Unlock()
	release, err := c.database.advisory.acquire(ctx, key)
	if err != nil {
		return err
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		release()
		return errors.New("SQLite connection is unavailable")
	}
	if previous, exists := c.locks[key]; exists {
		c.mu.Unlock()
		release()
		_ = previous
		return nil
	}
	c.locks[key] = release
	c.mu.Unlock()
	return nil
}

func (c *sqliteConn) unlock(key string) bool {
	c.mu.Lock()
	release, exists := c.locks[key]
	delete(c.locks, key)
	c.mu.Unlock()
	if exists {
		release()
	}
	return exists
}

func rowsAffected(result sql.Result) (sqliteTag, error) {
	count, err := result.RowsAffected()
	return sqliteTag{affected: count}, err
}

func (t sqliteTag) RowsAffected() int64 { return t.affected }

func (r sqliteRow) Scan(dest ...any) error {
	return adapters.NormalizeScanError(classifySQLiteError, r.scan, dest...)
}

func (r sqliteRows) Next() bool { return r.rows.Next() }
func (r sqliteRows) Scan(dest ...any) error {
	return adapters.NormalizeScanError(classifySQLiteError, r.rows.Scan, dest...)
}
func (r sqliteRows) Err() error   { return classifySQLiteError(r.rows.Err()) }
func (r sqliteRows) Close() error { return r.rows.Close() }

func classifySQLiteError(err error) error {
	if err == nil {
		return nil
	}
	var sqliteErr *modernsqlite.Error
	if errors.As(err, &sqliteErr) {
		if sqliteErr.Code() == 2067 || sqliteErr.Code() == 1555 {
			return fmt.Errorf("%w: %w", sqldb.ErrUniqueViolation, err)
		}
		if sqliteErr.Code()&0xff == 5 {
			return fmt.Errorf("%w: %w", sqldb.ErrBusy, err)
		}
	}
	return err
}

type advisoryLocks struct {
	mu    sync.Mutex
	locks map[string]*advisoryLock
}
type advisoryLock struct {
	token      chan struct{}
	references int
}

func (m *advisoryLocks) acquire(ctx context.Context, key string) (func(), error) {
	if ctx == nil || key == "" {
		return nil, errors.New("invalid SQLite advisory lock")
	}
	m.mu.Lock()
	if m.locks == nil {
		m.locks = make(map[string]*advisoryLock)
	}
	lock := m.locks[key]
	if lock == nil {
		lock = &advisoryLock{token: make(chan struct{}, 1)}
		lock.token <- struct{}{}
		m.locks[key] = lock
	}
	lock.references++
	m.mu.Unlock()
	select {
	case <-ctx.Done():
		m.releaseReference(key, lock)
		return nil, ctx.Err()
	case <-lock.token:
		var once sync.Once
		return func() { once.Do(func() { lock.token <- struct{}{}; m.releaseReference(key, lock) }) }, nil
	}
}

func (m *advisoryLocks) tryAcquire(key string) (func(), bool) {
	m.mu.Lock()
	if m.locks == nil {
		m.locks = make(map[string]*advisoryLock)
	}
	lock := m.locks[key]
	if lock == nil {
		lock = &advisoryLock{token: make(chan struct{}, 1)}
		lock.token <- struct{}{}
		m.locks[key] = lock
	}
	lock.references++
	m.mu.Unlock()
	select {
	case <-lock.token:
		var once sync.Once
		return func() { once.Do(func() { lock.token <- struct{}{}; m.releaseReference(key, lock) }) }, true
	default:
		m.releaseReference(key, lock)
		return nil, false
	}
}

func (m *advisoryLocks) releaseReference(key string, lock *advisoryLock) {
	m.mu.Lock()
	defer m.mu.Unlock()
	lock.references--
	if lock.references == 0 {
		delete(m.locks, key)
	}
}

func (d *SQLiteDatabase) advisoryRow(ctx context.Context, conn *sqliteConn, key, kind string) sqldb.Row {
	if key == "" {
		return adapters.ErrorRow{Err: errors.New("SQLite advisory lock key is missing")}
	}
	switch kind {
	case "unlock":
		if conn == nil {
			return adapters.ValueRow{Values: []any{false}}
		}
		return adapters.ValueRow{Values: []any{conn.unlock(key)}}
	case "try":
		release, ok := d.advisory.tryAcquire(key)
		if ok && conn != nil {
			conn.mu.Lock()
			conn.locks[key] = release
			conn.mu.Unlock()
		} else if ok {
			release()
		}
		return adapters.ValueRow{Values: []any{ok}}
	case "lock":
		if conn == nil {
			return adapters.ErrorRow{Err: errors.New("SQLite advisory lock requires a connection")}
		}
		if err := conn.acquire(ctx, key); err != nil {
			return adapters.ErrorRow{Err: err}
		}
		return adapters.ValueRow{Values: []any{true}}
	default:
		return adapters.ErrorRow{Err: errors.New("unsupported SQLite advisory lock operation")}
	}
}

var _ sqldb.Pool = sqlitePool{}
var _ sqldb.Tx = (*sqliteTx)(nil)
var _ sqldb.Conn = (*sqliteConn)(nil)

var _ = (*modernsqlite.Error)(nil)

func sqliteGORMExec(ctx context.Context, orm *gorm.DB, query string, args ...any) (sqldb.CommandTag, error) {
	result := orm.WithContext(ctx).Exec(query, args...)
	if result.Error != nil {
		return nil, classifySQLiteError(result.Error)
	}
	return sqliteTag{affected: result.RowsAffected}, nil
}

func (t *sqliteTx) EnsureModuleDataRevision(ctx context.Context, n int64) error {
	if n <= 0 || n == math.MaxInt64 {
		return errors.New("invalid revision floor")
	}
	if _, err := t.Exec(ctx, `UPDATE data.revision_seq SET value=GREATEST(value,$1) WHERE singleton=1`, n); err != nil {
		return err
	}
	var value int64
	if err := t.QueryRow(ctx, `SELECT value FROM data.revision_seq WHERE singleton=1`).Scan(&value); err != nil {
		return err
	}
	if value < n {
		return errors.New("missing revision allocator")
	}
	return nil
}
