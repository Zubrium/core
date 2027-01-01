package mariadb

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"time"

	sqldb "github.com/Zubrium/core/v3/infrastructure/db"
	"github.com/Zubrium/core/v3/infrastructure/db/adapters"
	mysqlDriver "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	gormmysql "gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type MariaDB struct {
	sql *sql.DB
	orm *gorm.DB
}

type MariaDBConfig struct {
	URL                                      string
	MinConnections, MaxConnections           int
	ConnectTimeout, MaxLifetime, MaxIdleTime time.Duration
}

func OpenMariaDB(ctx context.Context, cfg MariaDBConfig) (*MariaDB, error) {
	return openMariaDB(ctx, cfg, false)
}

// OpenDurableMariaDB verifies every new physical connection before use.
func OpenDurableMariaDB(ctx context.Context, cfg MariaDBConfig) (*MariaDB, error) {
	return openMariaDB(ctx, cfg, true)
}

func openMariaDB(ctx context.Context, cfg MariaDBConfig, durable bool) (*MariaDB, error) {
	if ctx == nil || cfg.MinConnections < 0 || cfg.MaxConnections < 1 || cfg.MinConnections > cfg.MaxConnections ||
		cfg.ConnectTimeout <= 0 || cfg.MaxLifetime <= 0 || cfg.MaxIdleTime <= 0 {
		return nil, errors.New("invalid MariaDB connection limits")
	}
	driverConfig, err := MariaURLConfig(cfg.URL)
	if err != nil {
		return nil, err
	}
	driverConfig.Timeout = cfg.ConnectTimeout
	// The MySQL driver escapes bound values using the server SQL mode. Sending
	// each short query in one round trip avoids a prepare/execute pair per read.
	driverConfig.InterpolateParams = true
	driverConfig.ParseTime = true
	driverConfig.Loc = time.UTC
	driverConfig.Params = map[string]string{"time_zone": "'+00:00'", "sql_mode": "'STRICT_ALL_TABLES,NO_BACKSLASH_ESCAPES'"}
	connector, err := mysqlDriver.NewConnector(driverConfig)
	if err != nil {
		return nil, errors.New("invalid MariaDB connection configuration")
	}
	if durable {
		connector = durableConnector{connector}
	}
	sqlDB := sql.OpenDB(connector)
	sqlDB.SetMaxOpenConns(cfg.MaxConnections)
	sqlDB.SetMaxIdleConns(cfg.MaxConnections)
	sqlDB.SetConnMaxLifetime(cfg.MaxLifetime)
	sqlDB.SetConnMaxIdleTime(cfg.MaxIdleTime)
	connectCtx, cancel := context.WithTimeout(ctx, cfg.ConnectTimeout)
	defer cancel()
	if err := sqlDB.PingContext(connectCtx); err != nil {
		_ = sqlDB.Close()
		var inspection durabilityInspectionError
		if errors.As(err, &inspection) {
			return nil, fmt.Errorf("verify MariaDB durability: %w", inspection)
		}
		return nil, errors.New("connect to MariaDB failed")
	}
	orm, err := gorm.Open(gormmysql.New(gormmysql.Config{Conn: sqlDB, SkipInitializeWithVersion: true, DontSupportRenameIndex: true}), &gorm.Config{
		SkipDefaultTransaction: true, DisableAutomaticPing: true, DisableForeignKeyConstraintWhenMigrating: true, Logger: logger.Discard,
	})
	if err != nil {
		_ = sqlDB.Close()
		return nil, errors.New("initialize MariaDB persistence failed")
	}
	return &MariaDB{sql: sqlDB, orm: orm}, nil
}

func (d *MariaDB) Close() error {
	if d == nil || d.sql == nil {
		return nil
	}
	return d.sql.Close()
}

// sqlExecutor is implemented by *sql.DB, *sql.Conn and *sql.Tx.
type sqlExecutor interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}
type mariaExecutor struct{ sql sqlExecutor }

func (e mariaExecutor) Exec(ctx context.Context, q string, args ...any) (sqldb.CommandTag, error) {
	if _, ok := adapters.Notification(q, args); ok {
		return adapters.GormResult(0), nil
	}
	rewritten, bound, err := rewriteMariaSQL(q, args)
	if err != nil {
		return nil, err
	}
	result, err := e.sql.ExecContext(ctx, rewritten, bound...)
	if err != nil {
		return nil, classifyMariaError(err)
	}
	affected, err := result.RowsAffected()
	return adapters.GormResult(affected), classifyMariaError(err)
}
func (e mariaExecutor) QueryRow(ctx context.Context, q string, args ...any) sqldb.Row {
	rewritten, bound, err := rewriteMariaSQL(q, args)
	if err != nil {
		return adapters.ErrorRow{Err: err}
	}
	return mariaRow{scan: func(dest ...any) error {
		return scanMaria(e.sql.QueryRowContext(ctx, rewritten, bound...).Scan, dest...)
	}}
}
func (e mariaExecutor) Query(ctx context.Context, q string, args ...any) (sqldb.Rows, error) {
	rewritten, bound, err := rewriteMariaSQL(q, args)
	if err != nil {
		return nil, err
	}
	rows, err := e.sql.QueryContext(ctx, rewritten, bound...)
	if err != nil {
		return nil, classifyMariaError(err)
	}
	return mariaRows{rows}, nil
}

type mariaRow struct{ scan func(...any) error }

func (r mariaRow) Scan(dest ...any) error { return r.scan(dest...) }

type mariaRows struct{ *sql.Rows }

func (r mariaRows) Scan(dest ...any) error { return scanMaria(r.Rows.Scan, dest...) }
func (r mariaRows) Err() error             { return classifyMariaError(r.Rows.Err()) }

type mariaArrayScanner struct{ target any }

func (s mariaArrayScanner) Scan(value any) error {
	if value == nil {
		return nil
	}
	var raw []byte
	switch v := value.(type) {
	case string:
		raw = []byte(v)
	case []byte:
		raw = v
	default:
		return fmt.Errorf("invalid MariaDB array %T", value)
	}
	var items []*string
	if err := json.Unmarshal(raw, &items); err != nil {
		return err
	}
	switch target := s.target.(type) {
	case *[]string:
		*target = make([]string, 0, len(items))
		for _, item := range items {
			if item != nil {
				*target = append(*target, *item)
			}
		}
	case *[]uuid.UUID:
		*target = make([]uuid.UUID, 0, len(items))
		for _, item := range items {
			if item != nil {
				id, err := uuid.Parse(*item)
				if err != nil {
					return err
				}
				*target = append(*target, id)
			}
		}
	}
	return nil
}
func scanMaria(scan func(...any) error, dest ...any) error {
	converted := append([]any(nil), dest...)
	for i, target := range converted {
		switch target.(type) {
		case *[]string, *[]uuid.UUID:
			converted[i] = mariaArrayScanner{target}
		}
	}
	return adapters.NormalizeScanError(classifyMariaError, scan, converted...)
}

func (d *MariaDB) Exec(ctx context.Context, q string, args ...any) (sqldb.CommandTag, error) {
	return (mariaExecutor{d.sql}).Exec(ctx, q, args...)
}
func (d *MariaDB) QueryRow(ctx context.Context, q string, args ...any) sqldb.Row {
	return (mariaExecutor{d.sql}).QueryRow(ctx, q, args...)
}
func (d *MariaDB) Query(ctx context.Context, q string, args ...any) (sqldb.Rows, error) {
	return (mariaExecutor{d.sql}).Query(ctx, q, args...)
}
func (d *MariaDB) Acquire(ctx context.Context) (sqldb.Conn, error) {
	conn, err := d.sql.Conn(ctx)
	if err != nil {
		return nil, classifyMariaError(err)
	}
	return &mariaConn{mariaExecutor: mariaExecutor{conn}, conn: conn, locks: make(map[string]bool)}, nil
}
func (d *MariaDB) Begin(ctx context.Context) (sqldb.Tx, error) {
	conn, err := d.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		conn.Release()
		return nil, err
	}
	tx.(*mariaTx).owned = true
	return tx, nil
}

type mariaConn struct {
	mariaExecutor
	conn  *sql.Conn
	locks map[string]bool
}

func mariaLockName(key string) string {
	sum := sha256.Sum256([]byte("zubrium-core:" + key))
	return hex.EncodeToString(sum[:])
}
func (c *mariaConn) lock(ctx context.Context, key string, wait bool) (bool, error) {
	if c.locks[key] {
		return true, nil
	}
	name := mariaLockName(key)
	for {
		var acquired sql.NullInt64
		if err := c.conn.QueryRowContext(ctx, "SELECT GET_LOCK(?,0)", name).Scan(&acquired); err != nil {
			return false, classifyMariaError(err)
		}
		if !acquired.Valid {
			return false, errors.New("MariaDB advisory lock unavailable")
		}
		if acquired.Int64 == 1 {
			c.locks[key] = true
			return true, nil
		}
		if !wait {
			return false, nil
		}
		if !adapters.WaitListener(ctx, 10*time.Millisecond) {
			return false, ctx.Err()
		}
	}
}
func (c *mariaConn) unlock(ctx context.Context, key string) (bool, error) {
	var released sql.NullInt64
	if err := c.conn.QueryRowContext(ctx, "SELECT RELEASE_LOCK(?)", mariaLockName(key)).Scan(&released); err != nil {
		return false, classifyMariaError(err)
	}
	delete(c.locks, key)
	return released.Valid && released.Int64 == 1, nil
}
func (c *mariaConn) Exec(ctx context.Context, q string, args ...any) (sqldb.CommandTag, error) {
	if key, kind, ok := adapters.AdvisoryCall(q, args); ok && kind == "lock" {
		_, err := c.lock(ctx, key, true)
		return adapters.GormResult(0), err
	}
	return c.mariaExecutor.Exec(ctx, q, args...)
}
func (c *mariaConn) QueryRow(ctx context.Context, q string, args ...any) sqldb.Row {
	if key, kind, ok := adapters.AdvisoryCall(q, args); ok {
		var value bool
		var err error
		switch kind {
		case "try":
			value, err = c.lock(ctx, key, false)
		case "unlock":
			value, err = c.unlock(ctx, key)
		default:
			err = errors.New("unsupported MariaDB advisory query")
		}
		if err != nil {
			return adapters.ErrorRow{Err: err}
		}
		return adapters.ValueRow{Values: []any{value}}
	}
	return c.mariaExecutor.QueryRow(ctx, q, args...)
}
func (c *mariaConn) Begin(ctx context.Context) (sqldb.Tx, error) {
	tx, err := c.conn.BeginTx(ctx, nil)
	if err != nil {
		return nil, classifyMariaError(err)
	}
	return &mariaTx{mariaExecutor: mariaExecutor{tx}, tx: tx, conn: c}, nil
}
func (c *mariaConn) Release() {
	if c.conn == nil {
		return
	}
	if len(c.locks) != 0 {
		c.Discard()
		return
	}
	_ = c.conn.Close()
	c.conn = nil
}
func (c *mariaConn) Discard() {
	if c.conn != nil {
		_ = c.conn.Raw(func(any) error { return driver.ErrBadConn })
		_ = c.conn.Close()
		c.conn = nil
	}
}

var mariaXactKey = regexp.MustCompile(`hashtext\('([a-z0-9_]+)'\)`)

type mariaTx struct {
	mariaExecutor
	tx        *sql.Tx
	conn      *mariaConn
	xactLocks []string
	owned     bool
	closed    bool
}

func (t *mariaTx) Exec(ctx context.Context, q string, args ...any) (sqldb.CommandTag, error) {
	if adapters.IsTransactionAdvisoryLock(q) {
		m := mariaXactKey.FindStringSubmatch(q)
		if len(m) != 2 {
			return nil, errors.New("unsupported MariaDB transaction lock")
		}
		already := t.conn.locks[m[1]]
		if _, err := t.conn.lock(ctx, m[1], true); err != nil {
			return nil, err
		}
		if !already {
			t.xactLocks = append(t.xactLocks, m[1])
		}
		return adapters.GormResult(0), nil
	}
	return t.mariaExecutor.Exec(ctx, q, args...)
}
func (t *mariaTx) SupportsModuleDataReturning() bool { return false }

func (t *mariaTx) NextModuleDataRevision(ctx context.Context) (int64, error) {
	tag, err := t.Exec(ctx, "UPDATE data.revision_seq SET value=value+1 WHERE singleton=1")
	if err != nil {
		return 0, err
	}
	if tag.RowsAffected() != 1 {
		return 0, errors.New("missing MariaDB revision allocator")
	}
	var revision int64
	err = t.QueryRow(ctx, "SELECT value FROM data.revision_seq WHERE singleton=1").Scan(&revision)
	return revision, err
}
func (t *mariaTx) finish(commit bool) error {
	if t.closed {
		return sql.ErrTxDone
	}
	t.closed = true
	var err error
	if commit {
		err = t.tx.Commit()
	} else {
		err = t.tx.Rollback()
	}
	for _, key := range t.xactLocks {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		ok, unlockErr := t.conn.unlock(unlockCtx, key)
		cancel()
		if unlockErr != nil || !ok {
			t.conn.Discard()
			if err == nil {
				err = errors.New("release MariaDB transaction lock failed")
			}
		}
	}
	if t.owned {
		t.conn.Release()
	}
	return classifyMariaError(err)
}
func (t *mariaTx) Commit(ctx context.Context) error {
	if ctx.Err() != nil {
		_ = t.finish(false)
		return ctx.Err()
	}
	return t.finish(true)
}
func (t *mariaTx) Rollback(context.Context) error { return t.finish(false) }

func classifyMariaError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, mysqlDriver.ErrInvalidConn) {
		return fmt.Errorf("%w: %w", sqldb.ErrDisconnected, err)
	}
	var e *mysqlDriver.MySQLError
	if errors.As(err, &e) {
		switch e.Number {
		case 1062:
			return fmt.Errorf("%w: %w", sqldb.ErrUniqueViolation, err)
		case 1205, 1213:
			return fmt.Errorf("%w: %w", sqldb.ErrBusy, err)
		}
	}
	return err
}

var _ sqldb.Pool = (*MariaDB)(nil)

func (t *mariaTx) EnsureModuleDataRevision(ctx context.Context, n int64) error {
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
