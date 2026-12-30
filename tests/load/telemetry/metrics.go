//go:build core_load_harness && core_test_sources

// Package telemetry measures SQL and lock activity in instrumented load runs.
// It is imported only by temporary source overlays created by compare-instrumented.py.
package telemetry

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	_ "modernc.org/sqlite"
)

var reads, writes, other, writerAcquisitions, writerAcquireNanos atomic.Int64
var sqlCalls, sqlNanos, commits, commitNanos atomic.Int64
var measureSQL = os.Getenv("CORE_SQL_TIMINGS") == "1"
var poolMu sync.Mutex
var sqlitePools = make(map[*sql.DB]sql.DBStats)
var traceStacks = os.Getenv("CORE_SQL_TRACE_STACKS") == "1"
var stackMu sync.Mutex
var stacks = make(map[string]int64)

// recordStack records code symbols only, never SQL text or query arguments.
// It is enabled exclusively for diagnostic runs because unwinding adds cost.
func recordStack() {
	var pcs [48]uintptr
	n := runtime.Callers(3, pcs[:])
	frames := runtime.CallersFrames(pcs[:n])
	var names []string
	for len(names) < 6 {
		frame, more := frames.Next()
		name := frame.Function
		if strings.HasPrefix(name, "github.com/Zubrium/core/v2/") || strings.HasPrefix(name, "github.com/Zubrium/core/v3/") {
			name = strings.Replace(name, "github.com/Zubrium/core/v2/", "core/", 1)
			name = strings.Replace(name, "github.com/Zubrium/core/v3/", "core/", 1)
			if !strings.Contains(name, "/tests/load/telemetry.") {
				names = append(names, name)
			}
		}
		if !more {
			break
		}
	}
	key := strings.Join(names, " > ")
	if key == "" {
		key = "unknown"
	}
	stackMu.Lock()
	if _, ok := stacks[key]; !ok && len(stacks) >= 512 {
		key = "overflow"
	}
	stacks[key]++
	stackMu.Unlock()
}

func Statement(query string) {
	fields := strings.Fields(query)
	if len(fields) == 0 {
		other.Add(1)
		return
	}
	switch strings.ToUpper(fields[0]) {
	case "SELECT", "PRAGMA", "EXPLAIN":
		reads.Add(1)
	case "INSERT", "UPDATE", "DELETE", "REPLACE":
		writes.Add(1)
	default:
		other.Add(1)
	}
}

// WriterAcquire includes both immediate and queued acquisitions.
func WriterAcquire(start time.Time) {
	writerAcquisitions.Add(1)
	writerAcquireNanos.Add(time.Since(start).Nanoseconds())
}
func startSQL() time.Time {
	if !measureSQL {
		return time.Time{}
	}
	return time.Now()
}
func finishSQL(start time.Time) {
	if !start.IsZero() {
		sqlCalls.Add(1)
		sqlNanos.Add(time.Since(start).Nanoseconds())
	}
}
func Reset() {
	reads.Store(0)
	writes.Store(0)
	other.Store(0)
	writerAcquisitions.Store(0)
	writerAcquireNanos.Store(0)
	sqlCalls.Store(0)
	sqlNanos.Store(0)
	commits.Store(0)
	commitNanos.Store(0)
	stackMu.Lock()
	clear(stacks)
	stackMu.Unlock()
	poolMu.Lock()
	for pool := range sqlitePools {
		sqlitePools[pool] = pool.Stats()
	}
	poolMu.Unlock()
}
func Snapshot() map[string]int64 {
	result := map[string]int64{"sql_reads": reads.Load(), "sql_writes": writes.Load(), "sql_other": other.Load(),
		"sqlite_writer_acquisitions": writerAcquisitions.Load(), "sqlite_writer_acquire_ns": writerAcquireNanos.Load()}
	if measureSQL {
		result["sql_calls"], result["sql_call_ns"] = sqlCalls.Load(), sqlNanos.Load()
		result["sqlite_commits"], result["sqlite_commit_ns"] = commits.Load(), commitNanos.Load()
		poolMu.Lock()
		var waits, waitNanos int64
		for pool, baseline := range sqlitePools {
			now := pool.Stats()
			waits += now.WaitCount - baseline.WaitCount
			waitNanos += int64(now.WaitDuration - baseline.WaitDuration)
		}
		poolMu.Unlock()
		result["sqlite_pool_waits"], result["sqlite_pool_wait_ns"] = waits, waitNanos
	}
	stackMu.Lock()
	for stack, count := range stacks {
		result["stack:"+stack] = count
	}
	stackMu.Unlock()
	return result
}

type PGTracer struct{}
type sqlStartKey struct{}

func (PGTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	Statement(data.SQL)
	if traceStacks {
		recordStack()
	}
	if measureSQL {
		return context.WithValue(ctx, sqlStartKey{}, startSQL())
	}
	return ctx
}
func (PGTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryEndData) {
	if measureSQL {
		if start, ok := ctx.Value(sqlStartKey{}).(time.Time); ok {
			finishSQL(start)
		}
	}
}

// OpenSQLite counts SQL statements and transaction starts from the SQLite
// driver. Commit and rollback calls are not counted.
func OpenSQLite(dsn string) (*sql.DB, error) {
	original, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	originalDriver := original.Driver()
	_ = original.Close()
	registerSQLite.Do(func() {
		sql.Register("core-load-instrumented-sqlite", countedDriver{originalDriver})
	})
	pool, err := sql.Open("core-load-instrumented-sqlite", dsn)
	if err == nil && measureSQL {
		poolMu.Lock()
		sqlitePools[pool] = pool.Stats()
		poolMu.Unlock()
	}
	return pool, err
}

var registerSQLite sync.Once

type countedDriver struct{ driver.Driver }

func (d countedDriver) Open(name string) (driver.Conn, error) {
	c, err := d.Driver.Open(name)
	if err != nil {
		return nil, err
	}
	return &countedConn{Conn: c}, nil
}

type countedConn struct{ driver.Conn }

func (c *countedConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	Statement(q)
	defer finishSQL(startSQL())
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, q, args)
}
func (c *countedConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	Statement(q)
	defer finishSQL(startSQL())
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, q, args)
}
func (c *countedConn) PrepareContext(ctx context.Context, q string) (driver.Stmt, error) {
	s, err := c.Conn.(driver.ConnPrepareContext).PrepareContext(ctx, q)
	if err != nil {
		return nil, err
	}
	return &countedStmt{Stmt: s, query: q}, nil
}
func (c *countedConn) Prepare(q string) (driver.Stmt, error) {
	s, err := c.Conn.Prepare(q)
	if err != nil {
		return nil, err
	}
	return &countedStmt{Stmt: s, query: q}, nil
}
func (c *countedConn) Begin() (driver.Tx, error) {
	other.Add(1)
	tx, err := c.Conn.Begin()
	if err != nil || !measureSQL {
		return tx, err
	}
	return &countedTx{tx}, nil
}
func (c *countedConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	other.Add(1)
	tx, err := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
	if err != nil || !measureSQL {
		return tx, err
	}
	return &countedTx{tx}, nil
}

type countedTx struct{ driver.Tx }

func (tx *countedTx) Commit() error {
	start := time.Now()
	err := tx.Tx.Commit()
	commits.Add(1)
	commitNanos.Add(time.Since(start).Nanoseconds())
	return err
}
func (c *countedConn) Ping(ctx context.Context) error { return c.Conn.(driver.Pinger).Ping(ctx) }
func (c *countedConn) ResetSession(ctx context.Context) error {
	return c.Conn.(driver.SessionResetter).ResetSession(ctx)
}
func (c *countedConn) IsValid() bool { return c.Conn.(driver.Validator).IsValid() }

type countedStmt struct {
	driver.Stmt
	query string
}

func (s *countedStmt) Exec(args []driver.Value) (driver.Result, error) {
	Statement(s.query)
	defer finishSQL(startSQL())
	return s.Stmt.Exec(args)
}
func (s *countedStmt) Query(args []driver.Value) (driver.Rows, error) {
	Statement(s.query)
	defer finishSQL(startSQL())
	return s.Stmt.Query(args)
}
func (s *countedStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	Statement(s.query)
	defer finishSQL(startSQL())
	return s.Stmt.(driver.StmtExecContext).ExecContext(ctx, args)
}
func (s *countedStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	Statement(s.query)
	defer finishSQL(startSQL())
	return s.Stmt.(driver.StmtQueryContext).QueryContext(ctx, args)
}
