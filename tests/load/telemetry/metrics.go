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

var reads, writes, other, gateWaits, gateNanos atomic.Int64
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

func GateWait(start time.Time) { gateWaits.Add(1); gateNanos.Add(time.Since(start).Nanoseconds()) }
func Reset() {
	reads.Store(0)
	writes.Store(0)
	other.Store(0)
	gateWaits.Store(0)
	gateNanos.Store(0)
	stackMu.Lock()
	clear(stacks)
	stackMu.Unlock()
}
func Snapshot() map[string]int64 {
	result := map[string]int64{"sql_reads": reads.Load(), "sql_writes": writes.Load(), "sql_other": other.Load(),
		"sqlite_contended_writer_acquisitions": gateWaits.Load(), "sqlite_contended_writer_wait_ns": gateNanos.Load()}
	stackMu.Lock()
	for stack, count := range stacks {
		result["stack:"+stack] = count
	}
	stackMu.Unlock()
	return result
}

type PGTracer struct{}

func (PGTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	Statement(data.SQL)
	if traceStacks {
		recordStack()
	}
	return ctx
}
func (PGTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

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
	return sql.Open("core-load-instrumented-sqlite", dsn)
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
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, q, args)
}
func (c *countedConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	Statement(q)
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
func (c *countedConn) Begin() (driver.Tx, error) { other.Add(1); return c.Conn.Begin() }
func (c *countedConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	other.Add(1)
	return c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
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
	return s.Stmt.Exec(args)
}
func (s *countedStmt) Query(args []driver.Value) (driver.Rows, error) {
	Statement(s.query)
	return s.Stmt.Query(args)
}
func (s *countedStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	Statement(s.query)
	return s.Stmt.(driver.StmtExecContext).ExecContext(ctx, args)
}
func (s *countedStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	Statement(s.query)
	return s.Stmt.(driver.StmtQueryContext).QueryContext(ctx, args)
}
