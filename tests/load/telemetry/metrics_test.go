//go:build core_load_harness && core_test_sources

package telemetry

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSQLiteCountsExecutedStatements(t *testing.T) {
	Reset()
	db, err := OpenSQLite(filepath.Join(t.TempDir(), "metrics.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{"CREATE TABLE sample (id INTEGER)", "INSERT INTO sample VALUES (1)"} {
		if _, err = db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	var id int
	if err = db.QueryRowContext(ctx, "SELECT id FROM sample").Scan(&id); err != nil || id != 1 {
		t.Fatalf("id=%d err=%v", id, err)
	}
	stmt, err := db.PrepareContext(ctx, "UPDATE sample SET id=2")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = stmt.ExecContext(ctx); err != nil {
		t.Fatal(err)
	}
	stmt.Close()
	WriterAcquire(time.Now().Add(-time.Millisecond))
	got := Snapshot()
	if got["sql_reads"] != 1 || got["sql_writes"] != 2 || got["sql_other"] != 1 ||
		got["sqlite_writer_acquisitions"] != 1 || got["sqlite_writer_acquire_ns"] < int64(time.Millisecond) {
		t.Fatalf("unexpected metrics: %v", got)
	}
}

func TestSQLStackDiagnostics(t *testing.T) {
	Reset()
	recordStack()
	recordStack()
	got := Snapshot()
	var count int64
	for key, value := range got {
		if strings.HasPrefix(key, "stack:") {
			count += value
		}
	}
	if count != 2 {
		t.Fatalf("stack observations = %d", count)
	}
}

func TestSQLTimingIncludesDriverCallsAndCommit(t *testing.T) {
	previous := measureSQL
	measureSQL = true
	defer func() { measureSQL = previous }()
	Reset()
	db, err := OpenSQLite(filepath.Join(t.TempDir(), "timing.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tx.ExecContext(ctx, "CREATE TABLE sample (id INTEGER)"); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	got := Snapshot()
	if got["sql_calls"] < 1 || got["sql_call_ns"] <= 0 ||
		got["sqlite_commits"] != 1 || got["sqlite_commit_ns"] <= 0 {
		t.Fatalf("unexpected timing metrics: %v", got)
	}
}

func TestSQLitePoolWaitIsMeasuredAfterReset(t *testing.T) {
	previous := measureSQL
	measureSQL = true
	defer func() { measureSQL = previous }()
	pool, err := OpenSQLite(filepath.Join(t.TempDir(), "pool.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	pool.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := pool.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	Reset()
	done := make(chan error, 1)
	go func() { done <- pool.PingContext(ctx) }()
	for pool.Stats().WaitCount == 0 {
		select {
		case <-ctx.Done():
			_ = conn.Close()
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	if err = conn.Close(); err != nil {
		t.Fatal(err)
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	got := Snapshot()
	if got["sqlite_pool_waits"] < 1 || got["sqlite_pool_wait_ns"] <= 0 {
		t.Fatalf("unexpected pool metrics: %v", got)
	}
}
