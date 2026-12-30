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
	GateWait(time.Now().Add(-time.Millisecond))
	got := Snapshot()
	if got["sql_reads"] != 1 || got["sql_writes"] != 2 || got["sql_other"] != 1 ||
		got["sqlite_contended_writer_acquisitions"] != 1 || got["sqlite_contended_writer_wait_ns"] < int64(time.Millisecond) {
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
