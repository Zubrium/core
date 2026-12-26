//go:build core_test_sources

package repositories

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Zubrium/core/v2/domain/data"
	sqliteadapter "github.com/Zubrium/core/v2/infrastructure/db/adapters/sqlite"
)

func TestSQLiteIndexedPlansAndWAL(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	db, err := sqliteadapter.OpenSQLite(ctx, sqliteadapter.SQLiteConfig{Path: filepath.Join(dir, "plans.db"), MaxConnections: 4, BusyTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	repository := ModuleDataRepository{Pool: db.RelationalPool()}
	value := data.Value{Payload: []byte(`{"ok":true}`), IndexData: []byte(`{}`), PayloadVersion: 1}
	for i := 0; i < 1000; i++ {
		key := data.Key{Namespace: "records", ScopeType: "tenant", ScopeID: "one", RecordKey: fmt.Sprintf("key-%06d", i)}
		if _, err := repository.Put(ctx, "engine", key, value, "", 1024, 1024); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.SQL.ExecContext(ctx, "ANALYZE data_records"); err != nil {
		t.Fatal(err)
	}
	var journal string
	var busy int
	if err := db.SQL.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&journal); err != nil || journal != "wal" {
		t.Fatalf("journal mode %q: %v", journal, err)
	}
	if err := db.SQL.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&busy); err != nil || busy != 1000 {
		t.Fatalf("busy timeout %d: %v", busy, err)
	}
	for name, query := range map[string]string{
		"get":  "SELECT payload FROM data_records WHERE engine_id=? AND namespace=? AND scope_type=? AND scope_id=? AND record_key=?",
		"page": "SELECT record_key FROM data_records WHERE engine_id=? AND namespace=? AND scope_type=? AND scope_id=? AND record_key>? ORDER BY record_key LIMIT ?",
	} {
		args := []any{"engine", "records", "tenant", "one", "key"}
		if name == "page" {
			args = append(args, 50)
		}
		rows, err := db.SQL.QueryContext(ctx, "EXPLAIN QUERY PLAN "+query, args...)
		if err != nil {
			t.Fatal(err)
		}
		var plan []string
		for rows.Next() {
			var id, parent, unused int
			var detail string
			if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			plan = append(plan, detail)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		rows.Close()
		text := strings.Join(plan, "; ")
		t.Logf("%s: %s", name, text)
		if !strings.Contains(text, "SEARCH data_records USING") || strings.Contains(text, "TEMP B-TREE") {
			t.Fatalf("unexpected %s plan: %s", name, text)
		}
	}
	var checkpointBusy, frames, done int
	if err := db.SQL.QueryRowContext(ctx, "PRAGMA wal_checkpoint(PASSIVE)").Scan(&checkpointBusy, &frames, &done); err != nil || checkpointBusy != 0 || frames != done {
		t.Fatalf("checkpoint busy=%d frames=%d completed=%d: %v", checkpointBusy, frames, done, err)
	}
}
