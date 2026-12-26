//go:build core_test_sources

package transfer

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	sqliteadapter "github.com/Zubrium/core/v2/infrastructure/db/adapters/sqlite"
)

func TestOfflineDestinationRejectsSQLiteDrift(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	db, err := sqliteadapter.OpenSQLite(ctx, sqliteadapter.SQLiteConfig{Path: filepath.Join(dir, "core.db"), MaxConnections: 2, BusyTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := verifyOfflineDestinationSeal(ctx, db.SQL, "sqlite"); err != nil {
		t.Fatalf("fresh schema: %v", err)
	}
	if _, err := db.SQL.ExecContext(ctx, "ALTER TABLE data_records ADD COLUMN unexpected TEXT"); err != nil {
		t.Fatal(err)
	}
	if err := verifyOfflineDestinationSeal(ctx, db.SQL, "sqlite"); err == nil {
		t.Fatal("altered destination accepted")
	}
}

func TestOfflineCanonicalValues(t *testing.T) {
	for _, tc := range []struct {
		kind   string
		raw    any
		target string
		valid  bool
	}{
		{"u", "00000000-0000-4000-8000-000000000001", "postgres", true},
		{"u", "invalid", "sqlite", false},
		{"b", int64(1), "mariadb", true},
		{"b", int64(2), "sqlite", false},
		{"j", []byte(`{"z":2,"a":1}`), "postgres", true},
		{"a", `["content"]`, "postgres", true},
		{"a", `{"content":1}`, "sqlite", false},
		{"t", "2025-01-01T00:00:00.123456000Z", "mariadb", true},
		{"t", "2025-01-01T00:00:00.123456789Z", "postgres", false},
		{"t", "2025-01-01T00:00:00.123456789Z", "sqlite", true},
		{"t", time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC), "postgres", true},
	} {
		_, _, err := transferValue(tc.kind, tc.raw, tc.target)
		if (err == nil) != tc.valid {
			t.Errorf("%s %s: %v", tc.kind, tc.target, err)
		}
	}
}

func TestOfflineNamesUseCurrentFormat(t *testing.T) {
	for dialect, want := range map[string]string{"postgres": "data.records", "sqlite": "data_records", "mariadb": "data_records"} {
		if got := transferName("data.records", dialect); got != want {
			t.Errorf("%s: got %s want %s", dialect, got, want)
		}
	}
}
