//go:build core_test_sources

package db

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestOfflineDestinationRejectsSQLiteDrift(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	db, err := OpenSQLite(ctx, SQLiteConfig{Path: filepath.Join(dir, "core.db"), MaxConnections: 2, BusyTimeout: time.Second})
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

func TestOfflineNamesNeverAliasNewData(t *testing.T) {
	for _, tc := range []struct{ dialect, old, current string }{
		{"postgres", "engine_data.records", "data.records"},
		{"sqlite", "engine_data_records", "data_records"},
		{"mariadb", "engine_data_records", "data_records"},
	} {
		if transferName("data.records", tc.dialect, true) != tc.old || transferName("data.records", tc.dialect, false) != tc.current {
			t.Errorf("invalid mapping for %s", tc.dialect)
		}
	}
}
