//go:build core_test_sources

package sqlite

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Zubrium/core/v2/infrastructure/db/adapters"
)

func TestSQLiteRejectsForeignFormatWithoutChangingData(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "core.db")
	cfg := SQLiteConfig{Path: path, MaxConnections: 2, BusyTimeout: time.Second}
	database, err := OpenSQLite(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = database.SQL.ExecContext(ctx, "UPDATE core_schema_migrations SET format_id='foreign/1'"); err != nil {
		t.Fatal(err)
	}
	if err = database.Close(); err != nil {
		t.Fatal(err)
	}
	if opened, err := OpenExistingSQLite(ctx, cfg); err == nil {
		_ = opened.Close()
		t.Fatal("foreign format accepted")
	}
	raw, err := sql.Open("sqlite", sqliteDSN(path, time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	var format string
	if err = raw.QueryRowContext(ctx, "SELECT format_id FROM core_schema_migrations WHERE version='001'").Scan(&format); err != nil || format != "foreign/1" {
		t.Fatalf("rejected database changed: %q %v", format, err)
	}
}

func TestAtlasRevisionRejectsForeignHash(t *testing.T) {
	for _, dialect := range []string{"postgres", "sqlite", "mariadb"} {
		dir, err := adapters.LoadAtlasMigrationDir("history/" + dialect)
		if err != nil {
			t.Fatal(err)
		}
		sums, err := dir.Checksum()
		if err != nil {
			t.Fatal(err)
		}
		hash, err := sums.SumByName("001_init.sql")
		if err != nil {
			t.Fatal(err)
		}
		if !adapters.ValidAtlasRevision(dialect, "001", hash) || adapters.ValidAtlasRevision(dialect, "001", "foreign") {
			t.Fatalf("%s revision verification failed", dialect)
		}
	}
}
