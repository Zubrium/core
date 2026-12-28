//go:build core_test_sources

package transfer

import (
	"context"
	"database/sql"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"ariga.io/atlas/sql/migrate"
	adapters "github.com/Zubrium/core/v3/infrastructure/db/adapters"
	mariaadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/mariadb"
	pgadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/postgres"
	sqliteadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
	// Build a test-only next Atlas history without modifying published migrations.
	// The extra column exercises a physical schema change and its seal.
)

func nextTestMigrationAssets(t *testing.T, dialect string) fs.FS {
	t.Helper()
	assets := fstest.MapFS{}
	if err := fs.WalkDir(adapters.MigrationFiles(), ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		b, err := fs.ReadFile(adapters.MigrationFiles(), path)
		if err == nil {
			assets[path] = &fstest.MapFile{Data: b}
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	table := "access_groups"
	if dialect == "postgres" {
		table = "access.groups"
	}
	path := "history/" + dialect
	sql := []byte("ALTER TABLE " + table + " ADD COLUMN qa_upgrade_marker TEXT;\n")
	assets[path+"/999_upgrade.sql"] = &fstest.MapFile{Data: sql}
	dir := &migrate.MemDir{}
	entries, err := fs.ReadDir(assets, path)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".sql") {
			continue
		}
		b, err := fs.ReadFile(assets, path+"/"+name)
		if err != nil {
			t.Fatal(err)
		}
		if err := dir.WriteFile(name, b); err != nil {
			t.Fatal(err)
		}
	}
	sum, err := dir.Checksum()
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := sum.MarshalText()
	if err != nil {
		t.Fatal(err)
	}
	assets[path+"/atlas.sum"] = &fstest.MapFile{Data: encoded}
	return assets
}

func TestAtlasIncrementalUpgradeAndDrift(t *testing.T) {
	original := adapters.MigrationFiles()
	defer func() { adapters.SetTestMigrations(original) }()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	for _, dialect := range []string{"sqlite", "postgres", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			adapters.SetTestMigrations(original)
			next := nextTestMigrationAssets(t, dialect)
			var migrateDB func() error
			var execSQL func(string) error
			var readMarker func() (sql.NullString, error)
			var verifyHistory func() error
			table := "access_groups"
			switch dialect {
			case "sqlite":
				dir := t.TempDir()
				cfg := sqliteadapter.SQLiteConfig{Path: filepath.Join(dir, "core.db"), MaxConnections: 2, BusyTimeout: 5 * time.Second}
				if err := os.Chmod(dir, 0700); err != nil {
					t.Fatal(err)
				}
				d, err := sqliteadapter.OpenSQLite(ctx, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer d.Close()
				migrateDB = func() error { return sqliteadapter.MigrateSQLite(ctx, d.SQL, true) }
				verifyHistory = func() error { return verifyCurrentBaseline(d.TestORM().WithContext(ctx), dialect) }
				execSQL = func(q string) error { _, err := d.SQL.ExecContext(ctx, q); return err }
				readMarker = func() (v sql.NullString, err error) {
					err = d.SQL.QueryRowContext(ctx, "SELECT qa_upgrade_marker FROM access_groups WHERE group_key='qa_upgrade'").Scan(&v)
					return
				}
			case "postgres":
				url := os.Getenv("TEST_UPGRADE_POSTGRES_URL")
				if !strings.Contains(url, "/zubrium_core_qa_") || !strings.Contains(url, "_upgrade") {
					t.Skip("dedicated disposable PostgreSQL database required")
				}
				atlas := os.Getenv("TEST_ATLAS_BINARY")
				pool, err := pgxpool.New(ctx, url)
				if err != nil {
					t.Fatal(err)
				}
				defer pool.Close()
				sqlDB := stdlib.OpenDB(*pool.Config().ConnConfig)
				defer sqlDB.Close()
				orm, err := gorm.Open(postgres.New(postgres.Config{Conn: sqlDB}), &gorm.Config{DisableAutomaticPing: true, Logger: logger.Discard})
				if err != nil {
					t.Fatal(err)
				}
				verifyHistory = func() error { return verifyCurrentBaseline(orm.WithContext(ctx), dialect) }
				migrateDB = func() error { return pgadapter.Migrate(ctx, pool, atlas, 30*time.Second) }
				execSQL = func(q string) error { _, err := pool.Exec(ctx, q); return err }
				table = "access.groups"
				readMarker = func() (v sql.NullString, err error) {
					err = pool.QueryRow(ctx, "SELECT qa_upgrade_marker FROM access.groups WHERE group_key='qa_upgrade'").Scan(&v)
					return
				}
			case "mariadb":
				url := os.Getenv("TEST_UPGRADE_MARIADB_URL")
				if !strings.Contains(url, "/zubrium_core_qa_") || !strings.Contains(url, "_upgrade") {
					t.Skip("dedicated disposable MariaDB database required")
				}
				atlas := os.Getenv("TEST_ATLAS_BINARY")
				d, err := mariaadapter.OpenMariaDB(ctx, mariaadapter.MariaDBConfig{URL: url, MaxConnections: 2, ConnectTimeout: 5 * time.Second, MaxLifetime: time.Minute, MaxIdleTime: time.Minute})
				if err != nil {
					t.Fatal(err)
				}
				defer d.Close()
				verifyHistory = func() error { return verifyCurrentBaseline(d.TestORM().WithContext(ctx), dialect) }
				migrateDB = func() error { return mariaadapter.MigrateMariaDB(ctx, d, url, atlas, 30*time.Second) }
				execSQL = func(q string) error { _, err := d.TestSQL().ExecContext(ctx, q); return err }
				readMarker = func() (v sql.NullString, err error) {
					err = d.TestSQL().QueryRowContext(ctx, "SELECT qa_upgrade_marker FROM access_groups WHERE group_key='qa_upgrade'").Scan(&v)
					return
				}
			}
			if dialect != "sqlite" {
				if err := migrateDB(); err != nil {
					t.Fatalf("baseline: %v", err)
				}
			}
			if err := execSQL("INSERT INTO " + table + "(group_key,active) VALUES('qa_upgrade',TRUE)"); err != nil {
				t.Fatal(err)
			}
			adapters.SetTestMigrations(next)
			if err := migrateDB(); err != nil {
				t.Fatalf("upgrade: %v", err)
			}
			if _, err := readMarker(); err != nil {
				t.Fatalf("preserved data and new column: %v", err)
			}
			if err := migrateDB(); err != nil {
				t.Fatalf("restart after upgrade: %v", err)
			}
			if err := verifyHistory(); err != nil {
				t.Fatalf("verify upgraded transfer history: %v", err)
			}
			if err := execSQL("ALTER TABLE " + table + " ADD COLUMN qa_unmanaged TEXT"); err != nil {
				t.Fatal(err)
			}
			if err := migrateDB(); err == nil {
				t.Fatal("unmanaged drift accepted after upgrade")
			}
		})
	}
}
