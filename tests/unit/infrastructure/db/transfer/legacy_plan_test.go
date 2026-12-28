//go:build core_test_sources

package transfer

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	sqliteadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
)

// Exact SQL published in v2.0.1, used only to construct disposable fixtures.
//

func legacyFixture(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "legacy.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	fixture, err := os.ReadFile("../../../tests/fixtures/core-v2.0.1/sqlite_001_init.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(string(fixture)); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	seal, err := sqliteadapter.PhysicalSchemaFingerprint(context.Background(), tx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = tx.Exec("INSERT INTO core_schema_migrations(version,format_id,checksum,schema_fingerprint,applied_at,revision) VALUES('001',?,?,?,core_now(),'{}')", legacyFormat, legacyAtlas["sqlite"], seal)
	if err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLegacyPlanSQLite(t *testing.T) {
	path := legacyFixture(t)
	endpoint := OfflineEndpoint{Type: "sqlite", Path: path}
	ctx := context.Background()
	if _, err := PlanLegacyDatabase(ctx, endpoint, false); err == nil {
		t.Fatal("offline confirmation required")
	}
	plan, err := PlanLegacyDatabase(ctx, endpoint, true)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Format != legacyFormat || len(plan.Tables) != len(legacyTables) || plan.RevisionHighWater != 0 {
		t.Fatalf("unexpected plan: %+v", plan)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("CREATE TABLE unexpected (id INTEGER)"); err != nil {
		t.Fatal(err)
	}
	db.Close()
	if _, err = PlanLegacyDatabase(ctx, endpoint, true); err == nil {
		t.Fatal("altered schema accepted")
	}
}

func TestLegacyPlanRejectsWrongChecksum(t *testing.T) {
	path := legacyFixture(t)
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("UPDATE core_schema_migrations SET checksum='wrong'"); err != nil {
		t.Fatal(err)
	}
	db.Close()
	if _, err = PlanLegacyDatabase(context.Background(), OfflineEndpoint{Type: "sqlite", Path: path}, true); err == nil {
		t.Fatal("incorrect baseline accepted")
	}
}
