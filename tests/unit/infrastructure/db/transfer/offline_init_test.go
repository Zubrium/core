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

func TestOfflineInitializeRequiresNewSQLiteFile(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	endpoint := OfflineEndpoint{Type: "sqlite", Path: filepath.Join(dir, "new.db")}
	if err := InitializeOfflineDestination(context.Background(), endpoint, "", time.Minute, time.Second, false); err == nil {
		t.Fatal("missing confirmation accepted")
	}
	if _, err := os.Stat(endpoint.Path); !os.IsNotExist(err) {
		t.Fatal("unconfirmed initialization created a file")
	}
	if err := InitializeOfflineDestination(context.Background(), endpoint, "", time.Minute, time.Second, true); err != nil {
		t.Fatal(err)
	}
	if err := InitializeOfflineDestination(context.Background(), endpoint, "", time.Minute, time.Second, true); err == nil {
		t.Fatal("existing destination accepted")
	}
	database, err := sqliteadapter.OpenExistingSQLite(context.Background(), sqliteadapter.SQLiteConfig{Path: endpoint.Path, MaxConnections: 1, BusyTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	var users int
	if err := database.SQL.QueryRow("SELECT count(*) FROM access_users").Scan(&users); err != nil || users != 0 {
		t.Fatalf("unexpected bootstrap rows: %d %v", users, err)
	}
}
