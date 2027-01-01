//go:build core_test_sources

package mariadb

import (
	"bytes"
	"context"
	"os"
	"strings"
	"testing"
	"time"
)

// The caller supplies only a run-owned database. All queries are read-only.
func TestMariaDBBoundParameterRoundTrip(t *testing.T) {
	raw := os.Getenv("TEST_MARIA_PARAMETER_URL")
	if raw == "" {
		t.Skip("disposable MariaDB target not configured")
	}
	cfg, err := MariaURLConfig(raw)
	if err != nil || !strings.HasPrefix(cfg.DBName, "zubrium_core_load_") {
		t.Fatal("refusing non-disposable MariaDB target")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db, err := OpenMariaDB(ctx, MariaDBConfig{URL: raw, MaxConnections: 2, ConnectTimeout: 5 * time.Second, MaxLifetime: time.Minute, MaxIdleTime: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	text := "quote' \\ ? ; SELECT 1 -- unicode 雪"
	binary := []byte{0, '\\', '\'', '?', 255}
	var got string
	var gotBytes []byte
	if err := db.QueryRow(ctx, "SELECT $1, $2", text, binary).Scan(&got, &gotBytes); err != nil {
		t.Fatal(err)
	}
	if got != text || !bytes.Equal(gotBytes, binary) {
		t.Fatal("bound values did not round-trip")
	}
	conn, err := db.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if err := tx.QueryRow(ctx, "SELECT $1", text).Scan(&got); err != nil || got != text {
		t.Fatalf("transaction round-trip failed: %v", err)
	}
}
