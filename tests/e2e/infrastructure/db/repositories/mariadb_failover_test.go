//go:build core_test_sources

package repositories

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
	"github.com/Zubrium/core/v3/infrastructure/db/adapters/mariadb"
)

// TestMariaDBPrimaryFencedFailover runs with tests/replica/mariadb-failover.sh.
// The controller stops the old writer before it exposes the next generation.
// It checks replication catch-up explicitly, without claiming synchronous HA.
func TestMariaDBPrimaryFencedFailover(t *testing.T) {
	id := os.Getenv("CORE_TEST_MARIA_FAILOVER_ID")
	if id == "" {
		t.Skip("disposable MariaDB failover controller not supplied")
	}
	password := os.Getenv("CORE_TEST_MARIA_FAILOVER_PASSWORD")
	if !regexp.MustCompile("^[0-9a-f]{16}$").MatchString(id) || !regexp.MustCompile("^[0-9a-f]{48}$").MatchString(password) {
		t.Fatal("invalid disposable failover run")
	}
	dir := "/tmp/core-ma-failover-" + id
	crossNode := os.Getenv("CORE_TEST_MARIA_CROSS_NODE") == "1"
	if crossNode {
		dir = os.Getenv("CORE_TEST_MARIA_FAILOVER_DIR")
		if !filepath.IsAbs(dir) || filepath.Base(dir) != "core-ma-"+id {
			t.Fatal("invalid cross-node controller directory")
		}
		owner, err := os.ReadFile(filepath.Join(dir, "owner"))
		if err != nil || string(owner) != id+"\n" {
			t.Fatal("cross-node controller ownership mismatch")
		}
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode().Perm() != 0700 {
		t.Fatal("private controller directory required")
	}
	endpoint := func(key string) string {
		port, err := strconv.ParseUint(os.Getenv(key), 10, 16)
		if err != nil || port < 1024 {
			t.Fatal("invalid loopback failover port")
		}
		return fmt.Sprintf("mariadb://probe%s:%s@127.0.0.1:%d/qa%s", id, password, port, id)
	}
	primary := endpoint("CORE_TEST_MARIA_PRIMARY_PORT")
	standby := endpoint("CORE_TEST_MARIA_STANDBY_PORT")
	if primary == standby {
		t.Fatal("separate failover ports required")
	}

	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	resource := topology.Resource{Kind: "database", ID: "maria-failover", Identity: id}
	resolver := failoverResolver{resource, primary, standby, filepath.Join(dir, "promoted")}
	open := func(ctx context.Context, lease topology.PrimaryLease) (db.Pool, error) {
		pool, err := mariadb.OpenMariaDB(ctx, mariadb.MariaDBConfig{
			URL: lease.Endpoint, MaxConnections: 3, ConnectTimeout: 2 * time.Second, MaxLifetime: time.Minute, MaxIdleTime: time.Minute,
		})
		if err != nil {
			return nil, err
		}
		var server uint64
		var readOnly bool
		if err := pool.QueryRow(ctx, "SELECT @@global.server_id, @@global.read_only").Scan(&server, &readOnly); err != nil || server != lease.Generation {
			_ = pool.Close()
			return nil, errors.New("unexpected MariaDB server identity")
		}
		if readOnly {
			_ = pool.Close()
			return nil, topology.ErrPrimaryUnavailable
		}
		return pool, nil
	}
	if replica, err := open(ctx, topology.PrimaryLease{Endpoint: standby, Generation: 2}); !errors.Is(err, topology.ErrPrimaryUnavailable) {
		if replica != nil {
			_ = replica.Close()
		}
		t.Fatalf("read-only replica not rejected as expected: %v", err)
	}
	var primaryResolver topology.PrimaryResolver = resolver
	if crossNode {
		primaryResolver = crossNodeTestResolver{resolver}
	}
	pool, err := db.NewFollowingPool(ctx, resource, primaryResolver, open)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := pool.Exec(ctx, "INSERT INTO failover_probe (id) VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err := tx.Exec(ctx, "INSERT INTO failover_probe (id) VALUES (2)"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "ready"), []byte("ready"), 0600); err != nil {
		t.Fatal(err)
	}
	for {
		info, err = os.Stat(resolver.marker)
		if err == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("promotion timed out")
		case <-time.After(25 * time.Millisecond):
		}
	}
	// Wait one full lease before trying to commit the superseded transaction.
	// Cross-node tests use a longer lease to accommodate SSH connection setup.
	if crossNode {
		time.Sleep(5100 * time.Millisecond)
	} else {
		time.Sleep(550 * time.Millisecond)
	}
	if err := tx.Commit(ctx); !errors.Is(err, topology.ErrPrimaryChanged) {
		t.Fatalf("stale transaction commit: %v", err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO failover_probe (id) VALUES (3)"); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(info.ModTime())
	budget := 3 * time.Second
	if crossNode {
		budget = 10 * time.Second
	}
	if elapsed < 0 || elapsed > budget {
		t.Fatalf("promoted writer availability outside %s budget: %s", budget, elapsed)
	}
	var rows, committed, stale, fresh int
	err = pool.QueryRow(ctx, "SELECT COUNT(*), SUM(id=1), SUM(id=2), SUM(id=3) FROM failover_probe").Scan(&rows, &committed, &stale, &fresh)
	if err != nil || rows != 2 || committed != 1 || stale != 0 || fresh != 1 {
		t.Fatalf("unexpected promoted data rows=%d committed=%d stale=%d fresh=%d err=%v", rows, committed, stale, fresh, err)
	}
	if crossNode {
		raw, err := os.ReadFile(filepath.Join(dir, "fence-start"))
		if err != nil {
			t.Fatal(err)
		}
		start, err := strconv.ParseInt(string(raw), 10, 64)
		recovery := time.Since(time.Unix(0, start))
		if err != nil || recovery <= 0 || recovery > 20*time.Second {
			t.Fatalf("cross-node fence to confirmed write=%s error=%v", recovery, err)
		}
		t.Logf("cross-node fence to confirmed write=%s budget=20s", recovery)
	}
	t.Logf("MariaDB failover: committed=%d stale=%d fresh=%d promotion-marker-to-write=%s", committed, stale, fresh, elapsed)
}
