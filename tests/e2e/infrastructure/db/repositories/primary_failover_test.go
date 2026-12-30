//go:build core_test_sources

package repositories

import (
	"context"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
	pg "github.com/Zubrium/core/v3/infrastructure/db/adapters/postgres"
)

type failoverResolver struct {
	resource          topology.Resource
	primary, promoted string
	marker            string
}

func (r failoverResolver) ResolvePrimary(_ context.Context, _ topology.Resource) (topology.PrimaryLease, error) {
	endpoint, generation := r.primary, uint64(1)
	validFor := 500 * time.Millisecond
	if _, err := os.Stat(r.marker); err == nil {
		endpoint, generation = r.promoted, 2
		// A remote pool may take longer to open than a local one. The new
		// fence remains valid for the entire connection and role check.
		validFor = 5 * time.Second
	}
	return topology.PrimaryLease{Resource: r.resource, Endpoint: endpoint, Generation: generation, ValidUntil: time.Now().Add(validFor), WriteFenced: true}, nil
}

// Requires the isolated controller in tests/replica/postgres-failover.sh.
func TestSQLPrimaryFencedFailover(t *testing.T) {
	primary, promoted, dir := os.Getenv("CORE_TEST_REPLICA_PRIMARY"), os.Getenv("CORE_TEST_REPLICA_STANDBY"), os.Getenv("CORE_TEST_FAILOVER_DIR")
	if dir == "" {
		t.Skip("disposable failover controller not supplied")
	}
	for _, s := range []string{primary, promoted} {
		u, err := url.Parse(s)
		if err != nil || !strings.HasPrefix(u.Path, "/core_qa_replica_") || u.Hostname() != "127.0.0.1" {
			t.Fatal("disposable local database required")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	resource := topology.Resource{Kind: "database", ID: "failover-test", Identity: "disposable-postgres"}
	resolver := failoverResolver{resource, primary, promoted, filepath.Join(dir, "promoted")}
	open := func(ctx context.Context, lease topology.PrimaryLease) (db.Pool, error) {
		pool, err := pg.OpenPostgreSQL(ctx, pg.PostgreSQLPoolConfig{URL: lease.Endpoint, MaxConnections: 3, ConnectTimeout: 3 * time.Second, MaxLifetime: time.Minute, MaxIdleTime: time.Minute, HealthInterval: time.Second})
		if err != nil {
			return nil, err
		}
		var recovery bool
		if err = pool.QueryRow(ctx, "SELECT pg_is_in_recovery()").Scan(&recovery); err != nil || recovery {
			pool.Close()
			return nil, topology.ErrPrimaryUnavailable
		}
		return pg.WrapPostgreSQL(pool), nil
	}
	p, err := db.NewFollowingPool(ctx, resource, resolver, open)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if _, err = p.Exec(ctx, "CREATE TABLE public.failover_test (id integer primary key)"); err != nil {
		t.Fatal(err)
	}
	if _, err = p.Exec(ctx, "INSERT INTO public.failover_test VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	tx, err := p.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err = tx.Exec(ctx, "INSERT INTO public.failover_test VALUES (2)"); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(dir, "ready"), []byte("ready"), 0600); err != nil {
		t.Fatal(err)
	}
	for {
		if _, err = os.Stat(resolver.marker); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("promotion timed out")
		case <-time.After(50 * time.Millisecond):
		}
	}
	time.Sleep(550 * time.Millisecond)
	if err = tx.Commit(ctx); !errors.Is(err, topology.ErrPrimaryChanged) {
		t.Fatalf("stale transaction commit: %v", err)
	}
	var count int
	if err = p.QueryRow(ctx, "SELECT count(*) FROM public.failover_test WHERE id=1").Scan(&count); err != nil || count != 1 {
		t.Fatalf("acknowledged write missing: %d %v", count, err)
	}
	if err = p.QueryRow(ctx, "SELECT count(*) FROM public.failover_test WHERE id=2").Scan(&count); err != nil || count != 0 {
		t.Fatalf("uncommitted write survived: %d %v", count, err)
	}
	if _, err = p.Exec(ctx, "INSERT INTO public.failover_test VALUES (3)"); err != nil {
		t.Fatal(err)
	}
}
