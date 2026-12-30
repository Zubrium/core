//go:build core_test_sources

package repositories

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
	pg "github.com/Zubrium/core/v3/infrastructure/db/adapters/postgres"
)

// Requires the native two-filesystem controller. Retried inserts use stable
// primary keys, so a lost acknowledgement cannot duplicate a write.
func TestSQLPrimaryTwoFilesystemsLoadRecovery(t *testing.T) {
	if os.Getenv("CORE_TEST_TWO_FILESYSTEMS") != "1" {
		t.Skip("two-filesystem controller not supplied")
	}
	primary, promoted, dir := os.Getenv("CORE_TEST_REPLICA_PRIMARY"), os.Getenv("CORE_TEST_REPLICA_STANDBY"), os.Getenv("CORE_TEST_FAILOVER_DIR")
	for _, raw := range []string{primary, promoted} {
		u, err := url.Parse(raw)
		if err != nil || u.Hostname() != "127.0.0.1" || !strings.HasPrefix(u.Path, "/core_qa_replica_") {
			t.Fatal("disposable local database required")
		}
	}
	if dir == "" {
		t.Fatal("controller directory required")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	resource := topology.Resource{Kind: "database", ID: "two-filesystems-test", Identity: "disposable-postgres"}
	resolver := failoverResolver{resource, primary, promoted, filepath.Join(dir, "promoted")}
	open := func(ctx context.Context, lease topology.PrimaryLease) (db.Pool, error) {
		pool, err := pg.OpenDurablePostgreSQL(ctx, pg.PostgreSQLPoolConfig{
			URL: lease.Endpoint, MaxConnections: 8, ConnectTimeout: 3 * time.Second,
			MaxLifetime: time.Minute, MaxIdleTime: time.Minute, HealthInterval: time.Second,
		})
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
	pool, err := db.NewFollowingPool(ctx, resource, resolver, open)
	if err != nil {
		t.Fatal(err)
	}
	var workers sync.WaitGroup
	defer func() { cancel(); workers.Wait(); _ = pool.Close() }()
	if _, err = pool.Exec(ctx, "CREATE TABLE public.failover_load (id integer primary key, payload text not null)"); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err = tx.Exec(ctx, "INSERT INTO public.failover_load VALUES (-1, 'uncommitted')"); err != nil {
		t.Fatal(err)
	}

	const writers, perWriter = 4, 60
	var acknowledged, retries, afterPromotion atomic.Int64
	failures := make(chan error, writers)
	for w := 0; w < writers; w++ {
		workers.Add(1)
		go func(writer int) {
			defer workers.Done()
			for i := 0; i < perWriter; i++ {
				id := writer*perWriter + i
				for {
					_, err := pool.Exec(ctx, "INSERT INTO public.failover_load VALUES ($1,$2) ON CONFLICT (id) DO NOTHING", id, fmt.Sprintf("value-%d", id))
					if err == nil {
						n := acknowledged.Add(1)
						if _, e := os.Stat(resolver.marker); e == nil {
							afterPromotion.Add(1)
						}
						if n == 10 {
							if e := os.WriteFile(filepath.Join(dir, "ready"), []byte("ready"), 0600); e != nil {
								failures <- e
								cancel()
								return
							}
						}
						break
					}
					retries.Add(1)
					select {
					case <-ctx.Done():
						failures <- fmt.Errorf("write %d: %w", id, err)
						return
					case <-time.After(20 * time.Millisecond):
					}
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(20 * time.Millisecond):
				}
			}
		}(w)
	}
	for {
		if _, e := os.Stat(resolver.marker); e == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("promotion timed out")
		case <-time.After(20 * time.Millisecond):
		}
	}
	time.Sleep(550 * time.Millisecond)
	if err = tx.Commit(ctx); !errors.Is(err, topology.ErrPrimaryChanged) {
		t.Fatalf("stale transaction commit: %v", err)
	}
	workers.Wait()
	close(failures)
	for e := range failures {
		t.Error(e)
	}
	if acknowledged.Load() != writers*perWriter || retries.Load() == 0 || afterPromotion.Load() == 0 {
		t.Fatalf("acknowledged=%d retries=%d afterPromotion=%d", acknowledged.Load(), retries.Load(), afterPromotion.Load())
	}
	var total, correct int
	if err = pool.QueryRow(ctx, "SELECT count(*) FROM public.failover_load").Scan(&total); err != nil {
		t.Fatal(err)
	}
	if err = pool.QueryRow(ctx, "SELECT count(*) FROM public.failover_load WHERE id BETWEEN 0 AND 239 AND payload='value-'||id::text").Scan(&correct); err != nil {
		t.Fatal(err)
	}
	if total != writers*perWriter || correct != total {
		t.Fatalf("total=%d correct=%d", total, correct)
	}
	t.Logf("acknowledged=%d retries=%d afterPromotion=%d verified=%d", acknowledged.Load(), retries.Load(), afterPromotion.Load(), correct)
}
