//go:build core_test_sources

package repositories

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
	pg "github.com/Zubrium/core/v3/infrastructure/db/adapters/postgres"
)

// A remote test connection traverses SSH and can take longer to open than
// the local failover fixture's 500ms lease.
type crossNodeTestResolver struct{ failoverResolver }

func (r crossNodeTestResolver) ResolvePrimary(ctx context.Context, resource topology.Resource) (topology.PrimaryLease, error) {
	lease, err := r.failoverResolver.ResolvePrimary(ctx, resource)
	if err == nil && lease.Generation == 1 {
		lease.ValidUntil = time.Now().Add(5 * time.Second)
	}
	return lease, err
}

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
	var primaryResolver topology.PrimaryResolver = resolver
	crossNode := os.Getenv("CORE_TEST_CROSS_NODE") == "1"
	if crossNode {
		primaryResolver = crossNodeTestResolver{resolver}
	}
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
	pool, err := db.NewFollowingPool(ctx, resource, primaryResolver, open)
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
	var acknowledged, retries, afterPromotion, firstAfterPromotion atomic.Int64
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
							firstAfterPromotion.CompareAndSwap(0, time.Now().UnixNano())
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
	if crossNode {
		time.Sleep(5100 * time.Millisecond)
	} else {
		time.Sleep(550 * time.Millisecond)
	}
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
	if crossNode {
		raw, err := os.ReadFile(filepath.Join(dir, "fence-start"))
		if err != nil {
			t.Fatal(err)
		}
		start, err := strconv.ParseInt(string(raw), 10, 64)
		budget, budgetErr := strconv.ParseInt(os.Getenv("CORE_TEST_RECOVERY_BUDGET_MS"), 10, 64)
		recovery := time.Duration(firstAfterPromotion.Load() - start)
		if err != nil || budgetErr != nil || budget <= 0 || firstAfterPromotion.Load() == 0 ||
			recovery <= 0 || recovery > time.Duration(budget)*time.Millisecond {
			t.Fatalf("recovery=%s budget_ms=%d timestamp_error=%v budget_error=%v", recovery, budget, err, budgetErr)
		}
		t.Logf("controlled fence to first acknowledged write=%s budget_ms=%d", recovery, budget)
	}
	t.Logf("acknowledged=%d retries=%d afterPromotion=%d verified=%d", acknowledged.Load(), retries.Load(), afterPromotion.Load(), correct)
}
