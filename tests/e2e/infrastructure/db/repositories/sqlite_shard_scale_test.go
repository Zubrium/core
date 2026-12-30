//go:build core_test_sources && (linux || darwin)

package repositories

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/routing"
	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
	sqliteadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
)

// A bounded direct-routing experiment. The caller supplies an explicit run
// ID and private temporary directory. No production database is opened.
func TestSQLiteShardScale(t *testing.T) {
	id := os.Getenv("CORE_QA_SCALE_RUN_ID")
	if id == "" {
		t.Skip("explicit disposable scale run required")
	}
	if !regexp.MustCompile(`^[a-f0-9]{32}$`).MatchString(id) {
		t.Fatal("invalid scale run ID")
	}
	budget := os.Getenv("CORE_QA_SCALE_BUDGET")
	if budget != "total" && budget != "per-shard" {
		t.Fatal("CORE_QA_SCALE_BUDGET must be total or per-shard")
	}
	root := t.TempDir()
	t.Logf("run=%s budget=%s temporary root=%s GOMAXPROCS=%d workers=16", id, budget, root, runtime.GOMAXPROCS(0))
	ctx := context.Background()
	for round := 1; round <= 3; round++ {
		counts := []int{1, 2, 4, 8, 16, 32}
		if round == 2 {
			for i, j := 0, len(counts)-1; i < j; i, j = i+1, j-1 {
				counts[i], counts[j] = counts[j], counts[i]
			}
		}
		for _, count := range counts {
			t.Run(fmt.Sprintf("round-%d-shards-%d", round, count), func(t *testing.T) {
				dir := filepath.Join(root, fmt.Sprintf("round-%d-shards-%d", round, count))
				if err := os.Mkdir(dir, 0700); err != nil {
					t.Fatal(err)
				}
				open := func(name string, connections int) db.Pool {
					d, err := sqliteadapter.OpenSQLite(ctx, sqliteadapter.SQLiteConfig{
						Path: filepath.Join(dir, name+".db"), MaxConnections: connections, BusyTimeout: 5 * time.Second,
					})
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() {
						if err := d.Close(); err != nil {
							t.Error(err)
						}
					})
					return d.RelationalPool()
				}
				catalog := PlacementCatalog{Pool: open("catalog", 4)}
				stores := make(map[string]routing.PhysicalStore)
				names := make([]string, count)
				connections := 32 / count
				if budget == "per-shard" {
					connections = 4
				}
				for i := range names {
					names[i] = fmt.Sprintf("shard_%02d", i)
					stores[names[i]] = PhysicalRepository{Pool: open(names[i], connections), Shard: names[i], MaxChangeBytes: 4096}
				}
				const module, namespace = "scale.engine", "records"
				policy := topology.Placement{Strategy: topology.Hash, Partitions: 256}
				owners := make([]string, policy.Partitions)
				for i := range owners {
					owners[i] = names[i%count]
				}
				directory, err := routing.OpenDirectory(ctx, catalog, []topology.Assignment{{
					ModuleID: module, Namespace: namespace, Policy: policy, InitialOwners: owners, Initialize: true,
				}}, stores)
				if err != nil {
					t.Fatal(err)
				}
				repo, err := directory.Lookup(module, namespace, policy)
				if err != nil {
					t.Fatal(err)
				}
				const workers = 16
				keys := make([][]data.Key, workers)
				revisions := make([][]data.Revision, workers)
				value := data.Value{Payload: []byte(`{"n":1}`), PayloadVersion: 1}
				for w := range keys {
					keys[w] = make([]data.Key, count)
					revisions[w] = make([]data.Revision, count)
					for s := 0; s < count; s++ {
						for nonce := 0; ; nonce++ {
							key := data.Key{Namespace: namespace, ScopeType: "global", ScopeID: "scale",
								RecordKey: fmt.Sprintf("w%02d-s%02d-%d", w, s, nonce)}
							part, err := topology.PartitionFor(policy, key)
							if err != nil {
								t.Fatal(err)
							}
							if owners[part] != names[s] {
								continue
							}
							r, err := repo.Put(ctx, module, key, value, "", 4096, 4096)
							if err != nil {
								t.Fatal(err)
							}
							keys[w][s], revisions[w][s] = key, r.Revision
							break
						}
					}
				}
				{
					type stats struct {
						bins        [10002]uint64
						n, failures uint64
						err         error
					}
					results := make([]stats, workers)
					start := make(chan struct{})
					var wg sync.WaitGroup
					var until time.Time
					for w := range results {
						wg.Add(1)
						go func(w int) {
							defer wg.Done()
							<-start
							r := &results[w]
							for n := uint64(0); time.Now().Before(until); n++ {
								s := int((n + uint64(w)) % uint64(count))
								then := time.Now()
								if n%5 == 0 {
									record, err := repo.Put(ctx, module, keys[w][s], value, revisions[w][s], 4096, 4096)
									if err != nil {
										r.failures++
										r.err = err
										return
									}
									revisions[w][s] = record.Revision
								} else if _, err := repo.Get(ctx, module, keys[w][s]); err != nil {
									r.failures++
									r.err = err
									return
								}
								bucket := int(time.Since(then).Microseconds()/100) + 1
								if bucket > 10001 {
									bucket = 10001
								}
								r.bins[bucket]++
								r.n++
							}
						}(w)
					}
					var before, after syscall.Rusage
					if err := syscall.Getrusage(syscall.RUSAGE_SELF, &before); err != nil {
						t.Fatal(err)
					}
					begin := time.Now()
					until = begin.Add(10 * time.Second)
					close(start)
					wg.Wait()
					elapsed := time.Since(begin).Seconds()
					if err := syscall.Getrusage(syscall.RUSAGE_SELF, &after); err != nil {
						t.Fatal(err)
					}
					var total stats
					for _, result := range results {
						if result.err != nil {
							t.Fatalf("operation failed: %v", result.err)
						}
						total.n += result.n
						total.failures += result.failures
						for i, n := range result.bins {
							total.bins[i] += n
						}
					}
					percentile := func(p uint64) float64 {
						target, seen := (total.n*p+99)/100, uint64(0)
						for i, n := range total.bins {
							seen += n
							if seen >= target {
								if i == 10001 {
									return math.Inf(1)
								}
								return float64(i) / 10
							}
						}
						return 1000
					}
					cpu := func(r syscall.Rusage) float64 {
						return float64(r.Utime.Sec+r.Stime.Sec) + float64(r.Utime.Usec+r.Stime.Usec)/1e6
					}
					t.Logf("scale shards=%d round=%d operations=%d seconds=%.3f rps=%.2f p95_upper_ms=%.1f p99_upper_ms=%.1f cpu_seconds=%.3f errors=%d overflow=%d",
						count, round, total.n, elapsed, float64(total.n)/elapsed, percentile(95), percentile(99), cpu(after)-cpu(before), total.failures, total.bins[10001])
				}
				for w := range keys {
					for s, key := range keys[w] {
						record, err := repo.Get(ctx, module, key)
						if err != nil || record.Revision != revisions[w][s] {
							t.Fatalf("final revision mismatch worker=%d shard=%d error=%v", w, s, err)
						}
					}
				}
			})
		}
	}
}
