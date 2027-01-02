//go:build core_test_sources && (linux || darwin)

package repositories

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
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

// TestSQLitePhysicalShardScale compares shard counts across two verified devices.
// Both roots must be new, explicitly named directories on distinct devices.
func TestSQLitePhysicalShardScale(t *testing.T) {
	id := os.Getenv("CORE_QA_SHARD_RUN_ID")
	if id == "" {
		t.Skip("explicit disposable physical shard run required")
	}
	if !regexp.MustCompile(`^[a-f0-9]{32}$`).MatchString(id) {
		t.Fatal("invalid run ID")
	}
	paths := []string{os.Getenv("CORE_QA_SHARD_DISK_A"), os.Getenv("CORE_QA_SHARD_DISK_B")}
	for i, path := range paths {
		if !filepath.IsAbs(path) || filepath.Clean(path) != path || filepath.Base(path) != "core-shard-qa-"+id+[]string{"-a", "-b"}[i] {
			t.Fatal("invalid run directory")
		}
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
		path := path
		t.Cleanup(func() {
			if err := os.Remove(path); err != nil {
				t.Errorf("remove own root: %v", err)
			}
		})
	}
	var devices [2]uint64
	for i, path := range paths {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		devices[i] = uint64(info.Sys().(*syscall.Stat_t).Dev)
	}
	if devices[0] == devices[1] {
		t.Fatal("physical shard test requires distinct filesystem devices")
	}
	t.Logf("run=%s roots=%q,%q devices=%d,%d workers=16 duration=10s rounds=3", id, paths[0], paths[1], devices[0], devices[1])
	ctx := context.Background()
	for _, budget := range []string{"total", "per-shard"} {
		for round := 1; round <= 3; round++ {
			layouts := []string{"a", "b", "ab", "abab", "abababab"}
			if round == 2 {
				layouts = []string{"abababab", "abab", "ab", "b", "a"}
			}
			for _, layout := range layouts {
				t.Run(fmt.Sprintf("%s/round-%d/%s", budget, round, layout), func(t *testing.T) {
					dirs := [2]string{}
					for i, root := range paths {
						dir := filepath.Join(root, fmt.Sprintf("%s-%d-%s", budget, round, layout))
						if err := os.Mkdir(dir, 0700); err != nil {
							t.Fatal(err)
						}
						dirs[i] = dir
						t.Cleanup(func() {
							names := []string{"catalog.db"}
							for i := 0; i < len(layout); i++ {
								names = append(names, fmt.Sprintf("shard-%02d.db", i))
							}
							for _, name := range names {
								for _, suffix := range []string{"", "-wal", "-shm", ".website-engine.lock"} {
									if err := os.Remove(filepath.Join(dir, name+suffix)); err != nil && !os.IsNotExist(err) {
										t.Errorf("remove own database: %v", err)
									}
								}
							}
							if err := os.Remove(dir); err != nil {
								t.Errorf("remove own directory: %v", err)
							}
						})
					}
					open := func(dir, name string, connections int) db.Pool {
						d, err := sqliteadapter.OpenSQLite(ctx, sqliteadapter.SQLiteConfig{Path: filepath.Join(dir, name), MaxConnections: connections, BusyTimeout: 5 * time.Second})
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
					catalog := PlacementCatalog{Pool: open(dirs[0], "catalog.db", 4)}
					count := len(layout)
					connections := 4
					if budget == "total" {
						connections = 32 / count
					}
					stores := make(map[string]routing.PhysicalStore)
					names := make([]string, count)
					for i, letter := range layout {
						name := fmt.Sprintf("shard-%02d", i)
						names[i] = name
						dir := dirs[0]
						if letter == 'b' {
							dir = dirs[1]
						}
						stores[name] = PhysicalRepository{Pool: open(dir, name+".db", connections), Shard: name, MaxChangeBytes: 4096}
					}
					const module, namespace = "scale.engine", "records"
					policy := topology.Placement{Strategy: topology.Hash, Partitions: 256}
					owners := make([]string, policy.Partitions)
					for i := range owners {
						owners[i] = names[i%count]
					}
					directory, err := routing.OpenDirectory(ctx, catalog, []topology.Assignment{{ModuleID: module, Namespace: namespace, Policy: policy, InitialOwners: owners, Initialize: true}}, stores)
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
								key := data.Key{Namespace: namespace, ScopeType: "global", ScopeID: "scale", RecordKey: fmt.Sprintf("w%02d-s%02d-%d", w, s, nonce)}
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
					type stats struct {
						bins [10002]uint64
						n    uint64
						err  error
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
										r.err = err
										return
									}
									revisions[w][s] = record.Revision
								} else if _, err := repo.Get(ctx, module, keys[w][s]); err != nil {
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
					for _, r := range results {
						if r.err != nil {
							t.Fatal(r.err)
						}
						total.n += r.n
						for i, n := range r.bins {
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
						return math.Inf(1)
					}
					cpu := func(r syscall.Rusage) float64 {
						return float64(r.Utime.Sec+r.Stime.Sec) + float64(r.Utime.Usec+r.Stime.Usec)/1e6
					}
					t.Logf("physical-scale budget=%s round=%d layout=%s operations=%d seconds=%.3f rps=%.2f p95_upper_ms=%.1f p99_upper_ms=%.1f cpu_seconds=%.3f overflow=%d", budget, round, layout, total.n, elapsed, float64(total.n)/elapsed, percentile(95), percentile(99), cpu(after)-cpu(before), total.bins[10001])
					for w := range keys {
						for s, key := range keys[w] {
							record, err := repo.Get(ctx, module, key)
							if err != nil || record.Revision != revisions[w][s] {
								t.Fatalf("final revision mismatch worker=%d shard=%d err=%v", w, s, err)
							}
						}
					}
				})
			}
		}
	}
}
