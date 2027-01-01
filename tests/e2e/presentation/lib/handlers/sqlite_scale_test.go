//go:build core_test_sources

package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/domain/access"
	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/presentation/lib/config"
)

// The closed loop measures successful read-modify-write cycles, including
// the cost of CAS retries. Setup, seeding and conservation checks are untimed.
func TestSQLiteShardScaling(t *testing.T) {
	for _, files := range []int{1, 2, 4, 8, 16, 32} {
		t.Run(fmt.Sprintf("files-%d", files), func(t *testing.T) {
			root := t.TempDir()
			objects := filepath.Join(root, "objects")
			if err := os.Mkdir(objects, 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(root, 0700); err != nil {
				t.Fatal(err)
			}
			paths := make([]string, files)
			ids := make([]string, files)
			for i := range files {
				ids[i] = fmt.Sprintf("shard%d", i)
				paths[i] = filepath.Join(root, ids[i]+".db")
			}
			t.Logf("disposable SQLite=%v FS=%s no network", paths, objects)
			cfg := localStorageRuntimeConfig(paths[0], config.ObjectStoreConfig{Type: "fs", Directory: objects})
			// This suite verifies conservation at saturation. Give the SQL queue a
			// separate budget from the one-second overload fixture. Keep FULL sync,
			// eight clients, bounded waits and no retries for rejected requests.
			cfg.Resources.Interactive.Wait = 10 * time.Second
			cfg.Database.SQLiteBusyTimeout = 10 * time.Second
			a := config.ShardingAccess{Monitoring: "monitor", Shards: "shards", Balancing: "balancing", Resources: "resources", Coordinator: "execution", Audit: "audit"}
			for _, g := range []string{a.Monitoring, a.Shards, a.Balancing, a.Resources, a.Coordinator, a.Audit} {
				cfg.AccessGroups[g] = access.LevelWrite
			}
			const module = "engine.scale"
			policy := topology.Placement{Strategy: topology.Affinity, Partitions: 32}
			owners := make([]string, 32)
			for i := range owners {
				owners[i] = ids[i%files]
			}
			cfg.Sharding = &config.ShardingConfig{Access: a, SystemID: ids[0], MaxJournalChangeBytes: 16 << 20,
				MigrationWorker: config.MigrationWorkerConfig{Concurrency: 1, PageRows: 4, PageBytes: 32 << 20, StepsPerTask: 1, LeaseDuration: 6 * time.Second, TaskTimeout: 3 * time.Second, PollInterval: 20 * time.Millisecond},
				Assignments:     []topology.Assignment{{ModuleID: module, Namespace: "records", Policy: policy, InitialOwners: owners, Initialize: true}}}
			for i := 1; i < files; i++ {
				db := cfg.Database
				db.SQLitePath = paths[i]
				cfg.Sharding.Shards = append(cfg.Sharding.Shards, config.ShardConfig{ID: ids[i], Database: db})
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			defer cancel()
			r, _, err := startTestRuntime(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := r.Close(); err != nil {
					t.Error(err)
				}
			}()
			if err = r.Registry().Register(module); err != nil {
				t.Fatal(err)
			}
			store, err := r.Data().RegisterDataModule(ModuleDataDescriptor{ModuleID: module, Namespaces: []ModuleDataNamespace{{Name: "records", Mode: ModuleDataPersistent, Placement: policy, ScopeTypes: []string{"group"}}}})
			if err != nil {
				t.Fatal(err)
			}
			// Find a scope per virtual partition. Use exactly the same scopes on every topology.
			var scopes [32]string
			for i, n := 0, 0; n < len(scopes); i++ {
				if i > 10000 {
					t.Fatal("incomplete partition coverage")
				}
				k := data.Key{ScopeType: "group", ScopeID: fmt.Sprintf("g%d", i), Namespace: "records", RecordKey: "seed"}
				p, e := topology.PartitionFor(policy, k)
				if e != nil {
					t.Fatal(e)
				}
				if scopes[p] == "" {
					scopes[p] = k.ScopeID
					n++
				}
			}
			for _, shape := range []string{"uniform", "hot-group", "hot-key"} {
				t.Run(shape, func(t *testing.T) { exerciseSQLiteScale(t, ctx, store, files, shape, scopes) })
			}
		})
	}
}

func exerciseSQLiteScale(t *testing.T, ctx context.Context, store *ModuleDataStore, files int, shape string, scopes [32]string) {
	const workers = 8
	cycles := 256
	if os.Getenv("CORE_SQLITE_SCALE_EXTENDED") == "1" {
		cycles = 4096
	}
	keys := make([]data.Key, 32)
	for i := range keys {
		scope := scopes[i]
		if shape == "hot-group" {
			scope = scopes[0]
		}
		keys[i] = data.Key{Namespace: "records", ScopeType: "group", ScopeID: scope, RecordKey: fmt.Sprintf("%s-%d", shape, i)}
		if _, err := store.Put(ctx, keys[i], data.Value{Payload: []byte(`{"n":0}`), PayloadVersion: 1}, ""); err != nil {
			t.Fatal(err)
		}
	}
	expected := make([]int, len(keys))
	which := func(i int) int {
		if shape == "hot-key" {
			return 0
		}
		return i % len(keys)
	}
	for i := range cycles {
		expected[which(i)]++
	}
	latencies := make([]time.Duration, cycles)
	var retries [workers]int
	var wg sync.WaitGroup
	start := make(chan struct{})
	for worker := range workers {
		wg.Go(func() {
			<-start
			for i := worker; i < cycles; i += workers {
				key := keys[which(i)]
				began := time.Now()
				for {
					record, err := store.Get(ctx, key)
					if err != nil {
						t.Error(err)
						return
					}
					var counter struct {
						N int `json:"n"`
					}
					err = json.Unmarshal(record.Payload, &counter)
					if err != nil {
						t.Error(err)
						return
					}
					_, err = store.Put(ctx, key, data.Value{Payload: fmt.Appendf(nil, `{"n":%d}`, counter.N+1), PayloadVersion: 1}, record.Revision)
					if errors.Is(err, data.ErrConflict) {
						retries[worker]++
						continue
					}
					if err != nil {
						t.Error(err)
						return
					}
					break
				}
				latencies[i] = time.Since(began)
			}
		})
	}
	began := time.Now()
	close(start)
	wg.Wait()
	elapsed := time.Since(began)
	for i, k := range keys {
		record, err := store.Get(ctx, k)
		if err != nil || string(record.Payload) != fmt.Sprintf(`{"n":%d}`, expected[i]) {
			t.Fatalf("key %d expected %d got %s error %v", i, expected[i], record.Payload, err)
		}
	}
	if t.Failed() {
		return
	}
	slices.Sort(latencies)
	conflicts := 0
	for _, n := range retries {
		conflicts += n
	}
	pct := func(q int) int64 { return latencies[(q*cycles+99)/100-1].Microseconds() }
	t.Logf("SCALE %d %s %d %.1f %d %d %d %d max_us=%d", files, shape, cycles, float64(cycles)/elapsed.Seconds(), pct(50), pct(95), pct(99), conflicts, latencies[len(latencies)-1].Microseconds())
}
