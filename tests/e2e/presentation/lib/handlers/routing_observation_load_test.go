//go:build core_test_sources && (linux || darwin)

package handlers

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/measurements"
	"github.com/Zubrium/core/v3/domain/access"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/presentation/lib/config"
)

// Each worker owns its histogram. Values above 4096 microseconds are grouped
// in millisecond buckets; reported percentiles are bucket upper bounds.
type observationHistogram struct {
	short    [4096]uint64
	long     [1000]uint64
	overflow uint64
}

func (h *observationHistogram) add(d time.Duration) {
	us := (d.Nanoseconds() + 999) / 1000
	if us < 1 {
		us = 1
	}
	if us <= int64(len(h.short)) {
		h.short[us-1]++
		return
	}
	ms := (us + 999) / 1000
	if ms <= int64(len(h.long)) {
		h.long[ms-1]++
		return
	}
	h.overflow++
}

func (h *observationHistogram) merge(other *observationHistogram) {
	for i, n := range other.short {
		h.short[i] += n
	}
	for i, n := range other.long {
		h.long[i] += n
	}
	h.overflow += other.overflow
}

func (h *observationHistogram) percentile(total, percent uint64) time.Duration {
	rank := (total*percent + 99) / 100
	var count uint64
	for i, n := range h.short {
		count += n
		if count >= rank {
			return time.Duration(i+1) * time.Microsecond
		}
	}
	for i, n := range h.long {
		count += n
		if count >= rank {
			return time.Duration(i+1) * time.Millisecond
		}
	}
	return 0 // The requested percentile exceeded the histogram range.
}

func observationCPU() float64 {
	var u syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &u) != nil {
		return -1
	}
	return float64(u.Utime.Sec) + float64(u.Utime.Usec)/1e6 +
		float64(u.Stime.Sec) + float64(u.Stime.Usec)/1e6
}

// TestRoutingObservationLoad is opt-in. It compares actual SQLite-backed
// runtime reads with and without the recorder, using only t.TempDir resources.
func TestRoutingObservationLoad(t *testing.T) {
	if os.Getenv("CORE_ROUTING_LOAD_CONFIRM") != "disposable" {
		t.Skip("explicit disposable load test required")
	}
	for round := 0; round < 3; round++ {
		order := []bool{false, true}
		if round%2 != 0 {
			order = []bool{true, false}
		}
		for _, enabled := range order {
			t.Run(fmt.Sprintf("round-%d-observer-%t", round+1, enabled), func(t *testing.T) {
				root := t.TempDir()
				if err := os.Chmod(root, 0700); err != nil {
					t.Fatal(err)
				}
				objects := filepath.Join(root, "objects")
				if err := os.Mkdir(objects, 0700); err != nil {
					t.Fatal(err)
				}
				cfg := localStorageRuntimeConfig(filepath.Join(root, "system.db"), config.ObjectStoreConfig{Type: "fs", Directory: objects})
				groups := config.ShardingAccess{Monitoring: "shard_monitor", Shards: "shard_manage", Balancing: "shard_balance", Resources: "shard_resources", Coordinator: "shard_coordinator", Audit: "shard_audit"}
				for _, group := range []string{groups.Monitoring, groups.Shards, groups.Balancing, groups.Resources, groups.Coordinator, groups.Audit} {
					cfg.AccessGroups[group] = access.LevelWrite
				}
				p := topology.Placement{Strategy: topology.Single, Partitions: 1}
				cfg.Sharding = &config.ShardingConfig{SystemID: "system", Access: groups, MaxJournalChangeBytes: 16 << 20,
					MigrationWorker: config.MigrationWorkerConfig{Concurrency: 1, PageRows: 1, PageBytes: 32 << 20, StepsPerTask: 1, LeaseDuration: 6 * time.Second, TaskTimeout: 3 * time.Second, PollInterval: 20 * time.Millisecond},
					Assignments:     []topology.Assignment{{ModuleID: "engine.test", Namespace: "records", Policy: p, InitialOwners: []string{"system"}, Initialize: true}}}
				var recorder *measurements.AttemptRecorder
				if enabled {
					var err error
					recorder, err = measurements.NewAttemptRecorder(time.Second, 20, 10)
					if err != nil {
						t.Fatal(err)
					}
					cfg.Sharding.OperationObserver = recorder
				}
				r, _, err := startTestRuntime(t.Context(), cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer r.Close()
				if recorder != nil {
					if err := recorder.Start(); err != nil {
						t.Fatal(err)
					}
					defer recorder.Stop()
				}
				if err := r.Registry().Register("engine.test"); err != nil {
					t.Fatal(err)
				}
				store, err := r.registerDataModule(ModuleDataDescriptor{ModuleID: "engine.test", Namespaces: []ModuleDataNamespace{{Placement: Placement{Strategy: "single", Partitions: 1}, Mode: ModuleDataPersistent, Name: "records", ScopeTypes: []string{"global"}}}})
				if err != nil {
					t.Fatal(err)
				}
				key := ModuleDataKey{Namespace: "records", ScopeType: "global", ScopeID: "global", RecordKey: "record"}
				if _, err := store.Put(t.Context(), key, ModuleDataValue{Payload: []byte(`{"ok":true}`), PayloadVersion: 1}, ""); err != nil {
					t.Fatal(err)
				}
				for i := 0; i < 100; i++ {
					if _, err := store.Get(t.Context(), key); err != nil {
						t.Fatal(err)
					}
				}

				const workers = 4
				type result struct {
					count, errors uint64
					hist          observationHistogram
				}
				results := make([]result, workers)
				var wg sync.WaitGroup
				start := make(chan struct{})
				var deadline time.Time
				for i := range results {
					wg.Add(1)
					go func(i int) {
						defer wg.Done()
						<-start
						for time.Now().Before(deadline) {
							begin := time.Now()
							_, err := store.Get(t.Context(), key)
							results[i].hist.add(time.Since(begin))
							results[i].count++
							if err != nil {
								results[i].errors++
							}
						}
					}(i)
				}
				cpuStart := observationCPU()
				begin := time.Now()
				deadline = begin.Add(3 * time.Second)
				close(start)
				wg.Wait()
				elapsed := time.Since(begin)
				cpuEnd := observationCPU()
				if cpuStart < 0 || cpuEnd < cpuStart {
					t.Fatal("process CPU measurement unavailable")
				}
				if recorder != nil {
					end := time.Now().Truncate(time.Second)
					observations, err := recorder.Read(end.Add(-time.Second), end)
					if err != nil {
						t.Fatalf("read completed observation bucket: %v", err)
					}
					var observed uint64
					for series, total := range observations {
						if series.Module != "engine.test" || series.Namespace != "records" || !series.PartitionKnown {
							t.Fatalf("unexpected observation series: %+v", series)
						}
						observed += total.Count
					}
					if observed == 0 {
						t.Fatal("recorder did not observe workload")
					}
				}
				var count, failures uint64
				var hist observationHistogram
				for i := range results {
					count += results[i].count
					failures += results[i].errors
					hist.merge(&results[i].hist)
				}
				var mem runtime.MemStats
				runtime.ReadMemStats(&mem)
				if count == 0 || failures != 0 || hist.percentile(count, 95) == 0 || hist.percentile(count, 99) == 0 {
					t.Fatalf("invalid measurement count=%d errors=%d overflow=%d", count, failures, hist.overflow)
				}
				t.Logf("OBSERVATION round=%d enabled=%t workers=%d count=%d errors=%d seconds=%.3f rps=%.2f p95_upper_us=%d p99_upper_us=%d cpu_seconds=%.3f heap_bytes=%d overflow=%d",
					round+1, enabled, workers, count, failures, elapsed.Seconds(), float64(count)/elapsed.Seconds(),
					hist.percentile(count, 95).Microseconds(), hist.percentile(count, 99).Microseconds(), cpuEnd-cpuStart, mem.HeapAlloc, hist.overflow)
			})
		}
	}
}
