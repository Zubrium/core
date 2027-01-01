//go:build core_test_sources

package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	d "github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/infrastructure/db/repositories"
	hostconfig "github.com/Zubrium/core/v3/presentation/lib/config"
	"github.com/jackc/pgx/v5/pgxpool"
)

// This opt-in benchmark uses only freshly provisioned disposable storage.
func TestModuleDataPerformanceComparison(t *testing.T) {
	if os.Getenv("MODULE_DATA_BENCH") != "1" {
		t.Skip("explicit disposable benchmark opt-in required")
	}
	backend := os.Getenv("MODULE_DATA_BENCH_BACKEND")
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	objects := filepath.Join(root, "objects")
	if err := os.Mkdir(objects, 0700); err != nil {
		t.Fatal(err)
	}
	cfg := localStorageRuntimeConfig(filepath.Join(root, "core.db"), hostconfig.ObjectStoreConfig{Type: "fs", Directory: objects})
	var observer *pgxpool.Pool
	if backend == "postgres" {
		dsn, migration := os.Getenv("BENCH_RUNTIME_DSN"), os.Getenv("BENCH_MIGRATION_DSN")
		if err := hostconfig.ValidateDatabaseURLs(dsn, migration); err != nil {
			t.Fatal(err)
		}
		parsed, err := pgxpool.ParseConfig(dsn)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(parsed.ConnConfig.Database, "zubrium_core_qa_benchmark_") &&
			!strings.HasPrefix(parsed.ConnConfig.Database, "zubrium_core_qa_benchmark2_") {
			t.Fatal("refusing non-disposable benchmark database")
		}
		observer, err = pgxpool.NewWithConfig(context.Background(), parsed)
		if err != nil {
			t.Fatal(err)
		}
		defer observer.Close()
		var initialized bool
		var others int
		if err = observer.QueryRow(context.Background(), `SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname='data'),(SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid())`).Scan(&initialized, &others); err != nil || initialized || others != 0 {
			t.Fatalf("database must be empty and unused: %v %d %v", initialized, others, err)
		}
		cfg.Database = hostconfig.DatabaseConfig{PrimaryMode: hostconfig.StablePrimary, Type: hostconfig.DatabaseTypePostgres, URL: withApplicationName(t, dsn, "module-data-bench"), MinConnections: 1, MaxConnections: 8, ConnectTimeout: 5 * time.Second, MaxLifetime: time.Hour, MaxIdleTime: time.Minute, HealthInterval: time.Second}
		cfg.MigrationDatabaseURL = migration
		cfg.AtlasBinary = os.Getenv("TEST_ATLAS_BINARY")
		cfg.MigrationLockTimeout = 30 * time.Second
	} else if backend != "sqlite" {
		t.Fatal("backend must be sqlite or postgres")
	}
	ctx := context.Background()
	rt, _, err := startTestRuntime(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	counts := &countedRepository{Repository: repositories.ModuleDataRepository{Pool: rt.database}}
	rt.moduleDataRepository = counts
	desc := ModuleDataDescriptor{ModuleID: "engine.benchmark", Namespaces: []ModuleDataNamespace{
		{Name: "persistent", Placement: Placement{Strategy: "single", Partitions: 1}, Mode: ModuleDataPersistent, ScopeTypes: []string{"global"}},
		{Name: "ephemeral", Placement: Placement{Strategy: "single", Partitions: 1}, Mode: ModuleDataEphemeral, ScopeTypes: []string{"global"}},
	}}
	if err = rt.Registry().Register(desc.ModuleID); err != nil {
		t.Fatal(err)
	}
	store, err := rt.registerDataModule(desc)
	if err != nil {
		t.Fatal(err)
	}
	runtime.SetBlockProfileRate(1)
	defer runtime.SetBlockProfileRate(0)
	runtime.SetMutexProfileFraction(1)
	defer runtime.SetMutexProfileFraction(0)
	modes := []string{"persistent", "ephemeral"}
	if only := os.Getenv("MODULE_DATA_BENCH_ONLY"); only != "" {
		if only != "persistent" && only != "ephemeral" {
			t.Fatal("invalid benchmark mode")
		}
		modes = []string{only}
	}
	for _, mode := range modes {
		result := benchmarkModuleMode(t, store, counts, observer, backend, mode)
		data, err := json.Marshal(result)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("MODULE_DATA_RESULT %s", data)
	}
	if backend == "sqlite" {
		// Hold the writer lock explicitly to measure a known contention interval.
		tx, err := rt.database.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if _, err := tx.NextModuleDataRevision(ctx); err != nil {
			t.Fatal(err)
		}
		started, result := make(chan struct{}), make(chan error, 1)
		begin := time.Now()
		go func() {
			close(started)
			_, err := store.Put(ctx, ModuleDataKey{Namespace: "persistent", ScopeType: "global", ScopeID: "all", RecordKey: "lock-probe"},
				ModuleDataValue{Payload: []byte(`{}`), IndexData: []byte(`{}`), PayloadVersion: 1}, "")
			result <- err
		}()
		<-started
		time.Sleep(100 * time.Millisecond)
		if err := tx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		if err := <-result; err != nil {
			t.Fatal(err)
		}
		t.Logf("SQLITE_FORCED_WRITER_LOCK hold_ms=100 observed_put_ms=%.3f", float64(time.Since(begin).Nanoseconds())/1e6)
	}
}

type countedRepository struct {
	d.Repository
	reads, writes atomic.Int64
	mu            sync.Mutex
	firstError    error
}

func (c *countedRepository) observe(err error) {
	if err != nil {
		c.mu.Lock()
		if c.firstError == nil {
			c.firstError = err
		}
		c.mu.Unlock()
	}
}
func (c *countedRepository) Get(ctx context.Context, o string, k d.Key) (d.Record, error) {
	c.reads.Add(1)
	r, err := c.Repository.Get(ctx, o, k)
	if err != nil {
		c.observe(fmt.Errorf("get: %w", err))
	}
	return r, err
}
func (c *countedRepository) Put(ctx context.Context, o string, k d.Key, v d.Value, r d.Revision, p, i int) (d.Record, error) {
	c.writes.Add(2)
	result, err := c.Repository.Put(ctx, o, k, v, r, p, i)
	if err != ErrModuleDataConflict {
		if err != nil {
			c.observe(fmt.Errorf("put: %w", err))
		}
	}
	return result, err
}

func cpuNanos(t *testing.T) int64 {
	var r syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &r); err != nil {
		t.Fatal(err)
	}
	return r.Utime.Nano() + r.Stime.Nano()
}

// Go's mutex profile reports sampled contention cycles. Restrict the sum to
// stacks containing the engine memory store or the SQLite driver.
func lockNanos() int64             { return profileNanos("mutex", false) }
func sqliteWriterWaitNanos() int64 { return profileNanos("block", true) }
func profileNanos(profile string, sqliteWriter bool) int64 {
	var buf bytes.Buffer
	_ = pprof.Lookup(profile).WriteTo(&buf, 1)
	var cyclesPerSecond float64
	for _, line := range strings.Split(buf.String(), "\n") {
		if strings.HasPrefix(line, "cycles/second=") {
			fmt.Sscanf(line, "cycles/second=%f", &cyclesPerSecond)
			break
		}
	}
	if cyclesPerSecond <= 0 {
		return 0
	}
	profileRecords := runtime.MutexProfile
	if sqliteWriter {
		profileRecords = runtime.BlockProfile
	}
	n, _ := profileRecords(nil)
	records := make([]runtime.BlockProfileRecord, n+32)
	for {
		n, ok := profileRecords(records)
		if !ok {
			records = make([]runtime.BlockProfileRecord, n+32)
			continue
		}
		records = records[:n]
		break
	}
	var cycles int64
	for _, r := range records {
		frames := runtime.CallersFrames(r.Stack())
		match := false
		for {
			f, more := frames.Next()
			if (sqliteWriter && strings.Contains(f.Function, "infrastructure/db/adapters/sqlite.(*SQLiteDatabase).acquireWriter")) || (!sqliteWriter && strings.Contains(f.Function, "infrastructure/db/ephemeral.")) {
				match = true
			}
			if !more {
				break
			}
		}
		if match {
			cycles += r.Cycles
		}
	}
	return int64(float64(cycles) * 1e9 / cyclesPerSecond)
}

func benchmarkModuleMode(t *testing.T, store *ModuleDataStore, sql *countedRepository, observer *pgxpool.Pool, backend, mode string) map[string]any {
	t.Helper()
	ctx := context.Background()
	key := func(n int) ModuleDataKey {
		return ModuleDataKey{Namespace: mode, ScopeType: "global", ScopeID: "all", RecordKey: fmt.Sprintf("key-%02d", n)}
	}
	value := ModuleDataValue{Payload: []byte(`{"value":"benchmark"}`), IndexData: []byte(`{}`), PayloadVersion: 1, TTL: time.Hour}
	for i := 0; i < 16; i++ {
		if _, err := store.Put(ctx, key(i), value, ""); err != nil {
			t.Fatal(err)
		}
	}
	sql.reads.Store(0)
	sql.writes.Store(0)
	beforeLock := lockNanos()
	beforeWriterWait := sqliteWriterWaitNanos()
	beforeCPU := cpuNanos(t)
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	peak := atomic.Uint64{}
	peak.Store(ms.HeapAlloc)
	stop := make(chan struct{})
	done := make(chan struct{})
	var lockSamples atomic.Int64
	go func() {
		defer close(done)
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				var m runtime.MemStats
				runtime.ReadMemStats(&m)
				for old := peak.Load(); m.HeapAlloc > old && !peak.CompareAndSwap(old, m.HeapAlloc); old = peak.Load() {
				}
				if observer != nil && mode == "persistent" {
					var n int
					sample, cancel := context.WithTimeout(ctx, time.Second)
					err := observer.QueryRow(sample, `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='module-data-bench' AND wait_event_type='Lock'`).Scan(&n)
					cancel()
					if err == nil {
						lockSamples.Add(int64(n))
					}
				}
			}
		}
	}()
	const workers = 4
	const duration = 5 * time.Second
	const sampleEvery = 64
	latencies := make([][]int64, workers)
	operations := make([]int64, workers)
	var conflicts, failures atomic.Int64
	var wg sync.WaitGroup
	start := time.Now()
	deadline := start.Add(duration)
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			local := make([]int64, 0)
			var count int64
			for i := 0; time.Now().Before(deadline); i++ {
				k := key((i*7 + w*3) % 16)
				sample := i%sampleEvery == 0
				begin := time.Now()
				record, err := store.Get(ctx, k)
				count++
				if sample {
					local = append(local, time.Since(begin).Nanoseconds())
				}
				if err != nil {
					failures.Add(1)
					continue
				}
				begin = time.Now()
				_, err = store.Put(ctx, k, value, record.Revision)
				count++
				if sample {
					local = append(local, time.Since(begin).Nanoseconds())
				}
				if err != nil {
					if err == ErrModuleDataConflict {
						conflicts.Add(1)
					} else {
						failures.Add(1)
					}
				}
			}
			latencies[w], operations[w] = local, count
		}(worker)
	}
	wg.Wait()
	elapsed := time.Since(start)
	close(stop)
	<-done
	cpu := cpuNanos(t) - beforeCPU
	mutexWait := lockNanos() - beforeLock
	writerWait := sqliteWriterWaitNanos() - beforeWriterWait
	var total int64
	var all []int64
	for i, l := range latencies {
		all = append(all, l...)
		total += operations[i]
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	percentile := func(p float64) float64 { return float64(all[int(float64(len(all)-1)*p)]) / 1e6 }
	if failures.Load() != 0 {
		t.Errorf("%s unexpected failures %d, first SQL error %v", mode, failures.Load(), sql.firstError)
	}
	return map[string]any{"backend": backend, "mode": mode, "workers": workers, "operations": total, "latency_samples": len(all), "sample_every": sampleEvery, "seconds": elapsed.Seconds(), "ops_per_second": float64(total) / elapsed.Seconds(), "p50_ms": percentile(.5), "p95_ms": percentile(.95), "p99_ms": percentile(.99), "process_cpu_seconds": float64(cpu) / 1e9, "peak_heap_bytes": peak.Load(), "sql_reads": sql.reads.Load(), "sql_writes_including_sequence": sql.writes.Load(), "go_store_mutex_wait_ms": float64(mutexWait) / 1e6, "sqlite_writer_queue_wait_ms": float64(writerWait) / 1e6, "postgres_sampled_lock_backend_ms": lockSamples.Load() * 5, "cas_conflicts": conflicts.Load(), "errors": failures.Load()}
}
