//go:build core_test_sources

package ephemeral

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	d "github.com/Zubrium/core/v2/domain/data"
)

// TestEphemeralWorkloadMatrix measures each operation separately on disposable memory.
func TestEphemeralWorkloadMatrix(t *testing.T) {
	if os.Getenv("CORE_EPHEMERAL_WORKLOAD") != "1" {
		t.Skip("explicit workload opt-in required")
	}
	ctx := context.Background()
	payload := make([]byte, 1024)
	copy(payload, []byte(`{"value":"`))
	for i := len(`{"value":"`); i < len(payload)-2; i++ {
		payload[i] = 'x'
	}
	copy(payload[len(payload)-2:], []byte(`"}`))
	value := d.Value{Payload: payload, IndexData: []byte(`{}`), PayloadVersion: 1, TTL: time.Hour}
	key := func(i int) d.Key {
		return d.Key{Namespace: "workload", ScopeType: "tenant", ScopeID: fmt.Sprintf("scope-%03d", i%100), RecordKey: fmt.Sprintf("key-%06d", i)}
	}
	for _, size := range []int{1000, 10000, 100000} {
		t.Run(fmt.Sprintf("records_%d", size), func(t *testing.T) {
			m, err := NewModuleData(size, int64(size)*2048)
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			for i := 0; i < size; i++ {
				if _, err := m.Put(ctx, "engine.benchmark", key(i), value, "", 2048, 1024); err != nil {
					t.Fatalf("seed %d: %v", i, err)
				}
			}
			for _, clients := range []int{1, 10, 100, 1000} {
				for _, hot := range []bool{false, true} {
					for _, op := range []string{"get", "put"} {
						t.Run(fmt.Sprintf("clients_%d/hot_%t/%s", clients, hot, op), func(t *testing.T) {
							const perClient = 32
							var cpuBefore syscall.Rusage
							if err := syscall.Getrusage(syscall.RUSAGE_SELF, &cpuBefore); err != nil {
								t.Fatal(err)
							}
							var memBefore runtime.MemStats
							runtime.ReadMemStats(&memBefore)
							samples := make([][]int64, clients)
							var conflicts, failures atomic.Int64
							var wg sync.WaitGroup
							start := make(chan struct{})
							for w := 0; w < clients; w++ {
								wg.Add(1)
								go func(w int) {
									defer wg.Done()
									<-start
									local := make([]int64, 0, perClient)
									for n := 0; n < perClient; n++ {
										i := (w*perClient + n) % size
										if hot {
											i = 0
										}
										k := key(i)
										if op == "get" {
											begin := time.Now()
											_, err := m.Get(ctx, "engine.benchmark", k)
											local = append(local, time.Since(begin).Nanoseconds())
											if err != nil {
												failures.Add(1)
											}
										} else {
											r, err := m.Get(ctx, "engine.benchmark", k)
											if err != nil {
												failures.Add(1)
												continue
											}
											begin := time.Now()
											_, err = m.Put(ctx, "engine.benchmark", k, value, r.Revision, 2048, 1024)
											local = append(local, time.Since(begin).Nanoseconds())
											if errors.Is(err, d.ErrConflict) {
												conflicts.Add(1)
											} else if err != nil {
												failures.Add(1)
											}
										}
									}
									samples[w] = local
								}(w)
							}
							begin := time.Now()
							close(start)
							wg.Wait()
							elapsed := time.Since(begin)
							var cpuAfter syscall.Rusage
							if err := syscall.Getrusage(syscall.RUSAGE_SELF, &cpuAfter); err != nil {
								t.Fatal(err)
							}
							var memAfter runtime.MemStats
							runtime.ReadMemStats(&memAfter)
							var all []int64
							for _, sample := range samples {
								all = append(all, sample...)
							}
							if len(all) == 0 {
								t.Fatal("no samples")
							}
							sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
							p := func(q float64) float64 { return float64(all[int(float64(len(all)-1)*q)]) / 1e6 }
							attempts := clients * perClient
							successes := int64(attempts) - conflicts.Load() - failures.Load()
							result, err := json.Marshal(map[string]any{
								"records": size, "clients": clients, "hot": hot, "operation": op, "payload_bytes": len(payload),
								"attempts": attempts, "latency_samples": len(all), "seconds": elapsed.Seconds(),
								"attempts_per_second": float64(attempts) / elapsed.Seconds(),
								"successes":           successes, "successes_per_second": float64(successes) / elapsed.Seconds(),
								"p50_ms": p(.5), "p95_ms": p(.95), "p99_ms": p(.99),
								"cpu_seconds":       float64(cpuAfter.Utime.Nano()+cpuAfter.Stime.Nano()-cpuBefore.Utime.Nano()-cpuBefore.Stime.Nano()) / 1e9,
								"heap_before_bytes": memBefore.HeapAlloc, "heap_after_bytes": memAfter.HeapAlloc,
								"conflicts": conflicts.Load(), "errors": failures.Load(),
							})
							if err != nil {
								t.Fatal(err)
							}
							t.Logf("EPHEMERAL_WORKLOAD_RESULT %s", result)
							if failures.Load() != 0 || successes <= 0 || len(all) != attempts {
								t.Fatalf("incomplete workload: %s", result)
							}
						})
					}
				}
			}
		})
	}
}
