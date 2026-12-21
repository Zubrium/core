//go:build core_load_harness && core_test_sources

package main

import (
	"context"
	"encoding/json"
	"github.com/Zubrium/core/tests/load/fixture"
	"github.com/google/uuid"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

func main() {
	if len(os.Args) != 4 {
		panic("usage: compare <absolute-workspace> <backend> <run-id>")
	}
	id, backend := os.Args[3], os.Args[2]
	if id == "random" {
		id = strings.ReplaceAll(uuid.NewString(), "-", "")[:16]
	}
	os.Setenv("CORE_LOAD_CONFIRM", id)
	f, e := fixture.New(context.Background(), fixture.Options{RunID: id, Workspace: os.Args[1], Backend: backend, Atlas: os.Getenv("CORE_LOAD_ATLAS")})
	if e != nil {
		panic(e)
	}
	defer f.Close()
	ops := []string{"module-read", "module-cas", "file-read", "session"}
	for _, op := range ops {
		if e = f.Execute(context.Background(), op); e != nil {
			panic(e)
		}
	}
	var before, after syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &before)
	start := time.Now()
	end := start.Add(5 * time.Second)
	type result struct {
		lat    []int64
		errors int
	}
	results := make([]result, 2)
	var wg sync.WaitGroup
	for i := range results {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for n := i; time.Now().Before(end); n += 2 {
				then := time.Now()
				err := f.Execute(context.Background(), ops[n%len(ops)])
				results[i].lat = append(results[i].lat, time.Since(then).Microseconds())
				if err != nil {
					results[i].errors++
				}
			}
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start).Seconds()
	syscall.Getrusage(syscall.RUSAGE_SELF, &after)
	lat := append(results[0].lat, results[1].lat...)
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	pct := func(p float64) float64 { return float64(lat[int(float64(len(lat)-1)*p)]) / 1000 }
	cpu := func(r syscall.Rusage) float64 {
		return float64(r.Utime.Sec+r.Stime.Sec) + float64(r.Utime.Usec+r.Stime.Usec)/1e6
	}
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	json.NewEncoder(os.Stdout).Encode(map[string]any{"backend": backend, "workers": 2, "seconds": elapsed, "requests": len(lat), "rps": float64(len(lat)) / elapsed, "p50_ms": pct(.5), "p95_ms": pct(.95), "p99_ms": pct(.99), "errors": results[0].errors + results[1].errors, "cpu_seconds": cpu(after) - cpu(before), "max_rss_native": after.Maxrss, "heap_bytes": m.HeapAlloc, "sql_reads_writes": "not instrumented", "lock_waits": "not instrumented"})
}
