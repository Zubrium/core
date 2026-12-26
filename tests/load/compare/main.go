//go:build core_load_harness && core_test_sources

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/Zubrium/core/v2/tests/load/fixture"
	"github.com/Zubrium/core/v2/tests/load/telemetry"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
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
	operation := os.Getenv("CORE_COMPARE_OPERATION")
	if operation == "" {
		operation = "mixed"
	}
	if operation != "mixed" {
		valid := false
		for _, op := range ops {
			if operation == op {
				valid = true
				break
			}
		}
		if !valid {
			panic("unknown comparison operation")
		}
	}
	for _, op := range ops {
		if e = f.Execute(context.Background(), op); e != nil {
			panic(e)
		}
	}
	if operation != "mixed" {
		ops = []string{operation}
	}
	seconds, err := strconv.Atoi(os.Getenv("CORE_COMPARE_SECONDS"))
	if err != nil || seconds < 1 || seconds > 3600 || os.Getenv("CORE_COMPARE_INSTRUMENTED") != "1" {
		panic("use compare-instrumented.py with an explicit duration")
	}
	// PostgreSQL lock waits are sampled from a separate connection. Short
	// waits can fall between samples, so this is a lower-resolution estimate.
	var stop, stopped chan struct{}
	var pgSamples, pgWaitSamples, pgWaitBackends, pgSampleErrors int64
	if strings.HasPrefix(backend, "postgres-") {
		observer, err := pgx.Connect(context.Background(), os.Getenv("CORE_LOAD_DATABASE_URL"))
		if err != nil {
			panic(err)
		}
		defer observer.Close(context.Background())
		stop, stopped = make(chan struct{}), make(chan struct{})
		go func() {
			defer close(stopped)
			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-stop:
					return
				case <-ticker.C:
					var n int64
					err := observer.QueryRow(context.Background(), `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND usename=current_user AND pid<>pg_backend_pid() AND wait_event_type='Lock'`).Scan(&n)
					if err != nil {
						pgSampleErrors++
						continue
					}
					pgSamples++
					if n > 0 {
						pgWaitSamples++
						pgWaitBackends += n
					}
				}
			}
		}()
	}
	telemetry.Reset()
	var before, after syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &before)
	start := time.Now()
	end := start.Add(time.Duration(seconds) * time.Second)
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
			for n := i; time.Now().Before(end); n++ {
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
	if stop != nil {
		close(stop)
		<-stopped
	}
	syscall.Getrusage(syscall.RUSAGE_SELF, &after)
	lat := append(results[0].lat, results[1].lat...)
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	pct := func(p float64) float64 { return float64(lat[int(float64(len(lat)-1)*p)]) / 1000 }
	cpu := func(r syscall.Rusage) float64 {
		return float64(r.Utime.Sec+r.Stime.Sec) + float64(r.Utime.Usec+r.Stime.Usec)/1e6
	}
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	report := map[string]any{"backend": backend, "workers": 2, "seconds": elapsed, "requests": len(lat), "rps": float64(len(lat)) / elapsed, "p50_ms": pct(.5), "p95_ms": pct(.95), "p99_ms": pct(.99), "errors": results[0].errors + results[1].errors, "cpu_seconds": cpu(after) - cpu(before), "max_rss_native": after.Maxrss, "heap_bytes": m.HeapAlloc, "sql": telemetry.Snapshot()}
	report["os"] = runtime.GOOS
	report["operation"] = operation
	report["max_rss_unit"] = "KiB"
	if runtime.GOOS == "darwin" {
		report["max_rss_unit"] = "bytes"
	}
	if stop != nil {
		report["postgres_lock_sampling"] = map[string]int64{"interval_ms": 10, "samples": pgSamples, "samples_with_wait": pgWaitSamples, "waiting_backend_samples": pgWaitBackends, "errors": pgSampleErrors}
	}
	if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
		panic(fmt.Errorf("encode report: %w", err))
	}
}
