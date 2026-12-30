//go:build core_load_harness && core_test_sources

package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/go-sql-driver/mysql"
	"net/url"
	"strconv"

	"github.com/Zubrium/core/v3/tests/load/fixture"
	"github.com/Zubrium/core/v3/tests/load/telemetry"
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
	// The same deterministic operation mix is used for both revisions.
	ops := []string{"identity", "session", "authorization", "authorization-denied", "file-read", "file-read", "file-write", "upload", "module-read", "module-read", "module-cas", "cache-read", "cache-read", "workflow"}
	for _, op := range ops {
		if e = f.Execute(context.Background(), op); e != nil {
			panic(e)
		}
	}
	seconds, err := strconv.Atoi(os.Getenv("CORE_COMPARE_SECONDS"))
	if err != nil || seconds < 1 || seconds > 3600 || os.Getenv("CORE_COMPARE_INSTRUMENTED") != "1" {
		panic("use compare-instrumented.py with an explicit duration")
	}
	rate, rateErr := strconv.Atoi(os.Getenv("CORE_COMPARE_RPS"))
	if rateErr != nil || rate < 1 || rate > 10000 {
		panic("explicit comparison RPS required")
	}
	var mariaBefore map[string]int64
	var maria *sql.DB
	if strings.HasPrefix(backend, "mariadb-") {
		u, err := url.Parse(os.Getenv("CORE_LOAD_DATABASE_URL"))
		if err != nil || u.User == nil {
			panic("invalid MariaDB observer URL")
		}
		password, _ := u.User.Password()
		cfg := mysql.NewConfig()
		cfg.User, cfg.Passwd, cfg.Net, cfg.Addr, cfg.DBName = u.User.Username(), password, "tcp", u.Host, strings.TrimPrefix(u.Path, "/")
		connector, err := mysql.NewConnector(cfg)
		if err != nil {
			panic(err)
		}
		maria = sql.OpenDB(connector)
		defer maria.Close()
		mariaBefore = mariaStatus(maria)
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
	stopWindows := startDiagnosticWindows(f)
	var before, after syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &before)
	timings := os.Getenv("CORE_COMPARE_TIMINGS") == "1"
	var hostBefore map[string]int64
	if timings {
		hostBefore = hostCounters()
	}
	start := time.Now()
	end := start.Add(time.Duration(seconds) * time.Second)
	type result struct {
		lat         []int64
		timings     [3][]int64
		errors      int
		byOperation map[string][]int64
		errorKinds  map[string]int
	}
	type job struct {
		scheduled time.Time
		submitted time.Time
		operation string
	}
	const workers = 64
	jobs := make(chan job, workers*2)
	results := make([]result, workers)
	var wg sync.WaitGroup
	for i := range results {
		results[i].byOperation = make(map[string][]int64)
		results[i].errorKinds = make(map[string]int)
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := range jobs {
				var started time.Time
				if timings {
					started = time.Now()
				}
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				err := f.Execute(ctx, j.operation)
				finished := time.Now()
				cancel()
				latency := finished.Sub(j.scheduled).Microseconds()
				if timings {
					results[i].timings[0] = append(results[i].timings[0], j.submitted.Sub(j.scheduled).Microseconds())
					results[i].timings[1] = append(results[i].timings[1], started.Sub(j.submitted).Microseconds())
					results[i].timings[2] = append(results[i].timings[2], finished.Sub(started).Microseconds())
				}
				results[i].lat = append(results[i].lat, latency)
				results[i].byOperation[j.operation] = append(results[i].byOperation[j.operation], latency)
				if err != nil {
					results[i].errors++
					kind := "other"
					switch {
					case errors.Is(err, context.DeadlineExceeded):
						kind = "deadline"
					case errors.Is(err, context.Canceled):
						kind = "cancelled"
					case strings.Contains(err.Error(), "queue is full or timed out"):
						kind = "overloaded"
					case strings.Contains(err.Error(), "database is locked"):
						kind = "sqlite_busy"
					case strings.Contains(err.Error(), "mismatch"):
						kind = "result_mismatch"
					}
					results[i].errorKinds[j.operation+":"+kind]++
				}
			}
		}(i)
	}
	missed := 0
	total := seconds * rate
	for i := 0; i < total; i++ {
		scheduled := start.Add(time.Duration(int64(i) * int64(time.Second) / int64(rate)))
		if delay := time.Until(scheduled); delay > 0 {
			time.Sleep(delay)
		}
		var submitted time.Time
		if timings {
			submitted = time.Now()
		}
		select {
		case jobs <- job{scheduled: scheduled, submitted: submitted, operation: ops[i%len(ops)]}:
		default:
			missed++
		}
	}
	if delay := time.Until(end); delay > 0 {
		time.Sleep(delay)
	}
	close(jobs)
	wg.Wait()
	elapsed := time.Since(start).Seconds()
	stopWindows()

	if stop != nil {
		close(stop)
		<-stopped
	}
	syscall.Getrusage(syscall.RUSAGE_SELF, &after)
	var lat []int64
	byOperation := make(map[string][]int64)
	errors := 0
	errorKinds := make(map[string]int)
	for _, result := range results {
		for kind, n := range result.errorKinds {
			errorKinds[kind] += n
		}
		lat = append(lat, result.lat...)
		errors += result.errors
		for op, values := range result.byOperation {
			byOperation[op] = append(byOperation[op], values...)
		}
	}
	if len(lat) == 0 {
		panic("no completed samples")
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	pct := func(p float64) float64 { return float64(lat[int(float64(len(lat)-1)*p)]) / 1000 }
	cpu := func(r syscall.Rusage) float64 {
		return float64(r.Utime.Sec+r.Stime.Sec) + float64(r.Utime.Usec+r.Stime.Usec)/1e6
	}
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	report := map[string]any{"backend": backend, "workers": workers, "seconds": elapsed, "requests": len(lat), "rps": float64(len(lat)) / elapsed, "p50_ms": pct(.5), "p95_ms": pct(.95), "p99_ms": pct(.99), "errors": errors, "cpu_seconds": cpu(after) - cpu(before), "max_rss_native": after.Maxrss, "heap_bytes": m.HeapAlloc, "sql": telemetry.Snapshot()}
	report["error_kinds"] = errorKinds
	// Collect scheduler diagnostics outside the measured interval.
	report["admission"] = f.Snapshot()["admission"]
	report["target_rps"] = rate
	report["scheduled"] = total
	report["missed"] = missed
	report["duration_seconds"] = seconds
	if timings {
		var parts [3][]int64
		for _, result := range results {
			for i, values := range result.timings {
				parts[i] = append(parts[i], values...)
			}
		}
		report["timing_diagnostics"] = map[string]any{
			"dispatch": timingPercentiles(parts[0]), "worker_queue": timingPercentiles(parts[1]),
			"service": timingPercentiles(parts[2]), "host_counter_delta": counterDelta(hostBefore, hostCounters()),
		}
	}
	if maria != nil {
		after := mariaStatus(maria)
		for k, v := range mariaBefore {
			after[k] -= v
		}
		report["mariadb_server_status_delta"] = after
	}
	report["os"] = runtime.GOOS
	report["operation"] = "mixed"
	operations := make(map[string]any)
	for op, values := range byOperation {
		sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
		operations[op] = map[string]any{"samples": len(values), "p95_ms": float64(values[int(float64(len(values)-1)*.95)]) / 1000,
			"p99_ms": float64(values[int(float64(len(values)-1)*.99)]) / 1000}
	}
	report["operations"] = operations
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

// Optional diagnostics use a separate time series and never change the normal
// comparison output. Only bounded counters are exported, never error text or SQL.
func startDiagnosticWindows(f *fixture.Fixture) func() {
	path := os.Getenv("CORE_DIAGNOSTIC_WINDOWS")
	if path == "" {
		return func() {}
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		panic(err)
	}
	stop, done := make(chan struct{}), make(chan error, 1)
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		encoder := json.NewEncoder(file)
		for {
			snapshot := f.Snapshot()
			window := make(map[string]any)
			for _, key := range []string{"time", "heap_bytes", "sys_bytes", "goroutines", "gc_cycles",
				"gc_pause_ns", "process_cpu_seconds", "mutex_wait_seconds", "admission",
				"workflow_submitted", "workflow_completed", "workflow_running", "workflow_queue",
				"workflow_ready_age_ms", "runtime_errors", "coordinator_fatal"} {
				if value, ok := snapshot[key]; ok {
					window[key] = value
				}
			}
			window["sql"] = telemetry.Snapshot()
			if err := encoder.Encode(window); err != nil {
				done <- err
				return
			}
			select {
			case <-stop:
				done <- nil
				return
			case <-ticker.C:
			}
		}
	}()
	return func() {
		close(stop)
		err := <-done
		closeErr := file.Close()
		if err != nil {
			panic(err)
		}
		if closeErr != nil {
			panic(closeErr)
		}
	}
}

func timingPercentiles(values []int64) map[string]float64 {
	if len(values) == 0 {
		return nil
	}
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	percentile := func(p float64) float64 { return float64(values[int(float64(len(values)-1)*p)]) / 1000 }
	return map[string]float64{"p50_ms": percentile(.5), "p95_ms": percentile(.95), "p99_ms": percentile(.99)}
}

// Host counters describe the runner's visible kernel and cgroup, not the
// individual benchmark process. Missing counters are omitted.
func hostCounters() map[string]int64 {
	values := make(map[string]int64)
	if runtime.GOOS != "linux" {
		return values
	}
	if data, err := os.ReadFile("/proc/stat"); err == nil {
		fields := strings.Fields(strings.SplitN(string(data), "\n", 2)[0])
		for name, index := range map[string]int{"host_iowait_ticks": 5, "host_steal_ticks": 8} {
			if len(fields) > index && fields[0] == "cpu" {
				if n, err := strconv.ParseInt(fields[index], 10, 64); err == nil {
					values[name] = n
				}
			}
		}
	}
	for _, kind := range []string{"cpu", "io", "memory"} {
		data, err := os.ReadFile("/proc/pressure/" + kind)
		if err != nil {
			continue
		}
		for _, line := range strings.Split(string(data), "\n") {
			fields := strings.Fields(line)
			if len(fields) == 0 || (fields[0] != "some" && fields[0] != "full") {
				continue
			}
			for _, field := range fields[1:] {
				if raw, ok := strings.CutPrefix(field, "total="); ok {
					if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
						values["pressure_"+kind+"_"+fields[0]+"_us"] = n
					}
				}
			}
		}
	}
	if data, err := os.ReadFile("/sys/fs/cgroup/cpu.stat"); err == nil {
		for _, line := range strings.Split(string(data), "\n") {
			fields := strings.Fields(line)
			if len(fields) != 2 || (fields[0] != "nr_throttled" && fields[0] != "throttled_usec" && fields[0] != "usage_usec") {
				continue
			}
			if n, err := strconv.ParseInt(fields[1], 10, 64); err == nil {
				values["cgroup_"+fields[0]] = n
			}
		}
	}
	return values
}

func counterDelta(before, after map[string]int64) map[string]int64 {
	delta := make(map[string]int64)
	for key, start := range before {
		if end, ok := after[key]; ok && end >= start {
			delta[key] = end - start
		}
	}
	return delta
}

// MariaDB status is measured on a dedicated disposable server. The counters
// include all connections to that server, including Core's maintenance tasks.
func mariaStatus(db *sql.DB) map[string]int64 {
	rows, err := db.Query("SHOW GLOBAL STATUS WHERE Variable_name IN ('Com_select','Com_insert','Com_update','Com_delete','Innodb_row_lock_waits','Innodb_row_lock_time')")
	if err != nil {
		panic(err)
	}
	defer rows.Close()
	result := map[string]int64{}
	for rows.Next() {
		var key, value string
		if err := rows.Scan(&key, &value); err != nil {
			panic(err)
		}
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			panic(err)
		}
		result[key] = n
	}
	if err := rows.Err(); err != nil || len(result) != 6 {
		panic("MariaDB status unavailable")
	}
	return result
}
