//go:build core_load_harness && core_test_sources

// The harness is a test-only loopback adapter for the public Core API.
package main

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Zubrium/core/v3/tests/load/fixture"
)

func main() {
	if err := serve(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func serve() (resultErr error) {
	id := flag.String("id", "", "unique disposable run ID")
	workspace := flag.String("workspace", "", "absolute disposable workspace parent")
	info := flag.String("info", "", "new private file for listener address and token")
	backend := flag.String("backend", "", "sqlite-fs, sqlite-s3mock, postgres-fs, postgres-s3mock or postgres-s3")
	atlas := flag.String("atlas", "", "Atlas binary for PostgreSQL")
	profiles := flag.String("runtime-profiles", "", "new private directory for optional Go runtime profiles")
	faults := flag.Bool("faults", false, "enable controlled fault endpoints")
	inflight := flag.Int("max-inflight", 0, "maximum simultaneous requests")
	requests := flag.Int64("max-requests", 0, "maximum operations for this run")
	timeout := flag.Duration("request-timeout", 0, "operation deadline")
	flag.Parse()
	if !filepath.IsAbs(*info) || *inflight < 1 || *requests < 1 || *timeout <= 0 {
		return fmt.Errorf("explicit info path, request limits and timeout required")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	f, err := fixture.New(ctx, fixture.Options{RunID: *id, Workspace: *workspace, Backend: *backend, Atlas: *atlas, Faults: *faults})
	if err != nil {
		return fmt.Errorf("initialize disposable fixture: %s", redact(err.Error()))
	}
	defer func() {
		if err := f.Close(); err != nil {
			resultErr = errors.Join(resultErr, fmt.Errorf("close fixture: %s", redact(err.Error())))
		}
	}()
	if *profiles != "" {
		if !filepath.IsAbs(*profiles) {
			return errors.New("runtime profile directory must be absolute")
		}
		finish, err := startProfiles(*profiles)
		if err != nil {
			return err
		}
		defer func() { resultErr = errors.Join(resultErr, finish()) }()
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return err
	}
	defer listener.Close()
	var random [32]byte
	if _, err := rand.Read(random[:]); err != nil {
		return err
	}
	token := hex.EncodeToString(random[:])
	var count atomic.Int64
	var loggedFailures atomic.Int64
	slots := make(chan struct{}, *inflight)
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/metrics" {
			snapshot := f.Snapshot()
			snapshot["harness_requests"] = count.Load()
			_ = json.NewEncoder(w).Encode(snapshot)
			return
		}
		if r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		path := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		if len(path) != 2 || (path[0] != "run" && !(path[0] == "fault" && *faults)) {
			http.NotFound(w, r)
			return
		}
		if count.Add(1) > *requests {
			http.Error(w, "run request limit", http.StatusTooManyRequests)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			http.Error(w, "inflight limit", http.StatusTooManyRequests)
			return
		}
		opCtx, cancel := context.WithTimeout(r.Context(), *timeout)
		defer cancel()
		var err error
		if path[0] == "fault" {
			err = f.Fault(opCtx, path[1])
		} else {
			err = f.Execute(opCtx, path[1])
		}
		if err != nil {
			if loggedFailures.Add(1) <= 50 {
				fmt.Fprintf(os.Stderr, "%s/%s: %s\n", path[0], path[1], redact(err.Error()))
			}
			http.Error(w, "operation failed", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	file, err := os.OpenFile(*info, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	err = json.NewEncoder(file).Encode(map[string]string{"address": listener.Addr().String(), "token": token, "run_id": *id})
	closeErr := file.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	select {
	case err := <-done:
		if err != http.ErrServerClosed {
			return err
		}
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		return server.Shutdown(shutdown)
	}
	return nil
}

// startProfiles is available only in the test harness. Files are created
// exclusively in a run-owned directory and contain no request payloads.
func startProfiles(directory string) (func() error, error) {
	if err := os.Mkdir(directory, 0700); err != nil {
		return nil, err
	}
	open := func(name string) (*os.File, error) {
		return os.OpenFile(filepath.Join(directory, name+".pprof"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	}
	cpu, err := open("cpu")
	if err != nil {
		return nil, err
	}
	if err = pprof.StartCPUProfile(cpu); err != nil {
		_ = cpu.Close()
		return nil, err
	}
	oldMutex := runtime.SetMutexProfileFraction(10)
	runtime.SetBlockProfileRate(1_000_000)
	return func() error {
		pprof.StopCPUProfile()
		result := cpu.Close()
		runtime.SetMutexProfileFraction(oldMutex)
		runtime.SetBlockProfileRate(0)
		for _, name := range []string{"heap", "mutex", "block", "goroutine"} {
			file, err := open(name)
			if err != nil {
				result = errors.Join(result, err)
				continue
			}
			err = pprof.Lookup(name).WriteTo(file, 0)
			result = errors.Join(result, err, file.Close())
		}
		return result
	}, nil
}

func redact(message string) string {
	for _, key := range []string{"CORE_LOAD_DATABASE_URL", "CORE_LOAD_MIGRATION_URL", "CORE_LOAD_S3_KEY", "CORE_LOAD_S3_SECRET"} {
		if secret := os.Getenv(key); secret != "" {
			message = strings.ReplaceAll(message, secret, "[redacted]")
			if u, err := url.Parse(secret); err == nil && u.User != nil {
				if password, ok := u.User.Password(); ok && password != "" {
					message = strings.ReplaceAll(message, password, "[redacted]")
				}
			}
		}
	}
	return message
}
