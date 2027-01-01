//go:build core_test_sources

package handlers

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	admissioncoord "github.com/Zubrium/core/v3/domain/coordination"
	corefiles "github.com/Zubrium/core/v3/domain/files"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/resource"
	corecoord "github.com/Zubrium/core/v3/domain/coordination"
	"github.com/Zubrium/core/v3/infrastructure/db"
	hostconfig "github.com/Zubrium/core/v3/presentation/lib/config"
	"github.com/google/uuid"
)

// Synthetic bytes and a private temporary SQLite+FS store exercise concurrent
// file writes while Coordinator pools poll, then verify idempotency on restart.
func TestSQLiteFilesystemConcurrentUploadsAndWorkflowRestart(t *testing.T) {
	root := t.TempDir()
	dbDir, objectDir := filepath.Join(root, "database"), filepath.Join(root, "objects")
	for _, dir := range []string{dbDir, objectDir} {
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	config := localStorageRuntimeConfig(filepath.Join(dbDir, "core.db"), hostconfig.ObjectStoreConfig{Type: "fs", Directory: objectDir})
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	runtime, secret, err := startTestRuntime(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	defer func() {
		if !closed {
			if err := runtime.Close(); err != nil {
				t.Error(err)
			}
		}
	}()
	session, err := runtime.authenticate(ctx, secret)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"coordinator", "worker.test"} {
		if err := runtime.Registry().Register(name); err != nil {
			t.Fatal(err)
		}
	}
	if err := runtime.startCoordinator(ctx, hostconfig.CoordinatorRuntimeConfig{Fingerprint: strings.Repeat("d", 64), InstanceLease: 15 * time.Second, HeartbeatInterval: 250 * time.Millisecond,
		RetryBase: 20 * time.Millisecond, RetryMaximum: time.Second, MaxAttempts: 3, MaxWorkflowTasks: 10, MaxChildrenPerTask: 2, WorkflowRetention: time.Hour, ShutdownTimeout: 5 * time.Second,
		TaskClasses: []string{"worker.test"}, Admissions: admissioncoord.UniformAdmission([]string{"worker.test"}, admissioncoord.AdmissionPolicy{Freshness: admissioncoord.FreshnessPolicy{Mode: admissioncoord.KeepUntilComplete}, Mode: admissioncoord.AllowQueued, MaxPending: 10000}), CoreAdmission: admissioncoord.AdmissionPolicy{Freshness: admissioncoord.FreshnessPolicy{Mode: admissioncoord.KeepUntilComplete}, Mode: admissioncoord.AllowQueued, MaxPending: 10000}, Pools: []TaskPoolConfig{{ClassID: "worker.test", Enabled: true, Concurrency: 3, LeaseDuration: 9 * time.Second, TaskTimeout: 15 * time.Second, PollInterval: 20 * time.Millisecond,
			Executor: OperationExecutorFunc(func(context.Context, Task) (TaskOutcome, error) {
				return TaskOutcome{Result: []byte(`{"ok":true}`)}, nil
			})}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := runtime.activateCoordinator(ctx); err != nil {
		t.Fatal(err)
	}
	client, err := runtime.newWorkflowClient("worker.test")
	if err != nil {
		t.Fatal(err)
	}
	type upload struct{ key, body, hash, id string }
	uploads := make([]upload, 6)
	for i := range uploads {
		uploads[i].key = uuid.NewString()
		uploads[i].body = strings.Repeat(fmt.Sprintf("video-%d-", i), 8192)
		sum := sha256.Sum256([]byte(uploads[i].body))
		uploads[i].hash = hex.EncodeToString(sum[:])
	}
	errs := make(chan error, len(uploads)+6)
	var wg sync.WaitGroup
	for i := range uploads {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			u := &uploads[i]
			id, err := retryTestStorageBusy(ctx, func() (string, error) {
				return runtime.createFileVerified(ctx, corefiles.Critical, session, u.key, []string{"content"}, nil, "video/mp4", int64(len(u.body)), u.hash, strings.NewReader(u.body))
			})
			if err != nil {
				errs <- fmt.Errorf("synthetic upload %d: %w", i, err)
				return
			}
			u.id = id
		}(i)
	}
	receipts := make([]WorkflowReceipt, 6)
	for i := range receipts {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			receipt, err := retryTestStorageBusy(ctx, func() (WorkflowReceipt, error) {
				return client.Start(ctx, WorkflowStartRequest{OperationID: "run", ContractVersion: 1, IdempotencyKey: fmt.Sprintf("upload-workflow-%d", i), Payload: []byte(`{}`)})
			})
			if err != nil {
				errs <- fmt.Errorf("workflow %d: %w", i, err)
				return
			}
			receipts[i] = receipt
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if t.Failed() {
		return
	}
	for _, receipt := range receipts {
		for {
			workflow, err := client.Get(ctx, receipt.WorkflowID)
			if err != nil {
				t.Fatal(err)
			}
			if workflow.State == "succeeded" {
				break
			}
			if workflow.State == "failed" || workflow.State == "canceled" {
				t.Fatalf("workflow %s reached terminal state %s", receipt.WorkflowID, workflow.State)
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	select {
	case failure := <-runtime.coordinatorErrors():
		t.Fatalf("Coordinator failed during concurrent uploads: %v", failure)
	default:
	}
	if err := runtime.Close(); err != nil {
		t.Fatal(err)
	}
	closed = true
	config.BootstrapSecret = secret
	restarted, _, err := startTestRuntime(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	session, err = restarted.authenticate(ctx, secret)
	if err != nil {
		t.Fatal(err)
	}
	for i, u := range uploads {
		id, err := restarted.createFileVerified(ctx, corefiles.Critical, session, u.key, []string{"content"}, nil, "video/mp4", int64(len(u.body)), u.hash, strings.NewReader(u.body))
		if err != nil || id != u.id {
			t.Fatalf("upload %d retry id=%s original=%s err=%v", i, id, u.id, err)
		}
		reader, _, err := restarted.readFile(ctx, session, id)
		if err != nil {
			t.Fatal(err)
		}
		content, err := io.ReadAll(reader)
		closeErr := reader.Close()
		if err != nil || closeErr != nil || string(content) != u.body {
			t.Fatalf("upload %d changed after restart: read=%v close=%v", i, err, closeErr)
		}
	}
}

// Requests retain their idempotency key and use a fresh body on each attempt.
// SQLite contention and admission rejection are safe to retry for these
// idempotent requests, within the test deadline.
func retryTestStorageBusy[T any](ctx context.Context, call func() (T, error)) (T, error) {
	for {
		value, err := call()
		if !errors.Is(err, db.ErrBusy) && !errors.Is(err, corecoord.ErrStoreBusy) && !errors.Is(err, resource.ErrOverloaded) {
			return value, err
		}
		select {
		case <-ctx.Done():
			return value, ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}
