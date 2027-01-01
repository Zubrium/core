//go:build core_test_sources

package handlers

import (
	"context"
	admissioncoord "github.com/Zubrium/core/v3/domain/coordination"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	appcoord "github.com/Zubrium/core/v3/application/coordination"
	"github.com/Zubrium/core/v3/domain/coordination"
	"github.com/Zubrium/core/v3/presentation/lib/config"
)

func TestGatewayQueuesUntilFullProfileStarts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	objects := filepath.Join(dir, "objects")
	if err := os.Mkdir(objects, 0700); err != nil {
		t.Fatal(err)
	}
	cfg := localStorageRuntimeConfig(filepath.Join(dir, "core.db"), config.ObjectStoreConfig{Type: "fs", Directory: objects})
	cfg.ExecutionProfile = config.Gateway
	var calls atomic.Int64
	executor := appcoord.OperationExecutorFunc(func(context.Context, appcoord.Task) (coordination.TaskOutcome, error) {
		calls.Add(1)
		return coordination.TaskOutcome{Result: []byte(`{"ok":true}`)}, nil
	})
	cc := config.CoordinatorRuntimeConfig{Fingerprint: strings.Repeat("d", 64), InstanceLease: 9 * time.Second, HeartbeatInterval: time.Second, RetryBase: 20 * time.Millisecond, RetryMaximum: time.Second, MaxAttempts: 3, MaxWorkflowTasks: 10, MaxChildrenPerTask: 2, WorkflowRetention: time.Hour, ShutdownTimeout: 5 * time.Second, TaskClasses: []string{"engine.work"}, Admissions: admissioncoord.UniformAdmission([]string{"engine.work"}, admissioncoord.AdmissionPolicy{Freshness: admissioncoord.FreshnessPolicy{Mode: admissioncoord.KeepUntilComplete}, Mode: admissioncoord.AllowQueued, MaxPending: 10000}), CoreAdmission: admissioncoord.AdmissionPolicy{Freshness: admissioncoord.FreshnessPolicy{Mode: admissioncoord.KeepUntilComplete}, Mode: admissioncoord.AllowQueued, MaxPending: 10000}, Pools: []appcoord.TaskPoolConfig{{ClassID: "engine.work", Enabled: true, Concurrency: 1, LeaseDuration: 6 * time.Second, TaskTimeout: 3 * time.Second, PollInterval: 20 * time.Millisecond, Executor: executor}}}
	start := func(profile config.ExecutionProfile) *Runtime {
		t.Helper()
		cfg.ExecutionProfile = profile
		r, _, err := startTestRuntime(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err = r.Registry().Register("coordinator"); err != nil {
			t.Fatal(err)
		}
		if err = r.startCoordinator(ctx, cc); err != nil {
			t.Fatal(err)
		}
		if err = r.activateCoordinator(ctx); err != nil {
			t.Fatal(err)
		}
		return r
	}
	gateway := start(config.Gateway)
	client, err := gateway.newWorkflowClient("engine.work")
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := client.Start(ctx, WorkflowStartRequest{OperationID: "test.run", ContractVersion: 1, IdempotencyKey: "profile-test", Payload: []byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if calls.Load() != 0 {
		t.Fatal("gateway executed work")
	}
	if err = gateway.Close(); err != nil {
		t.Fatal(err)
	}
	full := start(config.Full)
	defer full.Close()
	client, err = full.newWorkflowClient("engine.work")
	if err != nil {
		t.Fatal(err)
	}
	for {
		status, err := client.Status(ctx, receipt.WorkflowID)
		if err != nil {
			t.Fatal(err)
		}
		if status.State == "succeeded" {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("executions=%d", calls.Load())
	}
}
