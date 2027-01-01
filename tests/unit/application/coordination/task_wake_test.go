//go:build core_test_sources

package coordinator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	corecoord "github.com/Zubrium/core/v3/domain/coordination"
	"github.com/google/uuid"
)

func TestTaskWakeDoesNotMissCommitBeforeWait(t *testing.T) {
	wake := newTaskWake()
	beforeClaim := wake.subscribe()
	wake.notify()
	if !waitForTask(context.Background(), beforeClaim, time.Second) {
		t.Fatal("local commit was missed")
	}
	select {
	case <-wake.subscribe():
		t.Fatal("new subscription was already signaled")
	default:
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if waitForTask(ctx, wake.subscribe(), time.Hour) {
		t.Fatal("cancelled wait succeeded")
	}
}

func TestWorkflowCommitWakesOnlyItsLocalClass(t *testing.T) {
	store := &serviceStore{}
	config := serviceTestConfig(store)
	config.TaskClasses = append(config.TaskClasses, "other.example")
	config.Admissions = corecoord.UniformAdmission(config.TaskClasses, corecoord.AdmissionPolicy{Freshness: corecoord.FreshnessPolicy{Mode: corecoord.KeepUntilComplete}, Mode: corecoord.AllowQueued, MaxPending: 10000})
	otherPool := config.Pools[0]
	otherPool.ClassID = "other.example"
	config.Pools = append(config.Pools, otherPool)
	service, err := NewService(config)
	if err != nil {
		t.Fatal(err)
	}
	if err = service.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer service.Close(context.Background())
	client, err := service.NewWorkflowClient("engine.example")
	if err != nil || client.wake == nil {
		t.Fatalf("missing local wake: %v", err)
	}
	other, err := service.NewWorkflowClient("other.example")
	if err != nil || other.wake == nil {
		t.Fatalf("missing other wake: %v", err)
	}
	otherWake := other.wake.subscribe()
	previous := client.wake.subscribe()
	req := WorkflowStartRequest{OperationID: "process", ContractVersion: 1, IdempotencyKey: "request", Payload: json.RawMessage(`{}`)}
	if _, err = client.Start(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	select {
	case <-previous:
	default:
		t.Fatal("committed workflow did not wake its pool")
	}
	select {
	case <-otherWake:
		t.Fatal("commit woke a different class")
	default:
	}
	previous = client.wake.subscribe()
	store.mu.Lock()
	store.workflowErr = errors.New("unavailable")
	store.mu.Unlock()
	if _, err = client.Start(context.Background(), req); err == nil {
		t.Fatal("expected store failure")
	}
	select {
	case <-previous:
		t.Fatal("failed commit woke pool")
	default:
	}
}

func TestWorkflowWakeIsolatesAndReleasesObservers(t *testing.T) {
	w := newWorkflowWake()
	first, second := uuid.New(), uuid.New()
	a, releaseA := w.acquire(first)
	b, releaseB := w.acquire(second)
	another, releaseAnother := w.acquire(first)
	firstWake, secondWake := w.current(a), w.current(b)
	if a != another {
		t.Fatal("same workflow must share its notification")
	}
	w.notify(first)
	select {
	case <-firstWake:
	default:
		t.Fatal("target workflow was not signaled")
	}
	select {
	case <-secondWake:
		t.Fatal("unrelated workflow was signaled")
	default:
	}
	releaseA()
	releaseA()
	releaseAnother()
	releaseB()
	if len(w.entries) != 0 {
		t.Fatal("observer entries leaked")
	}
}

func TestCommittedChildrenWakeOnlyTheirLocalClasses(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("commit-fails-%t", fail), func(t *testing.T) {
			owner := uuid.New()
			store := &fakeTaskStore{task: workerTestTask(owner)}
			if fail {
				store.completeErr = errors.New("commit failed")
			}
			handlers := map[string]TestTaskHandler{
				operationHandlerKey("worker.example", "inspect", 1): func(context.Context, Task) (corecoord.TaskOutcome, error) {
					return corecoord.TaskOutcome{Result: json.RawMessage(`{}`), Children: []corecoord.TaskChild{{
						Kind: corecoord.TaskKindOperation, Operation: &corecoord.OperationRef{ClassID: "other.example", ID: "inspect", Version: 1},
						EmissionKey: "child", Payload: json.RawMessage(`{}`), MaxAttempts: 1,
					}}}, nil
				},
				operationHandlerKey("other.example", "inspect", 1): taskHandlerForTest,
			}
			pool, err := NewTaskExecutor(store, workerTestConfig(owner), testExecutorFor(handlers))
			if err != nil {
				t.Fatal(err)
			}
			target, unrelated := newTaskWake(), newTaskWake()
			pool.children = map[string]*taskWake{"other.example": target, "unrelated.example": unrelated}
			targetWake, otherWake := target.subscribe(), unrelated.subscribe()
			pool.execute(context.Background(), workerTestTask(owner))
			select {
			case <-targetWake:
				if fail {
					t.Fatal("failed commit woke child")
				}
			default:
				if !fail {
					t.Fatal("committed child did not wake its class")
				}
			}
			select {
			case <-otherWake:
				t.Fatal("unrelated class woke")
			default:
			}
		})
	}
}

func TestServiceWiresCommittedChildWake(t *testing.T) {
	cfg := serviceTestConfig(&serviceStore{})
	cfg.TaskClasses = []string{"engine.example", "other.example", "unrelated.example"}
	cfg.Admissions = corecoord.UniformAdmission(cfg.TaskClasses, corecoord.AdmissionPolicy{Freshness: corecoord.FreshnessPolicy{Mode: corecoord.KeepUntilComplete}, Mode: corecoord.AllowQueued, MaxPending: 10000})
	cfg.Pools[0].Executor = testExecutorFor(map[string]TestTaskHandler{
		operationHandlerKey("engine.example", "inspect", 1): func(context.Context, Task) (corecoord.TaskOutcome, error) {
			return corecoord.TaskOutcome{Result: json.RawMessage(`{}`), Children: []corecoord.TaskChild{{
				Kind: corecoord.TaskKindOperation, Operation: &corecoord.OperationRef{ClassID: "other.example", ID: "inspect", Version: 1},
				EmissionKey: "child", Payload: json.RawMessage(`{}`), MaxAttempts: 1,
			}}}, nil
		},
		operationHandlerKey("other.example", "inspect", 1): taskHandlerForTest,
	})
	for _, class := range cfg.TaskClasses[1:] {
		pool := cfg.Pools[0]
		pool.ClassID = class
		cfg.Pools = append(cfg.Pools, pool)
	}
	service, err := NewService(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = service.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer service.Close(context.Background())
	target := service.executors[1].wake.subscribe()
	unrelated := service.executors[2].wake.subscribe()
	task := workerTestTask(uuid.New())
	task.Operation.ClassID = "engine.example"
	service.executors[0].execute(context.Background(), task)
	select {
	case <-target:
	default:
		t.Fatal("committed child did not wake target pool")
	}
	select {
	case <-unrelated:
		t.Fatal("unrelated pool woke")
	default:
	}
}
