//go:build core_test_sources

package coordinator

import (
	"context"
	"encoding/json"
	"errors"
	admissioncoord "github.com/Zubrium/core/v3/domain/coordination"
	"github.com/google/uuid"
	"testing"
	"time"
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
	config.Admissions = admissioncoord.UniformAdmission(config.TaskClasses, admissioncoord.AdmissionPolicy{Freshness: admissioncoord.FreshnessPolicy{Mode: admissioncoord.KeepUntilComplete}, Mode: admissioncoord.AllowQueued, MaxPending: 10000})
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
