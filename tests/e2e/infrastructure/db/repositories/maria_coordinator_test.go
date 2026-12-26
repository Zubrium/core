//go:build core_test_sources

package repositories

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	mariaadapter "github.com/Zubrium/core/v2/infrastructure/db/adapters/mariadb"
)

func TestDisposableMariaCoordinatorPrototype(t *testing.T) {
	raw := os.Getenv("TEST_MARIA_COORDINATOR_URL")
	if raw == "" {
		t.Skip("TEST_MARIA_COORDINATOR_URL is not configured")
	}
	cfg, err := mariaadapter.MariaURLConfig(raw)
	if err != nil || !strings.HasPrefix(cfg.DBName, "zubrium_core_qa_") {
		t.Fatal("refusing non-disposable MariaDB")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	d, err := mariaadapter.OpenMariaDB(ctx, mariaadapter.MariaDBConfig{URL: raw, MaxConnections: 8, ConnectTimeout: 5 * time.Second, MaxLifetime: time.Minute, MaxIdleTime: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	var count int
	if err := d.QueryRow(ctx, "SELECT count(*) FROM coordination.runtime").Scan(&count); err != nil || count != 0 {
		t.Fatalf("requires a fresh Atlas-managed disposable database: count=%d err=%v", count, err)
	}
	owner, epoch := registerWorkflowTestInstance(t, ctx, d)
	request := workflowTestRequest(owner, epoch, "engine.example", "process", `{"input":"one"}`)
	workflow, created, err := StartCoordinatorWorkflow(ctx, d, request)
	if err != nil || !created {
		t.Fatalf("start: created=%v err=%v", created, err)
	}
	again, created, err := StartCoordinatorWorkflow(ctx, d, request)
	if err != nil || created || again.ID != workflow.ID {
		t.Fatalf("idempotency: created=%v err=%v", created, err)
	}
	type claim struct {
		tasks []Task
		err   error
	}
	results := make(chan claim, 2)
	start := make(chan struct{})
	for i := 0; i < 2; i++ {
		go func() {
			<-start
			tasks, err := ClaimTasks(ctx, d, owner, epoch, []string{"engine.example"}, 1, time.Minute, time.Hour)
			results <- claim{tasks, err}
		}()
	}
	close(start)
	a, b := <-results, <-results
	if a.err != nil || b.err != nil || len(a.tasks)+len(b.tasks) != 1 {
		t.Fatalf("claim race: %d/%d errors %v/%v", len(a.tasks), len(b.tasks), a.err, b.err)
	}
	tasks := append(a.tasks, b.tasks...)
	task := tasks[0]
	if err := CompleteCoordinatorTask(ctx, d, task.ID, owner, epoch, task.FencingToken+1, 10, 4, time.Hour, TaskOutcome{Result: json.RawMessage(`{}`)}); !errors.Is(err, ErrTaskNotOwned) {
		t.Fatalf("stale owner: %v", err)
	}
	if err := CompleteCoordinatorTask(ctx, d, task.ID, owner, epoch, task.FencingToken, 10, 4, time.Hour, TaskOutcome{Result: json.RawMessage(`{"ok":true}`)}); err != nil {
		t.Fatalf("complete: %v", err)
	}
	got, err := GetCoordinatorWorkflow(ctx, d, "engine.example", owner, epoch, workflow.ID)
	if err != nil || got.State != "succeeded" {
		t.Fatalf("result: state=%s err=%v", got.State, err)
	}
}
