//go:build core_test_sources

package repositories

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	coord "github.com/Zubrium/core/v3/domain/coordination"
	sqldb "github.com/Zubrium/core/v3/infrastructure/db"
	maria "github.com/Zubrium/core/v3/infrastructure/db/adapters/mariadb"
	sqlite "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
	"github.com/google/uuid"
)

func TestSQLiteWorkflowAdmission(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	db, err := sqlite.OpenSQLite(ctx, sqlite.SQLiteConfig{Path: filepath.Join(dir, "admission.db"), MaxConnections: 4, BusyTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	testWorkflowAdmission(t, db.RelationalPool())
}

func TestPostgresWorkflowAdmission(t *testing.T) {
	pool := openDisposablePool(t, "TEST_COORDINATOR_ADMISSION_DATABASE_URL")
	if err := migrateForTest(t, context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	testWorkflowAdmission(t, pool)
}

func TestMariaWorkflowAdmission(t *testing.T) {
	raw := os.Getenv("TEST_COORDINATOR_ADMISSION_MARIA_URL")
	if raw == "" {
		t.Skip("requires disposable MariaDB")
	}
	u, err := url.Parse(raw)
	if err != nil || !strings.HasPrefix(strings.TrimPrefix(u.Path, "/"), "zubrium_core_qa_") {
		t.Fatal("refusing non-disposable MariaDB")
	}
	db, err := maria.OpenMariaDB(context.Background(), maria.MariaDBConfig{URL: raw, MaxConnections: 8, ConnectTimeout: 5 * time.Second, MaxLifetime: time.Minute, MaxIdleTime: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = maria.MigrateMariaDB(context.Background(), db, raw, testAtlasBinary(), 30*time.Second); err != nil {
		t.Fatal(err)
	}
	testWorkflowAdmission(t, db)
}

func testWorkflowAdmission(t *testing.T, pool sqldb.Pool) {
	t.Helper()
	ctx := context.Background()
	owner := uuid.New()
	epoch, err := RegisterCoordinatorInstance(ctx, pool, owner, fmt.Sprintf("%064x", 42), time.Minute, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	store := CoordinatorStore{Pool: pool}
	request := func(key string, policy coord.AdmissionPolicy) coord.WorkflowRequest {
		payload := []byte(`{"test":true}`)
		hash := coord.WorkflowInputHash("operation.test", 1, payload, time.Time{})
		return coord.WorkflowRequest{Admission: policy, ID: uuid.New(), Owner: owner, OwnerClassID: "worker.test", IdempotencyKey: key, InputHash: hash[:], ConfigEpoch: epoch, Retention: time.Hour, Root: coord.TaskRequest{ID: uuid.New(), Kind: coord.TaskKindOperation, Operation: &coord.OperationRef{ClassID: "worker.test", ID: "operation.test", Version: 1}, Payload: payload, MaxAttempts: 2}}
	}
	required := request("required", coord.AdmissionPolicy{Mode: coord.RequireExecutor, MaxPending: 1})
	if _, _, err = store.StartWorkflow(ctx, required); !errors.Is(err, coord.ErrExecutorUnavailable) {
		t.Fatalf("missing executor: %v", err)
	}
	if err = store.SetInstanceExecutors(ctx, owner, epoch, []string{"worker.test"}); err != nil {
		t.Fatal(err)
	}
	if _, created, err := store.StartWorkflow(ctx, required); err != nil || !created {
		t.Fatalf("start created=%v err=%v", created, err)
	}
	if err = store.SetInstanceExecutors(ctx, owner, epoch, nil); err != nil {
		t.Fatal(err)
	}
	if _, created, err := store.StartWorkflow(ctx, required); err != nil || created {
		t.Fatalf("replay created=%v err=%v", created, err)
	}
	if _, _, err = store.StartWorkflow(ctx, request("missing", required.Admission)); !errors.Is(err, coord.ErrExecutorUnavailable) {
		t.Fatalf("missing executor: %v", err)
	}
	queued := coord.AdmissionPolicy{Mode: coord.AllowQueued, MaxPending: 1}
	if _, _, err = store.StartWorkflow(ctx, request("full", queued)); !errors.Is(err, coord.ErrLimit) {
		t.Fatalf("queue limit: %v", err)
	}
	scheduled := request("bad-schedule", coord.AdmissionPolicy{Mode: coord.Scheduled, MaxPending: 2})
	if _, _, err = store.StartWorkflow(ctx, scheduled); err == nil {
		t.Fatal("missing schedule accepted")
	}
	// Distinct concurrent requests must not exceed the same class limit.
	queued.MaxPending = 2
	var wg sync.WaitGroup
	results := make(chan error, 8)
	for i := 0; i < 8; i++ {
		req := request(fmt.Sprintf("concurrent-%d", i), queued)
		wg.Add(1)
		go func() { defer wg.Done(); _, _, e := store.StartWorkflow(ctx, req); results <- e }()
	}
	wg.Wait()
	close(results)
	successes := 0
	for e := range results {
		if e == nil {
			successes++
		} else if !errors.Is(e, coord.ErrLimit) && !errors.Is(e, coord.ErrStoreBusy) {
			t.Fatalf("concurrent admission: %v", e)
		}
	}
	if successes != 1 {
		t.Fatalf("accepted %d concurrent requests, want 1", successes)
	}
}
