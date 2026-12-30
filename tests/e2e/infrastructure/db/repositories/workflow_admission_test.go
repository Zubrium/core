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
	required := request("required", coord.AdmissionPolicy{Freshness: coord.FreshnessPolicy{Mode: coord.KeepUntilComplete}, Mode: coord.RequireExecutor, MaxPending: 1})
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
	queued := coord.AdmissionPolicy{Freshness: coord.FreshnessPolicy{Mode: coord.KeepUntilComplete}, Mode: coord.AllowQueued, MaxPending: 1}
	if _, _, err = store.StartWorkflow(ctx, request("full", queued)); !errors.Is(err, coord.ErrLimit) {
		t.Fatalf("queue limit: %v", err)
	}
	scheduled := request("bad-schedule", coord.AdmissionPolicy{Freshness: coord.FreshnessPolicy{Mode: coord.KeepUntilComplete}, Mode: coord.Scheduled, MaxPending: 2})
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
	testWorkflowExpiry(t, pool, owner, epoch)
	testWorkflowLatest(t, pool, owner, epoch)
	testWorkflowDeduplication(t, pool, owner, epoch)
}

func testWorkflowExpiry(t *testing.T, pool sqldb.Pool, owner uuid.UUID, epoch int64) {
	t.Helper()
	ctx := context.Background()
	store := CoordinatorStore{Pool: pool}
	payload := []byte(`{"test":"expiry"}`)
	hash := coord.WorkflowInputHash("operation.test", 1, payload, time.Time{})
	policy := coord.AdmissionPolicy{Mode: coord.AllowQueued, MaxPending: 1, Freshness: coord.FreshnessPolicy{Mode: coord.ExpireAfter, MaxWait: time.Minute}}
	req := coord.WorkflowRequest{Admission: policy, ID: uuid.New(), Owner: owner, OwnerClassID: "worker.expiry", IdempotencyKey: "expiry", InputHash: hash[:], ConfigEpoch: epoch, Retention: time.Hour, Root: coord.TaskRequest{ID: uuid.New(), Kind: coord.TaskKindOperation, Operation: &coord.OperationRef{ClassID: "worker.expiry", ID: "operation.test", Version: 1}, Payload: payload, MaxAttempts: 2}}
	if _, created, err := store.StartWorkflow(ctx, req); err != nil || !created {
		t.Fatalf("expiry start: %v %v", created, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE coordination.workflows SET pending_until=clock_timestamp() WHERE workflow_id=$1`, req.ID); err != nil {
		t.Fatal(err)
	}
	tasks, err := store.Claim(ctx, owner, epoch, []string{"worker.expiry"}, 1, time.Minute, time.Hour)
	if err != nil || len(tasks) != 0 {
		t.Fatalf("expired claim: %v %v", tasks, err)
	}
	state, stateErr := store.GetWorkflowState(ctx, "worker.expiry", owner, epoch, req.ID)
	if stateErr != nil || state != "cancelled" {
		t.Fatalf("state poll: %s %v", state, stateErr)
	}
	if _, stateErr = store.GetWorkflowState(ctx, "worker.other", owner, epoch, req.ID); !errors.Is(stateErr, ErrTaskMissing) {
		t.Fatalf("foreign state poll: %v", stateErr)
	}
	status, err := store.GetWorkflowStatus(ctx, "worker.expiry", owner, epoch, req.ID)
	if err != nil || status.Outcome != "expired" || status.State != "cancelled" {
		t.Fatalf("expired status: %+v %v", status, err)
	}
	// An expired workflow must still be settled when another workflow is ready
	// in the same claim cycle.
	req.ID, req.Root.ID, req.IdempotencyKey = uuid.New(), uuid.New(), "expired-with-work"
	req.Admission.MaxPending = 2
	if _, created, err := store.StartWorkflow(ctx, req); err != nil || !created {
		t.Fatalf("expiring start: %v %v", created, err)
	}
	expiredID := req.ID
	if _, err := pool.Exec(ctx, `UPDATE coordination.workflows SET pending_until=clock_timestamp() WHERE workflow_id=$1`, expiredID); err != nil {
		t.Fatal(err)
	}
	req.ID, req.Root.ID, req.IdempotencyKey = uuid.New(), uuid.New(), "ready-with-expiry"
	if _, created, err := store.StartWorkflow(ctx, req); err != nil || !created {
		t.Fatalf("ready start: %v %v", created, err)
	}
	tasks, err = store.Claim(ctx, owner, epoch, []string{"worker.expiry"}, 2, time.Minute, time.Hour)
	if err != nil || len(tasks) != 1 || tasks[0].ID != req.Root.ID {
		t.Fatalf("mixed claim: %v %v", tasks, err)
	}
	status, err = store.GetWorkflowStatus(ctx, "worker.expiry", owner, epoch, expiredID)
	if err != nil || status.Outcome != "expired" || status.State != "cancelled" {
		t.Fatalf("mixed expiry: %+v %v", status, err)
	}
	// An already claimed task cannot expire while it runs.
	req.ID = uuid.New()
	req.Root.ID = uuid.New()
	req.IdempotencyKey = "running"
	if _, created, err := store.StartWorkflow(ctx, req); err != nil || !created {
		t.Fatalf("running start: %v %v", created, err)
	}
	tasks, err = store.Claim(ctx, owner, epoch, []string{"worker.expiry"}, 1, time.Minute, time.Hour)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("running claim: %v %v", tasks, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE coordination.workflows SET pending_until=clock_timestamp() WHERE workflow_id=$1`, req.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = store.Claim(ctx, owner, epoch, []string{"worker.expiry"}, 1, time.Minute, time.Hour); err != nil {
		t.Fatal(err)
	}
	status, err = store.GetWorkflowStatus(ctx, "worker.expiry", owner, epoch, req.ID)
	if err != nil || status.State != "running" {
		t.Fatalf("running task expired: %+v %v", status, err)
	}
}

func testWorkflowLatest(t *testing.T, pool sqldb.Pool, owner uuid.UUID, epoch int64) {
	t.Helper()
	ctx := context.Background()
	store := CoordinatorStore{Pool: pool}
	payload := []byte(`{"test":"latest"}`)
	makeRequest := func(v int64) coord.WorkflowRequest {
		hash := coord.WorkflowFreshnessHash("operation.test", 1, payload, time.Time{}, "item", v)
		return coord.WorkflowRequest{FreshnessKey: "item", FreshnessVersion: v, Admission: coord.AdmissionPolicy{Mode: coord.AllowQueued, MaxPending: 3, Freshness: coord.FreshnessPolicy{Mode: coord.LatestOnly}}, ID: uuid.New(), Owner: owner, OwnerClassID: "worker.latest", IdempotencyKey: fmt.Sprintf("latest-%d", v), InputHash: hash[:], ConfigEpoch: epoch, Retention: time.Hour, Root: coord.TaskRequest{ID: uuid.New(), Kind: coord.TaskKindOperation, Operation: &coord.OperationRef{ClassID: "worker.latest", ID: "operation.test", Version: 1}, Payload: payload, MaxAttempts: 2}}
	}
	first := makeRequest(1)
	if _, _, err := store.StartWorkflow(ctx, first); err != nil {
		t.Fatal(err)
	}
	second := makeRequest(2)
	if _, _, err := store.StartWorkflow(ctx, second); err != nil {
		t.Fatal(err)
	}
	status, err := store.GetWorkflowStatus(ctx, "worker.latest", owner, epoch, first.ID)
	if err != nil || status.Outcome != "superseded" {
		t.Fatalf("superseded: %+v %v", status, err)
	}
	stale := makeRequest(1)
	stale.IdempotencyKey = "late-old"
	if _, _, err = store.StartWorkflow(ctx, stale); !errors.Is(err, coord.ErrStale) {
		t.Fatalf("old version: %v", err)
	}
	tasks, err := store.Claim(ctx, owner, epoch, []string{"worker.latest"}, 1, time.Minute, time.Hour)
	if err != nil || len(tasks) != 1 || tasks[0].ID != second.Root.ID {
		t.Fatalf("claim latest: %v %v", tasks, err)
	}
	third := makeRequest(3)
	if _, _, err = store.StartWorkflow(ctx, third); err != nil {
		t.Fatal(err)
	}
	status, err = store.GetWorkflowStatus(ctx, "worker.latest", owner, epoch, second.ID)
	if err != nil || status.State != "running" {
		t.Fatalf("running replaced: %+v %v", status, err)
	}
	if _, created, err := store.StartWorkflow(ctx, first); err != nil || created {
		t.Fatalf("old replay: %v %v", created, err)
	}
}

func testWorkflowDeduplication(t *testing.T, pool sqldb.Pool, owner uuid.UUID, epoch int64) {
	t.Helper()
	ctx := context.Background()
	store := CoordinatorStore{Pool: pool}
	makeRequest := func(scope, body string) coord.WorkflowRequest {
		payload := []byte(fmt.Sprintf(`{"value":%q}`, body))
		hash := coord.WorkflowFreshnessHash("operation.test", 1, payload, time.Time{}, scope, 0)
		return coord.WorkflowRequest{FreshnessKey: scope, Admission: coord.AdmissionPolicy{Mode: coord.AllowQueued, MaxPending: 10, Freshness: coord.FreshnessPolicy{Mode: coord.Deduplicate}}, ID: uuid.New(), Owner: owner, OwnerClassID: "worker.dedup", IdempotencyKey: coord.DeduplicatedRequestKey(hash), InputHash: hash[:], ConfigEpoch: epoch, Retention: time.Hour, Root: coord.TaskRequest{ID: uuid.New(), Kind: coord.TaskKindOperation, Operation: &coord.OperationRef{ClassID: "worker.dedup", ID: "operation.test", Version: 1}, Payload: payload, MaxAttempts: 2}}
	}
	first := makeRequest("scope-a", "same")
	if _, created, err := store.StartWorkflow(ctx, first); err != nil || !created {
		t.Fatalf("dedup start: %v %v", created, err)
	}
	var wg sync.WaitGroup
	results := make(chan error, 8)
	for i := 0; i < 8; i++ {
		req := makeRequest("scope-a", "same")
		wg.Add(1)
		go func() {
			defer wg.Done()
			w, created, err := store.StartWorkflow(ctx, req)
			if err == nil && (created || w.ID != first.ID) {
				err = fmt.Errorf("different deduplicated workflow")
			}
			results <- err
		}()
	}
	wg.Wait()
	close(results)
	for err := range results {
		if err != nil && !errors.Is(err, coord.ErrStoreBusy) {
			t.Fatal(err)
		}
	}
	for _, req := range []coord.WorkflowRequest{makeRequest("scope-b", "same"), makeRequest("scope-a", "different")} {
		if _, created, err := store.StartWorkflow(ctx, req); err != nil || !created {
			t.Fatalf("distinct input: %v %v", created, err)
		}
	}
	invalid := makeRequest("scope-a", "same")
	invalid.IdempotencyKey = "caller-key"
	if _, _, err := store.StartWorkflow(ctx, invalid); err == nil {
		t.Fatal("noncanonical dedup key accepted")
	}
}
