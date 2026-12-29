//go:build core_test_sources

package handlers

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	admissioncoord "github.com/Zubrium/core/v3/domain/coordination"
	corefiles "github.com/Zubrium/core/v3/domain/files"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/domain/coordination"
	"github.com/Zubrium/core/v3/infrastructure/db"
	"github.com/Zubrium/core/v3/infrastructure/db/repositories"
	"github.com/google/uuid"
)

// Fail only the selected transaction on the acquired upload connection. The
// underlying database and object store remain real, including reservations,
// advisory locks and the subsequent recovery operations.
var errInjectedDatabaseUnavailable = errors.New("injected database unavailable")

type interruptedBody struct{}

func (interruptedBody) Read([]byte) (int, error) {
	return 0, io.ErrUnexpectedEOF
}

type failingUploadPool struct {
	db.Pool
	failAt int32
}

func (p failingUploadPool) Acquire(ctx context.Context) (db.Conn, error) {
	conn, err := p.Pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	return &failingUploadConn{Conn: conn, failAt: p.failAt}, nil
}

type failingUploadConn struct {
	db.Conn
	failAt int32
	begins atomic.Int32
}

func (c *failingUploadConn) Begin(ctx context.Context) (db.Tx, error) {
	if c.begins.Add(1) == c.failAt {
		return nil, errInjectedDatabaseUnavailable
	}
	return c.Conn.Begin(ctx)
}

func exerciseInterruptedPersistence(t *testing.T, ctx context.Context, rt *Runtime, session Session) {
	t.Helper()
	actor, err := rt.actor(ctx, session)
	if err != nil {
		t.Fatal(err)
	}
	body := "disposable interrupted persistence"
	digest := sha256.Sum256([]byte(body))
	checksum := hex.EncodeToString(digest[:])

	t.Run("COM-03", func(t *testing.T) {
		streamID := uuid.NewString()
		err := rt.putStagedObject(ctx, session, streamID, []string{"content"}, int64(len(body)), checksum,
			io.MultiReader(strings.NewReader(body[:5]), interruptedBody{}))
		if err == nil {
			t.Fatal("interrupted stream was accepted")
		}
		if stream, _, _, err := rt.readStagedObject(ctx, session, streamID); err == nil {
			_ = stream.Close()
			t.Fatal("partial staging became readable")
		}
		if err := repositories.RecoverPending(ctx, rt.database, rt.objects, time.Now().Add(time.Second), 100); err != nil {
			t.Fatalf("recover interrupted stream: %v", err)
		}
		if err := rt.putStagedObject(ctx, session, streamID, []string{"content"}, int64(len(body)), checksum, strings.NewReader(body)); err != nil {
			t.Fatalf("retry interrupted stream: %v", err)
		}
		if err := rt.deleteStagedObject(ctx, session, streamID); err != nil {
			t.Fatal(err)
		}
		id := uuid.NewString()
		// The second transaction publishes the staged object.
		err = repositories.PutStagedObject(ctx, failingUploadPool{rt.database, 2}, rt.objects, actor,
			id, []string{"content"}, 1024, int64(len(body)), checksum, strings.NewReader(body))
		if !errors.Is(err, errInjectedDatabaseUnavailable) {
			t.Fatalf("expected interrupted staging, got %v", err)
		}
		if stream, _, _, err := rt.readStagedObject(ctx, session, id); err == nil {
			_ = stream.Close()
			t.Fatal("interrupted staging became readable")
		}
		if err := repositories.RecoverPending(ctx, rt.database, rt.objects, time.Now().Add(time.Second), 100); err != nil {
			t.Fatalf("recover abandoned staging: %v", err)
		}
		if err := rt.putStagedObject(ctx, session, id, []string{"content"}, int64(len(body)), checksum, strings.NewReader(body)); err != nil {
			t.Fatalf("retry staging: %v", err)
		}
		stream, size, hash, err := rt.readStagedObject(ctx, session, id)
		if err != nil {
			t.Fatal(err)
		}
		_ = stream.Close()
		if size != int64(len(body)) || hash != checksum {
			t.Fatal("recovered staging metadata differs")
		}
		if err := rt.deleteStagedObject(ctx, session, id); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("COM-05", func(t *testing.T) {
		request := uuid.NewString()
		_, err := repositories.UploadNew(ctx, failingUploadPool{rt.database, 3}, rt.objects, actor, corefiles.Critical, request,
			[]string{"content"}, map[string]string{}, 1024, "text/plain", int64(len(body)), checksum, strings.NewReader(body))
		if !errors.Is(err, errInjectedDatabaseUnavailable) {
			t.Fatalf("expected commit outage, got %v", err)
		}
		pending, err := repositories.FindUploadRequest(ctx, rt.database, actor.ID, request)
		if err != nil || pending.State != "pending" || pending.FileID == "" {
			t.Fatalf("pending reservation: %+v %v", pending, err)
		}
		if stream, _, err := rt.readFile(ctx, session, pending.FileID); err == nil {
			_ = stream.Close()
			t.Fatal("uncommitted file became readable")
		}
		id, err := rt.createFileVerified(ctx, corefiles.Critical, session, request, []string{"content"}, map[string]string{}, "text/plain",
			int64(len(body)), checksum, strings.NewReader(body))
		if err != nil {
			t.Fatalf("retry interrupted upload: %v", err)
		}
		replay, err := rt.createFileVerified(ctx, corefiles.Critical, session, request, []string{"content"}, map[string]string{}, "text/plain",
			int64(len(body)), checksum, strings.NewReader(body))
		if err != nil || replay != id {
			t.Fatalf("replay: %s %v", replay, err)
		}
	})
}

type pendingMatrixWorkflow struct {
	workflowID uuid.UUID
	task       repositories.Task
	owner      uuid.UUID
	epoch      int64
}

func startPendingMatrixWorkflow(t *testing.T, ctx context.Context, pool db.Pool) pendingMatrixWorkflow {
	t.Helper()
	owner := uuid.New()
	epoch, err := repositories.RegisterCoordinatorInstance(ctx, pool, owner, strings.Repeat("e", 64), time.Second, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	id, taskID := uuid.New(), uuid.New()
	payload := json.RawMessage(`{"input":"restart"}`)
	hash := sha256.Sum256([]byte("process\x001\x00" + string(payload)))
	request := coordination.WorkflowRequest{Admission: admissioncoord.AdmissionPolicy{Freshness: admissioncoord.FreshnessPolicy{Mode: admissioncoord.KeepUntilComplete}, Mode: admissioncoord.AllowQueued, MaxPending: 10000},
		ID: id, Owner: owner, OwnerClassID: "engine.matrix", IdempotencyKey: uuid.NewString(),
		InputHash: hash[:], ConfigEpoch: epoch, Retention: time.Hour,
		Root: coordination.TaskRequest{ID: taskID, WorkflowID: id, Kind: coordination.TaskKindOperation,
			Operation: &coordination.OperationRef{ClassID: "engine.matrix", ID: "process", Version: 1},
			Payload:   payload, MaxAttempts: 3},
	}
	workflow, created, err := repositories.StartCoordinatorWorkflow(ctx, pool, request)
	if err != nil || !created {
		t.Fatalf("start workflow: %v", err)
	}
	tasks, err := repositories.ClaimTasks(ctx, pool, owner, epoch, []string{"engine.matrix"}, 1, time.Second, time.Hour)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("claim workflow: %v %v", tasks, err)
	}
	return pendingMatrixWorkflow{workflow.ID, tasks[0], owner, epoch}
}

func resumePendingMatrixWorkflow(t *testing.T, ctx context.Context, pool db.Pool, previous pendingMatrixWorkflow) {
	t.Helper()
	owner := uuid.New()
	epoch, err := repositories.RegisterCoordinatorInstance(ctx, pool, owner, strings.Repeat("e", 64), time.Minute, time.Hour)
	if err != nil || epoch != previous.epoch {
		t.Fatalf("register restarted instance: epoch=%d err=%v", epoch, err)
	}
	defer func() { _ = repositories.ReleaseCoordinatorInstance(ctx, pool, owner, epoch) }()
	var tasks []repositories.Task
	for len(tasks) == 0 {
		tasks, err = repositories.ClaimTasks(ctx, pool, owner, epoch, []string{"engine.matrix"}, 1, time.Minute, time.Hour)
		if err != nil {
			t.Fatalf("claim after restart: %v", err)
		}
		if len(tasks) == 0 {
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
	task := tasks[0]
	if task.ID != previous.task.ID || task.FencingToken <= previous.task.FencingToken || task.Attempts != previous.task.Attempts+1 {
		t.Fatal("restarted task was not fenced and retried")
	}
	if err := repositories.CompleteCoordinatorTask(ctx, pool, task.ID, previous.owner, previous.epoch,
		previous.task.FencingToken, 10, 2, time.Hour, coordination.TaskOutcome{Result: json.RawMessage(`{"ok":true}`)}); err == nil {
		t.Fatal("stale owner completed the task")
	}
	if err := repositories.CompleteCoordinatorTask(ctx, pool, task.ID, owner, epoch, task.FencingToken,
		10, 2, time.Hour, coordination.TaskOutcome{Result: json.RawMessage(`{"ok":true}`)}); err != nil {
		t.Fatalf("complete recovered task: %v", err)
	}
	result, err := repositories.GetCoordinatorWorkflow(ctx, pool, "engine.matrix", owner, epoch, previous.workflowID)
	if err != nil || result.State != "succeeded" || string(result.Result) == "" {
		t.Fatalf("recovered workflow: %+v %v", result, err)
	}
}
