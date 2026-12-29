//go:build core_test_sources

package transfer

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"github.com/Zubrium/core/v3/domain/files"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/domain/storage"
)

func newLegacyDestination(t *testing.T) OfflineEndpoint {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	e := OfflineEndpoint{Type: "sqlite", Path: filepath.Join(dir, "destination.db")}
	if err := InitializeOfflineDestination(context.Background(), e, "", time.Minute, time.Second, true); err != nil {
		t.Fatal(err)
	}
	return e
}

func TestLegacyUpgradeSQLite(t *testing.T) {
	path := legacyFixture(t)
	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	body := []byte("legacy object payload")
	hash := sha256.Sum256(body)
	id := "10000000-0000-4000-8000-000000000001"
	key := "10000000-0000-4000-8000-000000000002"
	if _, err = raw.Exec("INSERT INTO files_objects(id,object_key,metadata,content_type,size_bytes,sha256,revision,state,updated_at) VALUES(?,?,'{}','text/plain',?,?,1,'ready',core_now())", id, key, len(body), hash[:]); err != nil {
		t.Fatal(err)
	}
	if err = raw.Close(); err != nil {
		t.Fatal(err)
	}
	dst := newLegacyDestination(t)
	src := OfflineEndpoint{Type: "sqlite", Path: path}
	calls := 0
	prepare := func(_ context.Context, m storage.ObjectMetadata) (storage.BlockManifest, error) {
		calls++
		if m.Key != key || m.Size != int64(len(body)) || string(m.SHA256) != string(hash[:]) {
			return storage.BlockManifest{}, errors.New("bad metadata")
		}
		h, e := storage.NewBlockHasher(4, 100)
		if e != nil {
			return storage.BlockManifest{}, e
		}
		_, e = h.Write(body)
		if e != nil {
			return storage.BlockManifest{}, e
		}
		return h.Finish()
	}
	if _, err = UpgradeLegacyDatabase(context.Background(), src, dst, []string{"primary"}, files.Critical, prepare, true, true, nil); err != nil {
		t.Fatal(err)
	}
	plan, err := UpgradeLegacyDatabase(context.Background(), src, dst, []string{"primary", "secondary"}, files.Critical, prepare, false, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	if calls != 2 || len(plan.Tables) != len(legacyTables) {
		t.Fatalf("calls=%d tables=%d", calls, len(plan.Tables))
	}
	out, err := sql.Open("sqlite", dst.Path)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	var blocks, confirmed, marker int
	if err = out.QueryRow("SELECT length(hashes) FROM files_block_manifests WHERE object_id=?", id).Scan(&blocks); err != nil {
		t.Fatal(err)
	}
	if err = out.QueryRow("SELECT confirmed FROM files_replica_targets WHERE object_id=? AND target_id='primary'", id).Scan(&confirmed); err != nil {
		t.Fatal(err)
	}
	if err = out.QueryRow("SELECT count(*) FROM coordination_transfer_state").Scan(&marker); err != nil {
		t.Fatal(err)
	}
	if blocks != 6*32 || confirmed != 1 || marker != 0 {
		t.Fatalf("blocks=%d confirmed=%d marker=%d", blocks, confirmed, marker)
	}
	var replicas int
	if err = out.QueryRow("SELECT count(*) FROM files_replica_targets WHERE object_id=? AND confirmed=1", id).Scan(&replicas); err != nil || replicas != 2 {
		t.Fatalf("replicas=%d error=%v", replicas, err)
	}
	if _, err = UpgradeLegacyDatabase(context.Background(), src, dst, []string{"primary"}, files.Critical, prepare, false, true, nil); err == nil {
		t.Fatal("occupied destination accepted")
	}
}

func TestLegacyUpgradeFailureQuarantinesDestination(t *testing.T) {
	src := OfflineEndpoint{Type: "sqlite", Path: legacyFixture(t)}
	raw, err := sql.Open("sqlite", src.Path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = raw.Exec("INSERT INTO files_objects(id,object_key,metadata,content_type,size_bytes,sha256,revision,state,updated_at) VALUES('10000000-0000-4000-8000-000000000001','10000000-0000-4000-8000-000000000002','{}','text/plain',1,?,1,'ready',core_now())", make([]byte, 32)); err != nil {
		t.Fatal(err)
	}
	raw.Close()
	dst := newLegacyDestination(t)
	_, err = UpgradeLegacyDatabase(context.Background(), src, dst, []string{"primary"}, files.Critical, func(context.Context, storage.ObjectMetadata) (storage.BlockManifest, error) {
		return storage.BlockManifest{}, errors.New("corrupt")
	}, false, true, nil)
	if err == nil {
		t.Fatal("corrupt object accepted")
	}
	out, err := sql.Open("sqlite", dst.Path)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	var markers, objects int
	if err = out.QueryRow("SELECT count(*) FROM coordination_transfer_state").Scan(&markers); err != nil {
		t.Fatal(err)
	}
	if err = out.QueryRow("SELECT count(*) FROM files_objects").Scan(&objects); err != nil {
		t.Fatal(err)
	}
	if markers != 1 || objects != 0 {
		t.Fatalf("markers=%d objects=%d", markers, objects)
	}
}

func TestLegacyWorkflowAdoptionRequiresExactContracts(t *testing.T) {
	ctx := context.Background()
	src := OfflineEndpoint{Type: "sqlite", Path: legacyFixture(t)}
	raw, err := sql.Open("sqlite", src.Path)
	if err != nil {
		t.Fatal(err)
	}
	wf := "10000000-0000-4000-8000-000000000001"
	task := "10000000-0000-4000-8000-000000000002"
	owner := "10000000-0000-4000-8000-000000000003"
	for _, statement := range []struct {
		q    string
		args []any
	}{
		{"INSERT INTO coordination_runtime(singleton,fingerprint,epoch) VALUES(1,?,1)", []any{strings.Repeat("a", 64)}},
		{"INSERT INTO coordination_workflows(workflow_id,root_task_id,owner_class_id,idempotency_key,input_hash,config_epoch,state,created_at,updated_at) VALUES(?,?,'engine.test',?,?,1,'running',core_now(),core_now())", []any{wf, task, strings.Repeat("b", 64), make([]byte, 32)}},
		{"INSERT INTO coordination_tasks(task_id,workflow_id,task_kind,task_class_id,operation_id,contract_version,payload,state,attempts,max_attempts,available_at,lease_owner,lease_until,fencing_token,config_epoch,created_at,updated_at) VALUES(?,?,'operation','engine.test','engine.test/run',1,'{}','running',1,5,core_now(),?,'2000-01-01T00:00:00Z',2,1,core_now(),core_now())", []any{task, wf, owner}},
	} {
		if _, err = raw.Exec(statement.q, statement.args...); err != nil {
			t.Fatal(err)
		}
	}
	raw.Close()
	dst := newLegacyDestination(t)
	prepare := func(context.Context, storage.ObjectMetadata) (storage.BlockManifest, error) {
		return storage.BlockManifest{}, errors.New("unexpected object")
	}
	if _, err = UpgradeLegacyDatabase(ctx, src, dst, []string{"primary"}, files.Critical, prepare, true, true, nil); err == nil {
		t.Fatal("unmapped workflow accepted")
	}
	adoption := &LegacyWorkflowAdoption{TargetFingerprint: strings.Repeat("c", 64), Operations: []LegacyOperationContract{{Class: "engine.test", Operation: "engine.test/other", Version: 1}}}
	if _, err = UpgradeLegacyDatabase(ctx, src, dst, []string{"primary"}, files.Critical, prepare, true, true, adoption); err == nil {
		t.Fatal("wrong operation accepted")
	}
	adoption.Operations[0].Operation = "engine.test/run"
	plan, err := UpgradeLegacyDatabase(ctx, src, dst, []string{"primary"}, files.Critical, prepare, false, true, adoption)
	if err != nil || plan.AdoptedWorkflows != 1 {
		t.Fatalf("adoption %+v %v", plan, err)
	}
	out, err := sql.Open("sqlite", dst.Path)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	var state, fingerprint string
	var epoch, fence int
	var lease *string
	if err = out.QueryRow("SELECT state,config_epoch,fencing_token,lease_owner FROM coordination_tasks WHERE task_id=?", task).Scan(&state, &epoch, &fence, &lease); err != nil {
		t.Fatal(err)
	}
	if state != "queued" || epoch != 2 || fence != 3 || lease != nil {
		t.Fatalf("task %s %d %d %v", state, epoch, fence, lease)
	}
	if err = out.QueryRow("SELECT fingerprint FROM coordination_runtime WHERE singleton=1").Scan(&fingerprint); err != nil || fingerprint != adoption.TargetFingerprint {
		t.Fatal(fingerprint, err)
	}
}
