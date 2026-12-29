//go:build core_test_sources

package sqlite

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/domain/access"
	"github.com/Zubrium/core/v3/domain/files"
	objects "github.com/Zubrium/core/v3/domain/storage"
	"github.com/Zubrium/core/v3/infrastructure/db/repositories"
	blockstore "github.com/Zubrium/core/v3/infrastructure/storage"
	localfs "github.com/Zubrium/core/v3/infrastructure/storage/fs"
	"github.com/google/uuid"
)

type lostObjectAcknowledgement struct{ repositories.ObjectWriter }

func (s lostObjectAcknowledgement) Put(ctx context.Context, key string, body io.Reader, size int64, contentType string) error {
	if err := s.ObjectWriter.Put(ctx, key, body, size, contentType); err != nil {
		return err
	}
	return objects.ErrUnavailable
}

type cancelAfterUpload struct {
	repositories.ObjectWriter
	cancel context.CancelFunc
}

func (s cancelAfterUpload) Put(ctx context.Context, key string, body io.Reader, size int64, contentType string) error {
	err := s.ObjectWriter.Put(ctx, key, body, size, contentType)
	if err == nil {
		s.cancel()
	}
	return err
}

func TestInterruptedUploadCanBeRetriedWithSameKey(t *testing.T) {
	db, ctx := openTestPool(t)
	pool := db.RelationalPool()
	user := uuid.New()
	for _, q := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO access.users(id,name,active,can_manage_administrators) VALUES($1,'Operator',true,false)`, []any{user}},
		{`INSERT INTO access.groups(group_key,active) VALUES('admin',true)`, nil},
		{`INSERT INTO access.grants(user_id,group_key,access_level) VALUES($1,'admin',2)`, []any{user}},
	} {
		if _, err := pool.Exec(ctx, q.sql, q.args...); err != nil {
			t.Fatal(err)
		}
	}
	dir := filepath.Join(t.TempDir(), "objects")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	store, err := localfs.NewFS(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	actor := access.Principal{ID: user.String(), Active: true}
	key := uuid.NewString()
	interrupted, cancel := context.WithCancel(ctx)
	_, err = repositories.UploadNew(interrupted, pool, cancelAfterUpload{store, cancel}, actor, files.Critical, key, []string{"admin"}, map[string]string{}, 65536, "video/mp4", 4, "", strings.NewReader("data"))
	cancel()
	if err == nil {
		t.Fatal("interrupted upload unexpectedly succeeded")
	}
	_, err = repositories.UploadNew(ctx, pool, store, actor, files.Critical, key, []string{"admin"}, map[string]string{}, 65536, "video/mp4", 5, "", strings.NewReader("other"))
	if !errors.Is(err, files.ErrRequestConflict) {
		t.Fatalf("changed request = %v, want conflict", err)
	}
	id, err := repositories.UploadNew(ctx, pool, store, actor, files.Critical, key, []string{"admin"}, map[string]string{}, 65536, "video/mp4", 4, "", strings.NewReader("data"))
	if err != nil {
		t.Fatalf("retry interrupted upload: %v", err)
	}
	again, err := repositories.UploadNew(ctx, pool, store, actor, files.Critical, key, []string{"admin"}, map[string]string{}, 65536, "video/mp4", 4, "", strings.NewReader("data"))
	if err != nil || again != id {
		t.Fatalf("replay id=%s original=%s err=%v", again, id, err)
	}
	_, err = repositories.UploadNew(ctx, pool, store, actor, files.Critical, key, []string{"admin"}, map[string]string{}, 65536, "video/mp4", 4, "", strings.NewReader("evil"))
	if !errors.Is(err, files.ErrRequestConflict) {
		t.Fatalf("changed completed body = %v, want conflict", err)
	}
	if err := repositories.RecoverPending(ctx, pool, store, time.Now().Add(time.Hour), 100); err != nil {
		t.Fatal(err)
	}
	var ready, abandoned int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM files.objects WHERE id=$1 AND state='ready'`, id).Scan(&ready); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM files.objects WHERE state IN ('pending','failed')`).Scan(&abandoned); err != nil {
		t.Fatal(err)
	}
	if ready != 1 || abandoned != 0 {
		t.Fatalf("after recovery: ready=%d abandoned=%d", ready, abandoned)
	}
	t.Run("lost-object-acknowledgement", func(t *testing.T) {
		unreliable := lostObjectAcknowledgement{store}
		id, err := repositories.UploadNew(ctx, pool, unreliable, actor, files.Critical, uuid.NewString(), []string{"admin"}, map[string]string{}, 65536, "text/plain", 4, "", strings.NewReader("data"))
		if err != nil || id == uuid.Nil {
			t.Fatalf("reconcile upload: %v", err)
		}
		digest := sha256.Sum256([]byte("data"))
		stage := uuid.NewString()
		if err := repositories.PutStagedObject(ctx, pool, unreliable, actor, stage, []string{"admin"}, 100, 4, hex.EncodeToString(digest[:]), strings.NewReader("data")); err != nil {
			t.Fatalf("reconcile staging: %v", err)
		}
		body, size, _, err := repositories.ReadStagedObject(ctx, pool, store, actor, stage)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(body)
		_ = body.Close()
		if err != nil || size != 4 || string(data) != "data" {
			t.Fatalf("reconciled stage: %q %v", data, err)
		}
	})
}

func TestBlockManifestUploadAndVerifiedRead(t *testing.T) {
	db, ctx := openTestPool(t)
	pool := db.RelationalPool()
	user := uuid.New()
	for _, q := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO access.users(id,name,active,can_manage_administrators) VALUES($1,'Operator',true,false)`, []any{user}},
		{`INSERT INTO access.groups(group_key,active) VALUES('admin',true)`, nil},
		{`INSERT INTO access.grants(user_id,group_key,access_level) VALUES($1,'admin',2)`, []any{user}},
	} {
		if _, err := pool.Exec(ctx, q.sql, q.args...); err != nil {
			t.Fatal(err)
		}
	}
	dir := filepath.Join(t.TempDir(), "objects")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	store, err := localfs.NewFS(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	creator := repositories.Creator{Pool: pool, Store: store, Blocks: &objects.BlockConfig{BlockBytes: 4, MaxBlocks: 8}, MaxMetadataBytes: 65536}
	actor := access.Principal{ID: user.String(), Active: true}
	data := "abcdefghijk"
	key := uuid.NewString()
	id, err := creator.Create(ctx, actor, files.Critical, key, []string{"admin"}, map[string]string{}, "text/plain", int64(len(data)), strings.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	again, err := creator.Create(ctx, actor, files.Critical, key, []string{"admin"}, map[string]string{}, "text/plain", int64(len(data)), strings.NewReader(data))
	if err != nil || again != id {
		t.Fatalf("replay %s: %v", again, err)
	}
	obj, err := (repositories.Objects{Pool: pool}).Find(ctx, id)
	if err != nil || obj.BlockManifest == nil || len(obj.BlockManifest.Blocks) != 3 {
		t.Fatalf("manifest %v: %v", obj.BlockManifest, err)
	}
	reader := blockstore.VerifiedStoreReader{Store: store}
	r, err := reader.ReadVerified(ctx, obj.Key, *obj.BlockManifest, 2, 7)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(r)
	_ = r.Close()
	if err != nil || string(got) != "cdefghi" {
		t.Fatalf("range %q: %v", got, err)
	}
	emptyID, err := creator.Create(ctx, actor, files.Critical, uuid.NewString(), []string{"admin"}, map[string]string{}, "text/plain", 0, strings.NewReader(""))
	if err != nil {
		t.Fatal(err)
	}
	empty, err := (repositories.Objects{Pool: pool}).Find(ctx, emptyID)
	if err != nil || empty.BlockManifest == nil || !empty.BlockManifest.Valid() || len(empty.BlockManifest.Blocks) != 0 {
		t.Fatalf("empty manifest: %+v %v", empty.BlockManifest, err)
	}
	if err := os.WriteFile(filepath.Join(dir, obj.Key), []byte("abcdXfghijk"), 0600); err != nil {
		t.Fatal(err)
	}
	r, err = reader.ReadVerified(ctx, obj.Key, *obj.BlockManifest, 4, 4)
	if err != nil {
		t.Fatal(err)
	}
	got, err = io.ReadAll(r)
	_ = r.Close()
	if len(got) != 0 || !errors.Is(err, objects.ErrIntegrity) {
		t.Fatalf("corruption leaked %q: %v", got, err)
	}
}

type unavailableFileStore struct {
	objects.Store
	unavailable bool
}

func (s *unavailableFileStore) Put(ctx context.Context, key string, r io.Reader, n int64, ct string) error {
	if s.unavailable {
		return objects.ErrUnavailable
	}
	return s.Store.Put(ctx, key, r, n, ct)
}
func (s *unavailableFileStore) Read(ctx context.Context, key string) (io.ReadCloser, error) {
	if s.unavailable {
		return nil, objects.ErrUnavailable
	}
	return s.Store.Read(ctx, key)
}
func (s *unavailableFileStore) ReadRange(ctx context.Context, key string, start, n int64) (io.ReadCloser, error) {
	if s.unavailable {
		return nil, objects.ErrUnavailable
	}
	return s.Store.ReadRange(ctx, key, start, n)
}
func (s *unavailableFileStore) Delete(ctx context.Context, key string) error {
	if s.unavailable {
		return objects.ErrUnavailable
	}
	return s.Store.Delete(ctx, key)
}

func TestReplicatedFileUploadReadAndDeletionRecovery(t *testing.T) {
	db, ctx := openTestPool(t)
	pool := db.RelationalPool()
	user := uuid.New()
	for _, q := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO access.users(id,name,active,can_manage_administrators) VALUES($1,'Operator',true,false)`, []any{user}},
		{`INSERT INTO access.groups(group_key,active) VALUES('admin',true)`, nil},
		{`INSERT INTO access.grants(user_id,group_key,access_level) VALUES($1,'admin',2)`, []any{user}},
	} {
		if _, err := pool.Exec(ctx, q.sql, q.args...); err != nil {
			t.Fatal(err)
		}
	}
	root := t.TempDir()
	var targets []blockstore.ReplicaTarget
	var stores []*unavailableFileStore
	for _, name := range []string{"a", "b", "c"} {
		dir := filepath.Join(root, name)
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
		fs, err := localfs.NewFS(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer fs.Close()
		store := &unavailableFileStore{Store: fs, unavailable: name == "c"}
		stores = append(stores, store)
		targets = append(targets, blockstore.ReplicaTarget{ID: name, FailureDomain: name, Store: store})
	}
	writer, err := blockstore.NewReplicaWriter(targets, blockstore.ReplicaPolicy{Copies: 3, Minimum: 2})
	if err != nil {
		t.Fatal(err)
	}
	repairs := repositories.FileRepairs{Pool: pool}
	writer = writer.WithFailureReporter(func(ctx context.Context, key, target string, _ error) {
		if err := repairs.MarkSuspect(ctx, key, target); err != nil {
			t.Errorf("mark suspect: %v", err)
		}
	})
	repairs.Replicas = writer
	temporary, err := blockstore.NewReplicaWriter(targets, blockstore.ReplicaPolicy{Copies: 1, Minimum: 1})
	if err != nil {
		t.Fatal(err)
	}
	creator := repositories.Creator{Pool: pool, Store: stores[0], Replicas: map[files.Class]*blockstore.ReplicaWriter{files.Critical: writer, files.Ephemeral: temporary}, Blocks: &objects.BlockConfig{BlockBytes: 4, MaxBlocks: 8}, MaxMetadataBytes: 65536}
	actor := access.Principal{ID: user.String(), Active: true}
	id, err := creator.Create(ctx, actor, files.Critical, uuid.NewString(), []string{"admin"}, map[string]string{}, "text/plain", 8, strings.NewReader("abcdefgh"))
	if err != nil {
		t.Fatal(err)
	}
	obj, err := (repositories.Objects{Pool: pool}).Find(ctx, id)
	if err != nil || obj.Class != files.Critical || len(obj.ReplicaIDs) != 3 || obj.BlockManifest == nil {
		t.Fatalf("placement %+v: %v", obj, err)
	}
	// Different classes retain their independent placement and idempotency contract.
	key := uuid.NewString()
	tempID, err := creator.Create(ctx, actor, files.Ephemeral, key, []string{"admin"}, map[string]string{}, "text/plain", 4, strings.NewReader("temp"))
	if err != nil {
		t.Fatal(err)
	}
	temp, err := (repositories.Objects{Pool: pool}).Find(ctx, tempID)
	if err != nil || temp.Class != files.Ephemeral || len(temp.ReplicaIDs) != 1 {
		t.Fatalf("ephemeral placement %+v: %v", temp, err)
	}
	if _, err := creator.Create(ctx, actor, files.Critical, key, []string{"admin"}, map[string]string{}, "text/plain", 4, strings.NewReader("temp")); !errors.Is(err, files.ErrRequestConflict) {
		t.Fatalf("class change reused key: %v", err)
	}
	if _, err := creator.Create(ctx, actor, files.Rebuildable, uuid.NewString(), []string{"admin"}, map[string]string{}, "text/plain", 4, strings.NewReader("temp")); !errors.Is(err, files.ErrUnavailable) {
		t.Fatalf("missing policy fell back: %v", err)
	}
	if err := creator.Delete(ctx, actor, tempID, temp.Revision); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "a", obj.Key), []byte("abXdefgh"), 0600); err != nil {
		t.Fatal(err)
	}
	r, err := writer.ReadReplicated(ctx, obj.Key, *obj.BlockManifest, obj.ReplicaIDs, 1, 6)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(r)
	_ = r.Close()
	if err != nil || string(got) != "bcdefg" {
		t.Fatalf("failover %q: %v", got, err)
	}
	pending, err := repairs.Pending(ctx, "", 10)
	if err != nil || len(pending) != 1 || pending[0].ID != id {
		t.Fatalf("pending %v: %v", pending, err)
	}
	if err := repairs.Repair(ctx, id); err == nil {
		t.Fatal("unavailable replica unexpectedly repaired")
	}
	repairedA, err := os.ReadFile(filepath.Join(root, "a", obj.Key))
	if err != nil || string(repairedA) != "abcdefgh" {
		t.Fatalf("corrupt copy not repaired %q: %v", repairedA, err)
	}
	pendingGeneration := pending[0].Generation
	stores[2].unavailable = false
	if err := repairs.Repair(ctx, id); err != nil {
		t.Fatal(err)
	}
	pending, err = repairs.Pending(ctx, "", 10)
	if err != nil || len(pending) != 0 {
		t.Fatalf("pending after repair %v: %v", pending, err)
	}
	restored, err := os.ReadFile(filepath.Join(root, "c", obj.Key))
	if err != nil || string(restored) != "abcdefgh" {
		t.Fatalf("restored %q: %v", restored, err)
	}
	if err := repairs.MarkSuspect(ctx, obj.Key, "a"); err != nil {
		t.Fatal(err)
	}
	again, err := repairs.Pending(ctx, "", 10)
	if err != nil || len(again) != 1 || again[0].Generation <= pendingGeneration {
		t.Fatalf("repair generation %v: %v", again, err)
	}
	if err := repairs.Repair(ctx, id); err != nil {
		t.Fatal(err)
	}
	stores[2].unavailable = true
	if err := creator.Delete(ctx, actor, id, obj.Revision); err == nil {
		t.Fatal("deletion acknowledged unavailable target")
	}
	if _, err := (repositories.Objects{Pool: pool}).Find(ctx, id); !errors.Is(err, objects.ErrNotFound) && !errors.Is(err, files.ErrNotFound) {
		t.Fatalf("deleted object visible: %v", err)
	}
	stores[2].unavailable = false
	if err := repositories.RecoverPendingWithReplicas(ctx, pool, stores[0], writer, time.Now().Add(time.Hour), 100); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"a", "b", "c"} {
		if _, err := os.Stat(filepath.Join(root, name, obj.Key)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("target %s remains: %v", name, err)
		}
	}
}

func TestSQLiteShardedUploadPersistsExactPlacement(t *testing.T) {
	db, ctx := openTestPool(t)
	pool := db.RelationalPool()
	user := uuid.New()
	for _, q := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO access.users(id,name,active,can_manage_administrators) VALUES($1,'Operator',true,false)`, []any{user}},
		{`INSERT INTO access.groups(group_key,active) VALUES('admin',true)`, nil},
		{`INSERT INTO access.grants(user_id,group_key,access_level) VALUES($1,'admin',2)`, []any{user}},
	} {
		if _, err := pool.Exec(ctx, q.sql, q.args...); err != nil {
			t.Fatal(err)
		}
	}
	root := t.TempDir()
	var targets []blockstore.ReplicaTarget
	for _, name := range []string{"a", "b", "c"} {
		dir := filepath.Join(root, name)
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
		fs, err := localfs.NewFS(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer fs.Close()
		targets = append(targets, blockstore.ReplicaTarget{ID: name, FailureDomain: name, Store: fs})
	}
	writer, err := blockstore.NewShardedReplicaWriter(targets, blockstore.ReplicaPolicy{Copies: 2, Minimum: 2})
	if err != nil {
		t.Fatal(err)
	}
	creator := repositories.Creator{Pool: pool, Store: targets[0].Store, Replicas: map[files.Class]*blockstore.ReplicaWriter{files.Critical: writer}, Blocks: &objects.BlockConfig{BlockBytes: 4, MaxBlocks: 8}, MaxMetadataBytes: 65536}
	actor := access.Principal{ID: user.String(), Active: true}
	for range 8 {
		id, err := creator.Create(ctx, actor, files.Critical, uuid.NewString(), []string{"admin"}, map[string]string{}, "text/plain", 8, strings.NewReader("abcdefgh"))
		if err != nil {
			t.Fatal(err)
		}
		obj, err := (repositories.Objects{Pool: pool}).Find(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		plan := writer.TargetIDsFor(obj.Key)
		sort.Strings(plan)
		if len(obj.ReplicaIDs) != len(plan) {
			t.Fatalf("placement %v, plan %v", obj.ReplicaIDs, plan)
		}
		for i := range plan {
			if obj.ReplicaIDs[i] != plan[i] {
				t.Fatalf("placement %v, plan %v", obj.ReplicaIDs, plan)
			}
		}
		r, err := writer.ReadReplicated(ctx, obj.Key, *obj.BlockManifest, obj.ReplicaIDs, 0, 8)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(r)
		_ = r.Close()
		if err != nil || string(body) != "abcdefgh" {
			t.Fatalf("read %q: %v", body, err)
		}
	}
}
