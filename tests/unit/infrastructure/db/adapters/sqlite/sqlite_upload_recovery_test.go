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
	"strings"
	"testing"
	"time"

	"github.com/Zubrium/core/v2/domain/access"
	"github.com/Zubrium/core/v2/domain/files"
	objects "github.com/Zubrium/core/v2/domain/storage"
	"github.com/Zubrium/core/v2/infrastructure/db/repositories"
	localfs "github.com/Zubrium/core/v2/infrastructure/storage/fs"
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
	_, err = repositories.UploadNew(interrupted, pool, cancelAfterUpload{store, cancel}, actor, key, []string{"admin"}, map[string]string{}, 65536, "video/mp4", 4, "", strings.NewReader("data"))
	cancel()
	if err == nil {
		t.Fatal("interrupted upload unexpectedly succeeded")
	}
	_, err = repositories.UploadNew(ctx, pool, store, actor, key, []string{"admin"}, map[string]string{}, 65536, "video/mp4", 5, "", strings.NewReader("other"))
	if !errors.Is(err, files.ErrRequestConflict) {
		t.Fatalf("changed request = %v, want conflict", err)
	}
	id, err := repositories.UploadNew(ctx, pool, store, actor, key, []string{"admin"}, map[string]string{}, 65536, "video/mp4", 4, "", strings.NewReader("data"))
	if err != nil {
		t.Fatalf("retry interrupted upload: %v", err)
	}
	again, err := repositories.UploadNew(ctx, pool, store, actor, key, []string{"admin"}, map[string]string{}, 65536, "video/mp4", 4, "", strings.NewReader("data"))
	if err != nil || again != id {
		t.Fatalf("replay id=%s original=%s err=%v", again, id, err)
	}
	_, err = repositories.UploadNew(ctx, pool, store, actor, key, []string{"admin"}, map[string]string{}, 65536, "video/mp4", 4, "", strings.NewReader("evil"))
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
		id, err := repositories.UploadNew(ctx, pool, unreliable, actor, uuid.NewString(), []string{"admin"}, map[string]string{}, 65536, "text/plain", 4, "", strings.NewReader("data"))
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
