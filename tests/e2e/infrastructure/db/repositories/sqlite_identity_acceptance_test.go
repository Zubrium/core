//go:build core_test_sources

package repositories

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Zubrium/core/v2/domain/access"
	"github.com/Zubrium/core/v2/domain/data"
	sqliteadapter "github.com/Zubrium/core/v2/infrastructure/db/adapters/sqlite"
	"github.com/Zubrium/core/v2/infrastructure/identity"
	"github.com/Zubrium/core/v2/tests/testsupport/sessioncheck"
)

func TestSQLiteIdentityAndSessionRepositoryAcceptance(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	db, err := sqliteadapter.OpenSQLite(context.Background(), sqliteadapter.SQLiteConfig{Path: filepath.Join(dir, "identity.db"), MaxConnections: 4, BusyTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	repository := IdentityRepository{Pool: db.RelationalPool()}
	ctx := context.Background()
	secret, created, err := repository.Bootstrap(ctx, "", map[string]access.Level{"administrator": access.LevelWrite, "upload": access.LevelWrite})
	if err != nil {
		t.Fatal(err)
	}
	if !created || secret == "" {
		t.Fatalf("bootstrap created=%v secret-empty=%v", created, secret == "")
	}
	principal, err := repository.Authenticate(ctx, secret)
	if err != nil {
		t.Fatal(err)
	}
	if !principal.Active || !principal.CanManageAdministrators {
		t.Fatalf("unexpected principal: %+v", principal)
	}
	assignments, err := repository.Assignments(ctx, principal.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(assignments) != 2 {
		t.Fatalf("assignments=%+v", assignments)
	}
	createdID, credential, err := repository.CreatePrincipalWithAccess(ctx, principal, "Second operator", nil, true, map[string]access.Level{"administrator": access.LevelRead})
	if err != nil {
		t.Fatal(err)
	}
	if createdID == "" || credential == "" {
		t.Fatal("principal credential was not issued")
	}
	second, err := repository.Authenticate(ctx, credential)
	if err != nil {
		t.Fatal(err)
	}
	if second.ID != createdID {
		t.Fatalf("authenticated principal=%s want=%s", second.ID, createdID)
	}
	if err := repository.SetGroupAccess(ctx, principal, createdID, "upload", access.LevelRead); err != nil {
		t.Fatal(err)
	}
	level, err := repository.GroupAccess(ctx, principal, createdID, "upload")
	if err != nil || level != access.LevelRead {
		t.Fatalf("group access=%v err=%v", level, err)
	}

	now := time.Now().UTC().Truncate(time.Microsecond)
	idle := now.Add(30 * time.Minute)
	absolute := now.Add(2 * time.Hour)
	token := strings.Repeat("s", 48)
	credentialHash := identity.HashSecret(credential)
	tokenHash := identity.HashSecret(token)
	createdSession, err := repository.CreateSession(ctx, credentialHash, tokenHash, now, idle, absolute)
	if err != nil {
		t.Fatal(err)
	}
	if createdSession.Principal.ID != createdID {
		t.Fatalf("session principal=%s want=%s", createdSession.Principal.ID, createdID)
	}
	early, err := repository.AuthenticateSession(ctx, tokenHash, now.Add(30*time.Second), 10*time.Minute, time.Minute)
	if err != nil || !early.LastSeenAt.Equal(now) || !early.IdleExpiresAt.Equal(idle) {
		t.Fatalf("renewed before interval: %+v %v", early, err)
	}
	usedAt := now.Add(time.Minute)
	authenticated, err := repository.AuthenticateSession(ctx, tokenHash, usedAt, 10*time.Minute, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if authenticated.ID != createdSession.ID || !authenticated.LastSeenAt.Equal(usedAt) {
		t.Fatalf("session after use: %+v", authenticated)
	}
	if err := repository.RevokeSession(ctx, tokenHash, usedAt.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if _, err := repository.AuthenticateSession(ctx, tokenHash, usedAt.Add(2*time.Minute), 10*time.Minute, time.Minute); err == nil {
		t.Fatal("revoked session authenticated")
	}
}

func TestSQLiteModuleDataRepositoryAcceptance(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	db, err := sqliteadapter.OpenSQLite(context.Background(), sqliteadapter.SQLiteConfig{Path: filepath.Join(dir, "engine-data.db"), MaxConnections: 4, BusyTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	coreRepository := ModuleDataRepository{Pool: db.RelationalPool()}
	ctx := context.Background()
	key := data.Key{Namespace: "content/entry", ScopeType: "locale", ScopeID: "ru", RecordKey: "welcome"}
	value := data.Value{Payload: []byte(`{"title":"Hello"}`), PayloadVersion: 1, IndexData: []byte(`{"kind":"article","locale":"ru"}`)}
	first, err := coreRepository.Put(ctx, "website", key, value, "", 4096, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if first.Revision != "p:1" {
		t.Fatalf("first revision=%s", first.Revision)
	}
	secondValue := data.Value{Payload: []byte(`{"title":"Updated"}`), PayloadVersion: 1, IndexData: []byte(`{"kind":"article","locale":"ru"}`)}
	second, err := coreRepository.Put(ctx, "website", key, secondValue, first.Revision, 4096, 4096)
	if err != nil {
		t.Fatal(err)
	}
	firstN, firstOK := first.Revision.Persistent()
	secondN, secondOK := second.Revision.Persistent()
	if !firstOK || !secondOK || secondN <= firstN {
		t.Fatalf("revision did not increase: %s -> %s", first.Revision, second.Revision)
	}
	got, err := coreRepository.Get(ctx, "website", key)
	if err != nil {
		t.Fatal(err)
	}
	if string(got.Payload) != string(secondValue.Payload) {
		t.Fatalf("payload=%s", got.Payload)
	}
	keys, records, _, err := coreRepository.List(ctx, "website", key.Namespace, key.ScopeType, key.ScopeID, "", []data.ContainmentSelector{{Alternatives: []json.RawMessage{json.RawMessage(`{"kind":"article"}`)}}}, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 1 || len(records) != 1 || keys[0].RecordKey != "welcome" {
		t.Fatalf("listed keys=%+v records=%+v", keys, records)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = sqliteadapter.OpenExistingSQLite(ctx, sqliteadapter.SQLiteConfig{Path: filepath.Join(dir, "engine-data.db"), MaxConnections: 4, BusyTimeout: time.Second})
	if err != nil {
		t.Fatalf("reopen after revision allocation: %v", err)
	}
	third, err := (ModuleDataRepository{Pool: db.RelationalPool()}).Put(ctx, "website", key,
		data.Value{Payload: []byte(`{"title":"reopened"}`), PayloadVersion: 1, IndexData: []byte(`{"kind":"article"}`)}, second.Revision, 4096, 4096)
	thirdN, thirdOK := third.Revision.Persistent()
	if err != nil || !thirdOK || thirdN <= secondN {
		t.Fatalf("revision after reopen=%s previous=%s err=%v", third.Revision, second.Revision, err)
	}
}

func TestSQLiteSessionStorageModes(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	db, err := sqliteadapter.OpenSQLite(context.Background(), sqliteadapter.SQLiteConfig{Path: filepath.Join(dir, "sessions.db"), MaxConnections: 4, BusyTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sessioncheck.Run(t, func(ctx context.Context) (int, error) {
		var count int
		err := db.RelationalPool().QueryRow(ctx, "SELECT count(*) FROM access.sessions").Scan(&count)
		return count, err
	}, func(ctx context.Context, id string) error {
		_, err := db.RelationalPool().Exec(ctx, "UPDATE access.credentials SET expires_at=$1 WHERE id=$2", time.Now().Add(-time.Second), id)
		return err
	}, IdentityRepository{Pool: db.RelationalPool()})
}
