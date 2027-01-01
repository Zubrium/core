//go:build core_test_sources

package handlers

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	corefiles "github.com/Zubrium/core/v3/domain/files"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/domain/access"
	hostconfig "github.com/Zubrium/core/v3/presentation/lib/config"
	"github.com/google/uuid"
)

func TestDisposableMariaDBRuntimeAcceptance(t *testing.T) {
	runtimeURL, migrationURL, atlas := os.Getenv("TEST_MARIA_RUNTIME_URL"), os.Getenv("TEST_MARIA_MIGRATION_URL"), os.Getenv("TEST_ATLAS_BINARY")
	if runtimeURL == "" || migrationURL == "" || atlas == "" {
		t.Skip("disposable MariaDB runtime and migration credentials are required")
	}
	if !strings.Contains(runtimeURL, "/zubrium_core_qa_") || !strings.Contains(migrationURL, "/zubrium_core_qa_") {
		t.Fatal("refusing non-disposable MariaDB")
	}
	root := t.TempDir()
	objects := filepath.Join(root, "objects")
	if err := os.Mkdir(objects, 0700); err != nil {
		t.Fatal(err)
	}
	cfg := localStorageRuntimeConfig("", hostconfig.ObjectStoreConfig{Type: "fs", Directory: objects})
	cfg.Database = hostconfig.DatabaseConfig{PrimaryMode: hostconfig.StablePrimary, Type: hostconfig.DatabaseTypeMariaDB, URL: runtimeURL, MaxConnections: 8, ConnectTimeout: 5 * time.Second, MaxLifetime: time.Minute, MaxIdleTime: time.Minute}
	cfg.MigrationDatabaseURL, cfg.AtlasBinary, cfg.MigrationLockTimeout = migrationURL, atlas, 20*time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	rt, secret, err := startTestRuntime(ctx, cfg)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	actor, err := rt.authenticate(ctx, secret)
	if err != nil {
		_ = rt.Close()
		t.Fatal(err)
	}
	data := []byte("MariaDB durable file")
	digest := sha256.Sum256(data)
	request := uuid.NewString()
	create := func() (string, error) {
		return rt.createFileVerified(ctx, corefiles.Critical, actor, request, []string{"content"}, map[string]string{"test": "mariadb"}, "text/plain", int64(len(data)), hex.EncodeToString(digest[:]), strings.NewReader(string(data)))
	}
	id, err := create()
	if err != nil {
		_ = rt.Close()
		t.Fatalf("upload: %v", err)
	}
	if replay, err := create(); err != nil || replay != id {
		_ = rt.Close()
		t.Fatalf("replay: %v", err)
	}
	session, err := rt.createSession(ctx, secret, SessionPersistent)
	if err != nil {
		_ = rt.Close()
		t.Fatal(err)
	}
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.BootstrapSecret = secret
	rt, _, err = startTestRuntime(ctx, cfg)
	if err != nil {
		t.Fatalf("restart: %v", err)
	}
	defer rt.Close()
	handle, _, err := rt.authenticateSession(ctx, session.Token)
	if err != nil {
		t.Fatal(err)
	}
	body, _, err := rt.readFile(ctx, handle, id)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(body)
	closeErr := body.Close()
	if err != nil || closeErr != nil || string(got) != string(data) {
		t.Fatalf("read: %v %v", err, closeErr)
	}
}

func TestDisposableBackendRuntimeMatrix(t *testing.T) {
	if os.Getenv("TEST_CORE_MATRIX_PG_FS_RUNTIME") == "" {
		t.Skip("disposable backend matrix not configured")
	}
	endpoint := func(t *testing.T, name string) string {
		t.Helper()
		value := os.Getenv(name)
		if !strings.Contains(value, "/zubrium_core_qa_") || !strings.Contains(value, "_matrix") {
			t.Fatalf("%s must identify a disposable matrix database", name)
		}
		return value
	}
	s3endpoint := os.Getenv("TEST_CORE_S3_ENDPOINT")
	bucket := os.Getenv("TEST_CORE_S3_BUCKET")
	access, secret := os.Getenv("TEST_CORE_S3_ACCESS_KEY"), os.Getenv("TEST_CORE_S3_SECRET_KEY")
	if s3endpoint == "" || !strings.HasPrefix(bucket, "zubrium-core-qa-") || access == "" || secret == "" {
		t.Skip("disposable real S3 and database matrix required")
	}
	for _, database := range []string{"sqlite", "postgres", "mariadb"} {
		for _, objects := range []string{"fs", "s3"} {
			t.Run(database+"-"+objects, func(t *testing.T) {
				root := t.TempDir()
				for _, dir := range []string{"db", "objects"} {
					if err := os.Mkdir(filepath.Join(root, dir), 0700); err != nil {
						t.Fatal(err)
					}
				}
				store := hostconfig.ObjectStoreConfig{Type: "fs", Directory: filepath.Join(root, "objects")}
				if objects == "s3" {
					store = hostconfig.ObjectStoreConfig{Type: "s3", S3: hostconfig.S3Config{Endpoint: s3endpoint, Region: "us-east-1", Bucket: bucket, AccessKey: access, SecretKey: secret, PathStyle: true, AllowInsecureHTTP: true, MultipartPartBytes: 5 << 20, MultipartAbortTimeout: 10 * time.Second, PrivacyPolicy: "policy-and-acl"}}
				}
				cfg := localStorageRuntimeConfig(filepath.Join(root, "db", "core.db"), store)
				if database != "sqlite" {
					key := "PG"
					typ := hostconfig.DatabaseTypePostgres
					if database == "mariadb" {
						key = "MARIA"
						typ = hostconfig.DatabaseTypeMariaDB
					}
					key += "_" + strings.ToUpper(objects)
					cfg.Database = hostconfig.DatabaseConfig{PrimaryMode: hostconfig.StablePrimary, Type: typ, URL: endpoint(t, "TEST_CORE_MATRIX_"+key+"_RUNTIME"), MaxConnections: 8, ConnectTimeout: 5 * time.Second, MaxLifetime: time.Minute, MaxIdleTime: time.Minute}
					if database == "postgres" {
						cfg.Database.HealthInterval = 30 * time.Second
					}
					cfg.MigrationDatabaseURL = endpoint(t, "TEST_CORE_MATRIX_"+key+"_MIGRATION")
					cfg.AtlasBinary = os.Getenv("TEST_ATLAS_BINARY")
					cfg.MigrationLockTimeout = 20 * time.Second
				}
				ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
				defer cancel()
				rt, bootstrap, err := startTestRuntime(ctx, cfg)
				if err != nil {
					t.Fatalf("start: %v", err)
				}
				actor, err := rt.authenticate(ctx, bootstrap)
				if err != nil {
					_ = rt.Close()
					t.Fatal(err)
				}
				body := []byte("matrix durable object")
				digest := sha256.Sum256(body)
				request := uuid.NewString()
				upload := func() (string, error) {
					return rt.createFileVerified(ctx, corefiles.Critical, actor, request, []string{"content"}, map[string]string{"matrix": database + "-" + objects}, "text/plain", int64(len(body)), hex.EncodeToString(digest[:]), strings.NewReader(string(body)))
				}
				id, err := upload()
				if err != nil {
					_ = rt.Close()
					t.Fatalf("upload: %v", err)
				}
				replay, err := upload()
				if err != nil || replay != id {
					_ = rt.Close()
					t.Fatalf("replay: %v", err)
				}
				exerciseBackendRecordsAndAccess(t, ctx, rt, actor, id)
				exerciseInterruptedPersistence(t, ctx, rt, actor)
				stagedID := uuid.NewString()
				if err := rt.putStagedObject(ctx, actor, stagedID, []string{"content"}, int64(len(body)), hex.EncodeToString(digest[:]), strings.NewReader(string(body))); err != nil {
					_ = rt.Close()
					t.Fatalf("stage: %v", err)
				}
				session, err := rt.createSession(ctx, bootstrap, SessionPersistent)
				if err != nil {
					_ = rt.Close()
					t.Fatal(err)
				}
				ephemeral, err := rt.createSession(ctx, bootstrap, SessionEphemeral)
				if err != nil {
					_ = rt.Close()
					t.Fatal(err)
				}
				if _, _, err := rt.authenticateSession(ctx, ephemeral.Token); err != nil {
					_ = rt.Close()
					t.Fatal(err)
				}
				pending := startPendingMatrixWorkflow(t, ctx, rt.database)
				if err = rt.Close(); err != nil {
					t.Fatal(err)
				}
				cfg.BootstrapSecret = bootstrap
				rt, _, err = startTestRuntime(ctx, cfg)
				if err != nil {
					t.Fatalf("restart: %v", err)
				}
				defer rt.Close()
				t.Run("COM-04", func(t *testing.T) {
					resumePendingMatrixWorkflow(t, ctx, rt.database, pending)
				})
				if _, _, err := rt.authenticateSession(ctx, ephemeral.Token); !errors.Is(err, ErrUnauthorized) {
					t.Fatalf("ephemeral session survived restart: %v", err)
				}
				handle, _, err := rt.authenticateSession(ctx, session.Token)
				if err != nil {
					t.Fatal(err)
				}
				stream, _, err := rt.readFile(ctx, handle, id)
				if err != nil {
					t.Fatal(err)
				}
				got, err := io.ReadAll(stream)
				closeErr := stream.Close()
				if err != nil || closeErr != nil || string(got) != string(body) {
					t.Fatalf("read after restart: %v %v", err, closeErr)
				}
				staged, size, hash, err := rt.readStagedObject(ctx, handle, stagedID)
				if err != nil {
					t.Fatalf("staged recovery: %v", err)
				}
				stagedBytes, err := io.ReadAll(staged)
				_ = staged.Close()
				if err != nil || size != int64(len(body)) || hash != hex.EncodeToString(digest[:]) || string(stagedBytes) != string(body) {
					t.Fatalf("staged recovery mismatch: %v", err)
				}
				if err := rt.deleteStagedObject(ctx, handle, stagedID); err != nil {
					t.Fatal(err)
				}
				meta, err := rt.statFile(ctx, handle, id)
				if err != nil {
					t.Fatal(err)
				}
				if err := rt.deleteFile(ctx, handle, id, meta.Revision); err != nil {
					t.Fatal(err)
				}
				if stream, _, err := rt.readFile(ctx, handle, id); err == nil {
					_ = stream.Close()
					t.Fatal("deleted cached file remained readable")
				}
			})
		}
	}
}

func exerciseBackendRecordsAndAccess(t *testing.T, ctx context.Context, rt *Runtime, actor Session, fileID string) {
	t.Helper()
	descriptor := ModuleDataDescriptor{ModuleID: "engine.matrix", Namespaces: []ModuleDataNamespace{{Name: "records", Placement: Placement{Strategy: "single", Partitions: 1}, Mode: ModuleDataPersistent, ScopeTypes: []string{"global"}}}}
	if err := rt.Registry().Register(descriptor.ModuleID); err != nil {
		t.Fatal(err)
	}
	store, err := rt.registerDataModule(descriptor)
	if err != nil {
		t.Fatal(err)
	}
	key := ModuleDataKey{Namespace: "records", ScopeType: "global", ScopeID: "all", RecordKey: "a"}
	value := ModuleDataValue{Payload: json.RawMessage(`{"value":1}`), PayloadVersion: 1}
	first, err := store.Put(ctx, key, value, "")
	if err != nil {
		t.Fatal(err)
	}
	updated, err := store.Put(ctx, key, value, first.Revision)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put(ctx, key, value, first.Revision); !errors.Is(err, ErrModuleDataConflict) {
		t.Fatalf("stale CAS: %v", err)
	}
	if err := store.Delete(ctx, key, updated.Revision); err != nil {
		t.Fatal(err)
	}
	recreated, err := store.Put(ctx, key, value, "")
	if err != nil || recreated.Revision == first.Revision {
		t.Fatalf("ABA: %v", err)
	}
	var writers sync.WaitGroup
	results := make(chan error, 2)
	for i := 0; i < 2; i++ {
		writers.Add(1)
		go func() {
			defer writers.Done()
			_, err := store.Put(ctx, key, value, recreated.Revision)
			results <- err
		}()
	}
	writers.Wait()
	close(results)
	successes, conflicts := 0, 0
	for err := range results {
		switch {
		case err == nil:
			successes++
		case errors.Is(err, ErrModuleDataConflict):
			conflicts++
		default:
			t.Fatalf("concurrent CAS: %v", err)
		}
	}
	if successes != 1 || conflicts != 1 {
		t.Fatalf("concurrent CAS: %d successes, %d conflicts", successes, conflicts)
	}
	recreated, err = store.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	missing := key
	missing.RecordKey = "missing"
	if err := store.Batch(ctx, []ModuleDataMutation{{Key: key, ExpectedRevision: recreated.Revision, Value: &value}, {Key: missing, ExpectedRevision: first.Revision, Value: &value}}); !errors.Is(err, ErrModuleDataConflict) {
		t.Fatalf("batch conflict: %v", err)
	}
	current, err := store.Get(ctx, key)
	if err != nil || current.Revision != recreated.Revision {
		t.Fatalf("partial batch: %v", err)
	}
	otherDescriptor := descriptor
	otherDescriptor.ModuleID = "engine.matrix-other"
	if err := rt.Registry().Register(otherDescriptor.ModuleID); err != nil {
		t.Fatal(err)
	}
	other, err := rt.registerDataModule(otherDescriptor)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.Get(ctx, key); !errors.Is(err, ErrModuleDataNotFound) {
		t.Fatalf("cross namespace: %v", err)
	}
	user, credential, err := rt.createPrincipalWithAccess(ctx, actor, "matrix reader", nil, false, map[string]access.Level{"content": access.LevelRead})
	if err != nil {
		t.Fatal(err)
	}
	reader, err := rt.authenticate(ctx, credential)
	if err != nil {
		t.Fatal(err)
	}
	persistent, err := rt.createSession(ctx, credential, SessionPersistent)
	if err != nil {
		t.Fatal(err)
	}
	ephemeral, err := rt.createSession(ctx, credential, SessionEphemeral)
	if err != nil {
		t.Fatal(err)
	}
	stream, _, err := rt.readFile(ctx, reader, fileID)
	if err != nil {
		t.Fatal(err)
	}
	_ = stream.Close()
	if err := rt.setGroupAccess(ctx, actor, user, "content", access.LevelNone); err != nil {
		t.Fatal(err)
	}
	if stream, _, err := rt.readFile(ctx, reader, fileID); err == nil {
		_ = stream.Close()
		t.Fatal("revoked permission allowed cached read")
	}
	credentials, err := rt.listCredentials(ctx, actor, user)
	if err != nil || len(credentials) != 1 {
		t.Fatalf("credentials: %v", err)
	}
	if err := rt.revokeCredential(ctx, actor, credentials[0].ID); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.currentPrincipal(ctx, reader); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("revoked credential: %v", err)
	}
	for _, token := range []string{persistent.Token, ephemeral.Token} {
		if _, _, err := rt.authenticateSession(ctx, token); !errors.Is(err, ErrUnauthorized) {
			t.Fatalf("revoked session: %v", err)
		}
	}
}
