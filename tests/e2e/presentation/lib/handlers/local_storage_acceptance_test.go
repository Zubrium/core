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
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/domain/access"
	hostconfig "github.com/Zubrium/core/v3/presentation/lib/config"
	"github.com/Zubrium/core/v3/tests/testsupport/s3mock"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestSQLiteFilesystemRuntimeAcceptanceSurvivesRestart(t *testing.T) {
	root := t.TempDir()
	databaseDir := filepath.Join(root, "database")
	objectsDir := filepath.Join(root, "objects")
	for _, path := range []string{databaseDir, objectsDir} {
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	config := localStorageRuntimeConfig(filepath.Join(databaseDir, "core.db"), hostconfig.ObjectStoreConfig{Type: "fs", Directory: objectsDir})
	ctx := context.Background()
	runtime, bootstrapSecret, err := startTestRuntime(ctx, config)
	if err != nil {
		t.Fatalf("start SQLite+FS Core runtime: %v", err)
	}
	if bootstrapSecret == "" {
		t.Fatal("fresh SQLite runtime did not issue bootstrap credential")
	}
	bootstrap, err := runtime.authenticate(ctx, bootstrapSecret)
	if err != nil {
		_ = runtime.Close()
		t.Fatal(err)
	}
	if _, _, err := startTestRuntime(ctx, config); err == nil {
		_ = runtime.Close()
		t.Fatal("second SQLite+FS runtime acquired an already open local store")
	}
	content := []byte("local object bytes")
	checksum := sha256.Sum256(content)
	requestKey := uuid.NewString()
	fileID, err := runtime.createFileVerified(ctx, corefiles.Critical, bootstrap, requestKey, []string{"content"}, map[string]string{"purpose": "acceptance"},
		"application/octet-stream", int64(len(content)), hex.EncodeToString(checksum[:]), strings.NewReader(string(content)))
	if err != nil {
		_ = runtime.Close()
		t.Fatalf("create file: %v", err)
	}
	replayedID, err := runtime.createFileVerified(ctx, corefiles.Critical, bootstrap, requestKey, []string{"content"}, map[string]string{"purpose": "acceptance"},
		"application/octet-stream", int64(len(content)), hex.EncodeToString(checksum[:]), strings.NewReader(string(content)))
	if err != nil || replayedID != fileID {
		_ = runtime.Close()
		t.Fatalf("idempotent file replay returned id=%q err=%v", replayedID, err)
	}
	metadata, err := runtime.statFile(ctx, bootstrap, fileID)
	if err != nil {
		_ = runtime.Close()
		t.Fatalf("stat file: %v", err)
	}
	if err := runtime.updateFile(ctx, bootstrap, fileID, metadata.Revision, map[string]string{"purpose": "updated"}); err != nil {
		_ = runtime.Close()
		t.Fatalf("update file metadata: %v", err)
	}
	if err := runtime.updateFile(ctx, bootstrap, fileID, metadata.Revision, map[string]string{"purpose": "stale"}); err == nil {
		_ = runtime.Close()
		t.Fatal("stale file revision was accepted")
	}
	fileSet, err := runtime.createManagedFileSet(ctx, bootstrap, "acceptance", "sqlite-fs", "content")
	if err != nil {
		_ = runtime.Close()
		t.Fatalf("create file set: %v", err)
	}
	fileSet, err = runtime.addFileToManagedSet(ctx, bootstrap, fileSet.ID, fileID, fileSet.Revision)
	if err != nil {
		_ = runtime.Close()
		t.Fatalf("add file to set: %v", err)
	}
	setFiles, _, err := runtime.listFileSet(ctx, bootstrap, fileSet.ID, "", 10)
	if err != nil || len(setFiles) != 1 || setFiles[0].ID != fileID {
		_ = runtime.Close()
		t.Fatalf("list file set returned files=%+v err=%v", setFiles, err)
	}
	stagedID := uuid.NewString()
	stagedContent := []byte("temporary upload bytes")
	stagedChecksum := sha256.Sum256(stagedContent)
	if err := runtime.putStagedObject(ctx, bootstrap, stagedID, []string{"content"}, int64(len(stagedContent)), hex.EncodeToString(stagedChecksum[:]), strings.NewReader(string(stagedContent))); err != nil {
		_ = runtime.Close()
		t.Fatalf("put staged object: %v", err)
	}
	createdSession, err := runtime.createSession(ctx, bootstrapSecret, SessionPersistent)
	if err != nil {
		_ = runtime.Close()
		t.Fatalf("create credential-bound session: %v", err)
	}
	if err := runtime.Close(); err != nil {
		t.Fatal(err)
	}

	config.BootstrapSecret = bootstrapSecret
	restarted, _, err := startTestRuntime(ctx, config)
	if err != nil {
		t.Fatalf("restart SQLite+FS Core runtime: %v", err)
	}
	defer func() {
		if err := restarted.Close(); err != nil {
			t.Error(err)
		}
	}()
	persistedSession, _, err := restarted.authenticateSession(ctx, createdSession.Token)
	if err != nil {
		t.Fatalf("authenticate persisted session after restart: %v", err)
	}
	body, file, err := restarted.readFile(ctx, persistedSession, fileID)
	if err != nil {
		t.Fatalf("read persisted file after restart: %v", err)
	}
	content, err = io.ReadAll(body)
	closeErr := body.Close()
	if err != nil || closeErr != nil || string(content) != "local object bytes" || file.Size != int64(len(content)) ||
		file.ContentType != "application/octet-stream" || file.Metadata["purpose"] != "updated" {
		t.Fatalf("recovered file metadata=%+v content=%q readErr=%v closeErr=%v", file, content, err, closeErr)
	}
	rangeBody, rangedFile, err := restarted.readFileRange(ctx, persistedSession, fileID, 6, 11)
	if err != nil {
		t.Fatalf("read file range after restart: %v", err)
	}
	rangeContent, readErr := io.ReadAll(rangeBody)
	closeErr = rangeBody.Close()
	if readErr != nil || closeErr != nil || string(rangeContent) != "object" || rangedFile.ID != fileID {
		t.Fatalf("recovered range file=%+v content=%q readErr=%v closeErr=%v", rangedFile, rangeContent, readErr, closeErr)
	}
	setFiles, _, err = restarted.listFileSet(ctx, persistedSession, fileSet.ID, "", 10)
	if err != nil || len(setFiles) != 1 || setFiles[0].ID != fileID {
		t.Fatalf("recovered file set returned files=%+v err=%v", setFiles, err)
	}
	stagedBody, stagedSize, stagedDigest, err := restarted.readStagedObject(ctx, persistedSession, stagedID)
	if err != nil {
		t.Fatalf("read staged object after restart: %v", err)
	}
	stagedBytes, readErr := io.ReadAll(stagedBody)
	closeErr = stagedBody.Close()
	if readErr != nil || closeErr != nil || string(stagedBytes) != string(stagedContent) || stagedSize != int64(len(stagedContent)) || stagedDigest != hex.EncodeToString(stagedChecksum[:]) {
		t.Fatalf("recovered staged bytes=%q size=%d digest=%q readErr=%v closeErr=%v", stagedBytes, stagedSize, stagedDigest, readErr, closeErr)
	}
	if err := restarted.deleteStagedObject(ctx, persistedSession, stagedID); err != nil {
		t.Fatalf("delete recovered staged object: %v", err)
	}
}

func TestSQLiteS3RuntimeAcceptanceSurvivesRestart(t *testing.T) {
	root := t.TempDir()
	databaseDir := filepath.Join(root, "database")
	if err := os.Mkdir(databaseDir, 0700); err != nil {
		t.Fatal(err)
	}
	server := s3mock.New()
	t.Cleanup(server.Close)
	config := localStorageRuntimeConfig(filepath.Join(databaseDir, "core.db"), hostconfig.ObjectStoreConfig{
		Type: "s3",
		S3:   hostconfig.S3Config{PrivacyPolicy: "policy-and-acl", MultipartPartBytes: 5 << 20, MultipartAbortTimeout: 5_000_000_000, Endpoint: server.URL(), Region: "us-east-1", Bucket: "zubrium-core-qa-sqlite-s3", AccessKey: "test-access", SecretKey: "test-secret", PathStyle: true, AllowInsecureHTTP: true},
	})
	ctx := context.Background()
	runtime, bootstrapSecret, err := startTestRuntime(ctx, config)
	if err != nil {
		t.Fatalf("start SQLite+S3 Core runtime: %v", err)
	}
	bootstrap, err := runtime.authenticate(ctx, bootstrapSecret)
	if err != nil {
		_ = runtime.Close()
		t.Fatal(err)
	}
	if _, _, err := startTestRuntime(ctx, config); err == nil {
		_ = runtime.Close()
		t.Fatal("second SQLite+S3 runtime acquired an already open SQLite database")
	}
	content := []byte("sqlite database with S3 object")
	checksum := sha256.Sum256(content)
	fileID, err := runtime.createFileVerified(ctx, corefiles.Critical, bootstrap, uuid.NewString(), []string{"content"}, map[string]string{"backend": "s3"},
		"application/octet-stream", int64(len(content)), hex.EncodeToString(checksum[:]), strings.NewReader(string(content)))
	if err != nil {
		_ = runtime.Close()
		t.Fatalf("create S3-backed file: %v", err)
	}
	createdSession, err := runtime.createSession(ctx, bootstrapSecret, SessionPersistent)
	if err != nil {
		_ = runtime.Close()
		t.Fatal(err)
	}
	if err := runtime.Close(); err != nil {
		t.Fatal(err)
	}

	config.BootstrapSecret = bootstrapSecret
	restarted, _, err := startTestRuntime(ctx, config)
	if err != nil {
		t.Fatalf("restart SQLite+S3 Core runtime: %v", err)
	}
	defer func() {
		if err := restarted.Close(); err != nil {
			t.Error(err)
		}
	}()
	persistedSession, _, err := restarted.authenticateSession(ctx, createdSession.Token)
	if err != nil {
		t.Fatal(err)
	}
	body, file, err := restarted.readFile(ctx, persistedSession, fileID)
	if err != nil {
		t.Fatalf("read S3-backed file after restart: %v", err)
	}
	defer body.Close()
	got, err := io.ReadAll(body)
	if err != nil || string(got) != string(content) || file.Metadata["backend"] != "s3" {
		t.Fatalf("recovered S3 file=%+v content=%q err=%v", file, got, err)
	}
}

func TestSQLiteFilesystemRuntimeCoordinatorAcceptance(t *testing.T) {
	root := t.TempDir()
	databaseDir := filepath.Join(root, "database")
	objectsDir := filepath.Join(root, "objects")
	for _, path := range []string{databaseDir, objectsDir} {
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	runtime, _, err := startTestRuntime(ctx, localStorageRuntimeConfig(filepath.Join(databaseDir, "core.db"), hostconfig.ObjectStoreConfig{Type: "fs", Directory: objectsDir}))
	if err != nil {
		t.Fatalf("start SQLite+FS Core runtime: %v", err)
	}
	defer func() {
		if err := runtime.Close(); err != nil {
			t.Error(err)
		}
	}()
	for _, component := range []string{"coordinator", "engine.local"} {
		if err := runtime.Registry().Register(component); err != nil {
			t.Fatal(err)
		}
	}
	if err := runtime.startCoordinator(ctx, hostconfig.CoordinatorRuntimeConfig{
		Fingerprint: strings.Repeat("d", 64), InstanceLease: 6 * time.Second, HeartbeatInterval: time.Second,
		RetryBase: time.Second, RetryMaximum: 5 * time.Second, MaxAttempts: 2, MaxWorkflowTasks: 10,
		MaxChildrenPerTask: 2, WorkflowRetention: time.Hour, ShutdownTimeout: 5 * time.Second,
		TaskClasses: []string{"engine.local"}, Admissions: admissioncoord.UniformAdmission([]string{"engine.local"}, admissioncoord.AdmissionPolicy{Freshness: admissioncoord.FreshnessPolicy{Mode: admissioncoord.KeepUntilComplete}, Mode: admissioncoord.AllowQueued, MaxPending: 10000}), CoreAdmission: admissioncoord.AdmissionPolicy{Freshness: admissioncoord.FreshnessPolicy{Mode: admissioncoord.KeepUntilComplete}, Mode: admissioncoord.AllowQueued, MaxPending: 10000},
		Pools: []TaskPoolConfig{{ClassID: "engine.local", Enabled: true, Concurrency: 1, LeaseDuration: 4 * time.Second,
			TaskTimeout: 2 * time.Second, PollInterval: 10 * time.Millisecond,
			Executor: OperationExecutorFunc(func(context.Context, Task) (TaskOutcome, error) {
				return TaskOutcome{Result: json.RawMessage(`{"stored":true}`)}, nil
			})}},
	}); err != nil {
		t.Fatalf("start SQLite-backed Coordinator: %v", err)
	}
	if err := runtime.coordinatorStartupReady(ctx); err != nil {
		t.Fatalf("SQLite Coordinator lease did not recover: %v", err)
	}
	if err := runtime.activateCoordinator(ctx); err != nil {
		t.Fatalf("activate SQLite Coordinator: %v", err)
	}
	client, err := runtime.newWorkflowClient("engine.local")
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := client.Start(ctx, WorkflowStartRequest{
		OperationID: "persist", ContractVersion: 1, IdempotencyKey: "sqlite-runtime-coordinator",
		Payload: json.RawMessage(`{"request":"acceptance"}`),
	})
	if err != nil || !receipt.Created {
		t.Fatalf("SQLite Coordinator start receipt=%+v err=%v", receipt, err)
	}
	for {
		workflow, err := client.Get(ctx, receipt.WorkflowID)
		if err != nil {
			t.Fatalf("read SQLite Coordinator workflow: %v", err)
		}
		if workflow.State == "succeeded" {
			if string(workflow.Result) != `{"stored":true}` {
				t.Fatalf("SQLite Coordinator result=%s", workflow.Result)
			}
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("SQLite Coordinator did not persist its result: %v", ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestPostgresFilesystemRuntimeAcceptanceSurvivesRestart(t *testing.T) {
	dsn := os.Getenv("TEST_CORE_LOCAL_STORAGE_POSTGRES_DATABASE_URL")
	migrationDSN := os.Getenv("TEST_CORE_LOCAL_STORAGE_POSTGRES_MIGRATION_DATABASE_URL")
	atlas := os.Getenv("TEST_ATLAS_BINARY")
	if dsn == "" || migrationDSN == "" || atlas == "" {
		t.Skip("dedicated disposable PostgreSQL users and pinned Atlas binary are not configured")
	}
	if err := hostconfig.ValidateDatabaseURLs(dsn, migrationDSN); err != nil {
		t.Fatalf("invalid disposable PostgreSQL user pair: %v", err)
	}
	parsed, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(parsed.ConnConfig.Database, "zubrium_core_qa_local_storage_") {
		t.Fatal("refusing PostgreSQL database outside the local-storage disposable namespace")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	probe, err := pgxpool.NewWithConfig(ctx, parsed)
	if err != nil {
		t.Fatal(err)
	}
	var sessions int
	if err := probe.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid()`).Scan(&sessions); err != nil || sessions != 0 {
		probe.Close()
		t.Fatalf("refusing disposable PostgreSQL database with other sessions: count=%d err=%v", sessions, err)
	}
	var initialized bool
	if err := probe.QueryRow(ctx, `SELECT to_regclass('public.atlas_schema_revisions') IS NOT NULL OR to_regclass('access.users') IS NOT NULL OR EXISTS(SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname IN ('access','files','uploads','file_index','data','coordination'))`).Scan(&initialized); err != nil {
		probe.Close()
		t.Fatal(err)
	}
	probe.Close()
	if initialized {
		t.Fatal("refusing PostgreSQL database that already contains Core schemas")
	}

	root := t.TempDir()
	objectsDir := filepath.Join(root, "objects")
	if err := os.Mkdir(objectsDir, 0700); err != nil {
		t.Fatal(err)
	}
	config := newCoreV2TestConfig(t, dsn, migrationDSN, "", "", "", "")
	config.Database.URL = withApplicationName(t, config.Database.URL, "local-storage-postgres-fs")
	config.ObjectStore = hostconfig.ObjectStoreConfig{Type: "fs", Directory: objectsDir}
	runtime, bootstrapSecret, err := startTestRuntime(ctx, config)
	if err != nil {
		t.Fatalf("start PostgreSQL+FS Core runtime: %v", err)
	}
	bootstrap, err := runtime.authenticate(ctx, bootstrapSecret)
	if err != nil {
		_ = runtime.Close()
		t.Fatal(err)
	}
	content := []byte("PostgreSQL database with local objects")
	fileID, err := runtime.createFile(ctx, corefiles.Critical, bootstrap, uuid.NewString(), []string{"content"}, map[string]string{"backend": "fs"},
		"application/octet-stream", int64(len(content)), strings.NewReader(string(content)))
	if err != nil {
		_ = runtime.Close()
		t.Fatalf("create FS-backed file: %v", err)
	}
	createdSession, err := runtime.createSession(ctx, bootstrapSecret, SessionPersistent)
	if err != nil {
		_ = runtime.Close()
		t.Fatal(err)
	}
	if _, _, err := startTestRuntime(ctx, config); err == nil {
		_ = runtime.Close()
		t.Fatal("second PostgreSQL+FS runtime acquired an already open filesystem store")
	}
	if err := runtime.Close(); err != nil {
		t.Fatal(err)
	}

	config.BootstrapSecret = bootstrapSecret
	restarted, _, err := startTestRuntime(ctx, config)
	if err != nil {
		t.Fatalf("restart PostgreSQL+FS Core runtime: %v", err)
	}
	defer func() {
		if err := restarted.Close(); err != nil {
			t.Error(err)
		}
	}()
	persistedSession, _, err := restarted.authenticateSession(ctx, createdSession.Token)
	if err != nil {
		t.Fatal(err)
	}
	body, file, err := restarted.readFile(ctx, persistedSession, fileID)
	if err != nil {
		t.Fatalf("read FS-backed file after restart: %v", err)
	}
	defer body.Close()
	got, err := io.ReadAll(body)
	if err != nil || string(got) != string(content) || file.Metadata["backend"] != "fs" {
		t.Fatalf("recovered FS file=%+v content=%q err=%v", file, got, err)
	}
}

func localStorageRuntimeConfig(databasePath string, objectStore hostconfig.ObjectStoreConfig) hostconfig.RuntimeConfig {
	return hostconfig.RuntimeConfig{
		ExecutionProfile:  hostconfig.Full,
		ResilienceProfile: hostconfig.Standalone,
		FileReadPolicies:  map[hostconfig.FileClass]hostconfig.FileReadPolicy{hostconfig.FileCritical: {Mode: hostconfig.DrainActive, MaxLifetime: time.Minute}, hostconfig.FileRebuildable: {Mode: hostconfig.DrainActive, MaxLifetime: time.Minute}, hostconfig.FileEphemeral: {Mode: hostconfig.DrainActive, MaxLifetime: time.Minute}},
		Resources:         hostconfig.ResourceConfig{Total: 3, PinnedConnections: 1, Critical: hostconfig.ResourceLane{MaxConcurrent: 3, Reserved: 1, Queue: 32, Wait: time.Second}, Interactive: hostconfig.ResourceLane{MaxConcurrent: 3, Reserved: 1, Queue: 64, Wait: time.Second}, Background: hostconfig.ResourceLane{MaxConcurrent: 2, Queue: 16, Wait: time.Second}},
		Database:          hostconfig.DatabaseConfig{PrimaryMode: hostconfig.LocalPrimary, Type: hostconfig.DatabaseTypeSQLite, SQLitePath: databasePath, SQLiteBusyTimeout: 2 * time.Second, MaxConnections: 8},
		ObjectStore:       objectStore,
		AccessGroups:      map[string]access.Level{"content": access.LevelWrite},
		MaxMetadataBytes:  1 << 16, MaxObjectBytes: 1 << 20, MaxCachedObjectBytes: 512,
		MaintenanceInterval: time.Hour, MaintenanceTimeout: time.Second, PendingTTL: time.Hour, MaintenanceBatchSize: 10,
		EphemeralSessionCapacity: 1024, SessionRenewInterval: time.Minute, SessionIdleTTL: time.Hour, SessionAbsoluteTTL: 24 * time.Hour,
		ModuleData: ModuleDataLimits{MaxEphemeralRecords: 1024, MaxEphemeralBytes: 64 << 20, MaxPayloadBytes: 1 << 20, MaxIndexBytes: 1 << 16, MaxBatchBytes: 8 << 20, MaxPageBytes: 2 << 20,
			MaxSelectors: 16, MaxSelectorValues: 64, MaxPageSize: 100, MaxBatchOperations: 64},
	}
}

func TestSessionHandlesUseCurrentCredentialAndPermissions(t *testing.T) {
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	objects := filepath.Join(root, "objects")
	if err := os.Mkdir(objects, 0700); err != nil {
		t.Fatal(err)
	}
	cfg := localStorageRuntimeConfig(filepath.Join(root, "core.db"), hostconfig.ObjectStoreConfig{Type: "fs", Directory: objects})
	ctx := context.Background()
	rt, secret, err := startTestRuntime(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	manager, err := rt.authenticate(ctx, secret)
	if err != nil {
		t.Fatal(err)
	}
	id, credential, err := rt.createPrincipalWithAccess(ctx, manager, "Session manager", nil, true, map[string]access.Level{"content": access.LevelRead})
	if err != nil {
		t.Fatal(err)
	}
	credentials, err := rt.listCredentials(ctx, manager, id)
	if err != nil || len(credentials) != 1 {
		t.Fatalf("credentials: %v", err)
	}
	var handles []Session
	for _, mode := range []SessionMode{SessionPersistent, SessionEphemeral} {
		created, err := rt.createSession(ctx, credential, mode)
		if err != nil {
			t.Fatal(err)
		}
		handle, _, err := rt.authenticateSession(ctx, created.Token)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rt.listPrincipals(ctx, handle); err != nil {
			t.Fatal(err)
		}
		handles = append(handles, handle)
	}
	if err := rt.setPrincipalManagement(ctx, manager, id, false); err != nil {
		t.Fatal(err)
	}
	for _, handle := range handles {
		if _, err := rt.listPrincipals(ctx, handle); !errors.Is(err, ErrForbidden) {
			t.Fatalf("stale management permission: %v", err)
		}
	}
	if err := rt.revokeCredential(ctx, manager, credentials[0].ID); err != nil {
		t.Fatal(err)
	}
	for _, handle := range handles {
		if _, err := rt.currentPrincipal(ctx, handle); !errors.Is(err, ErrUnauthorized) {
			t.Fatalf("revoked credential handle: %v", err)
		}
	}
}
