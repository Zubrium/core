//go:build core_test_sources

package handlers

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	corefiles "github.com/Zubrium/core/v3/domain/files"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	hostconfig "github.com/Zubrium/core/v3/presentation/lib/config"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// The proxy only affects connections opened by this test. It never stops the
// database or changes its configuration, and closes existing streams on outage.
type outageProxy struct {
	listener    net.Listener
	upstream    string
	mu          sync.Mutex
	offline     bool
	connections map[net.Conn]struct{}
	done        chan struct{}
}

func newOutageProxy(t *testing.T, upstream string) *outageProxy {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &outageProxy{listener: listener, upstream: upstream, connections: make(map[net.Conn]struct{}), done: make(chan struct{})}
	go func() {
		defer close(p.done)
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			go p.forward(client)
		}
	}()
	t.Cleanup(func() { _ = listener.Close(); p.setOffline(true); <-p.done })
	return p
}

func (p *outageProxy) setOffline(offline bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.offline = offline
	if offline {
		for conn := range p.connections {
			_ = conn.Close()
		}
	}
}

func (p *outageProxy) forward(client net.Conn) {
	p.mu.Lock()
	if p.offline {
		p.mu.Unlock()
		_ = client.Close()
		return
	}
	upstream, err := net.DialTimeout("tcp", p.upstream, time.Second)
	if err != nil {
		p.mu.Unlock()
		_ = client.Close()
		return
	}
	p.connections[client], p.connections[upstream] = struct{}{}, struct{}{}
	p.mu.Unlock()
	defer func() {
		_ = client.Close()
		_ = upstream.Close()
		p.mu.Lock()
		delete(p.connections, client)
		delete(p.connections, upstream)
		p.mu.Unlock()
	}()
	copied := make(chan struct{})
	go func() { _, _ = io.Copy(upstream, client); _ = upstream.Close(); close(copied) }()
	_, _ = io.Copy(client, upstream)
	_ = client.Close()
	<-copied
}

func TestPostgresDatabaseOutageRecovery(t *testing.T) {
	runtimeURL, migrationURL := os.Getenv("TEST_CORE_OUTAGE_RUNTIME_DATABASE_URL"), os.Getenv("TEST_CORE_OUTAGE_MIGRATION_DATABASE_URL")
	if runtimeURL == "" && migrationURL == "" {
		t.Skip("dedicated disposable PostgreSQL outage database required")
	}
	if err := hostconfig.ValidateDatabaseURLs(runtimeURL, migrationURL); err != nil {
		t.Fatal(err)
	}
	runtime, err := url.Parse(runtimeURL)
	if err != nil {
		t.Fatal(err)
	}
	migration, err := url.Parse(migrationURL)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.Scheme != "postgres" || (runtime.Hostname() != "localhost" && runtime.Hostname() != "127.0.0.1") ||
		(runtime.Path != "/zubrium_core_qa_outage_ci" && runtime.Path != "/zubrium_core_qa_outage_race_ci") || migration.Path != runtime.Path || runtime.Port() == "" {
		t.Fatal("refusing non-dedicated PostgreSQL outage database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	probe, err := pgx.Connect(ctx, migrationURL)
	if err != nil {
		t.Fatal("connect to disposable database:", err)
	}
	var initialized bool
	var other int
	err = probe.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname IN ('access','files','data','coordination')), (SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid())`).Scan(&initialized, &other)
	_ = probe.Close(ctx)
	if err != nil || initialized || other != 0 {
		t.Fatalf("database must be empty and unused: initialized=%v other=%d err=%v", initialized, other, err)
	}
	proxy := newOutageProxy(t, runtime.Host)
	runtime.Host, migration.Host = proxy.listener.Addr().String(), proxy.listener.Addr().String()
	root := t.TempDir()
	objects := filepath.Join(root, "objects")
	if err := os.Mkdir(objects, 0700); err != nil {
		t.Fatal(err)
	}
	cfg := localStorageRuntimeConfig("", hostconfig.ObjectStoreConfig{Type: "fs", Directory: objects})
	cfg.Database = hostconfig.DatabaseConfig{PrimaryMode: hostconfig.StablePrimary, Type: hostconfig.DatabaseTypePostgres, URL: runtime.String(), MaxConnections: 8, ConnectTimeout: time.Second, MaxLifetime: time.Minute, MaxIdleTime: time.Minute, HealthInterval: 30 * time.Second}
	cfg.MigrationDatabaseURL, cfg.AtlasBinary, cfg.MigrationLockTimeout = migration.String(), os.Getenv("TEST_ATLAS_BINARY"), 20*time.Second
	rt, secret, err := startTestRuntime(ctx, cfg)
	if err != nil {
		t.Fatal("start:", err)
	}
	defer rt.Close()
	session, err := rt.createSession(ctx, secret, SessionPersistent)
	if err != nil {
		t.Fatal(err)
	}
	handle, _, err := rt.authenticateSession(ctx, session.Token)
	if err != nil {
		t.Fatal(err)
	}
	body := "durable outage fixture"
	digest := sha256.Sum256([]byte(body))
	key := uuid.NewString()
	upload := func(callCtx context.Context) (string, error) {
		return rt.createFileVerified(callCtx, corefiles.Critical, handle, key, []string{"content"}, nil, "text/plain", int64(len(body)), hex.EncodeToString(digest[:]), strings.NewReader(body))
	}
	proxy.setOffline(true)
	outageCtx, stop := context.WithTimeout(ctx, 3*time.Second)
	if _, _, err := rt.authenticateSession(outageCtx, session.Token); err == nil {
		t.Error("session authenticated during database outage")
	}
	if _, err := upload(outageCtx); err == nil {
		t.Error("upload succeeded during database outage")
	}
	stop()
	proxy.setOffline(false)
	var recovered Session
	for ctx.Err() == nil {
		attempt, stop := context.WithTimeout(ctx, 2*time.Second)
		recovered, _, err = rt.authenticateSession(attempt, session.Token)
		stop()
		if err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil {
		t.Fatal("session did not recover:", err)
	}
	handle = recovered
	id, err := upload(ctx)
	if err != nil {
		t.Fatal("upload after recovery:", err)
	}
	replay, err := upload(ctx)
	if err != nil || replay != id {
		t.Fatalf("upload replay: %v", err)
	}
	stream, _, err := rt.readFile(ctx, handle, id)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(stream)
	closeErr := stream.Close()
	if err != nil || closeErr != nil || string(data) != body {
		t.Fatalf("read after recovery: %v %v", err, closeErr)
	}
}
