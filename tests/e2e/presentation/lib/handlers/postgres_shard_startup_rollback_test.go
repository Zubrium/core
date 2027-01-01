//go:build core_test_sources

package handlers

import (
	"context"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/domain/access"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/presentation/lib/config"
	"github.com/jackc/pgx/v5"
)

func TestPostgresShardStartupFailureReleasesPools(t *testing.T) {
	runtimeURLs := []string{os.Getenv("CORE_TEST_STARTUP_SYSTEM_RUNTIME"), os.Getenv("CORE_TEST_STARTUP_FIRST_RUNTIME"), os.Getenv("CORE_TEST_STARTUP_SECOND_RUNTIME")}
	migrationURLs := []string{os.Getenv("CORE_TEST_STARTUP_SYSTEM_MIGRATION"), os.Getenv("CORE_TEST_STARTUP_FIRST_MIGRATION"), os.Getenv("CORE_TEST_STARTUP_SECOND_MIGRATION")}
	atlas := os.Getenv("CORE_TEST_STARTUP_ATLAS")
	if atlas == "" {
		t.Skip("disposable PostgreSQL startup controller not supplied")
	}
	namePattern := regexp.MustCompile(`^/zubrium_core_qa_startup_([a-f0-9]{16})_(system|first|second)$`)
	var runID, server string
	suffixes := []string{"system", "first", "second"}
	names := make([]string, len(runtimeURLs))
	seen := map[string]bool{}
	for i := range runtimeURLs {
		for _, raw := range []string{runtimeURLs[i], migrationURLs[i]} {
			u, err := url.Parse(raw)
			if err != nil || u.Scheme != "postgres" || u.Hostname() != "127.0.0.1" || !namePattern.MatchString(u.Path) {
				t.Fatal("disposable loopback PostgreSQL URLs required")
			}
			match := namePattern.FindStringSubmatch(u.Path)
			if runID == "" {
				runID, server = match[1], u.Host
			}
			if match[1] != runID || match[2] != suffixes[i] || u.Host != server {
				t.Fatal("databases must belong to one disposable run and server")
			}
			if names[i] != "" && names[i] != strings.TrimPrefix(u.Path, "/") {
				t.Fatal("runtime and migration databases differ")
			}
			names[i] = strings.TrimPrefix(u.Path, "/")
		}
		if seen[names[i]] {
			t.Fatal("distinct disposable databases required")
		}
		seen[names[i]] = true
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	root := t.TempDir()
	objects := filepath.Join(root, "objects")
	if err := os.Mkdir(objects, 0700); err != nil {
		t.Fatal(err)
	}
	cfg := localStorageRuntimeConfig("", config.ObjectStoreConfig{Type: "fs", Directory: objects})
	cfg.Database = config.DatabaseConfig{PrimaryMode: config.StablePrimary, Type: config.DatabaseTypePostgres, URL: runtimeURLs[0], MaxConnections: 8, ConnectTimeout: 2 * time.Second, MaxLifetime: time.Minute, MaxIdleTime: time.Minute, HealthInterval: time.Second}
	cfg.MigrationDatabaseURL, cfg.AtlasBinary, cfg.MigrationLockTimeout = migrationURLs[0], atlas, 15*time.Second
	groups := config.ShardingAccess{Monitoring: "shard_monitor", Shards: "shard_manage", Balancing: "shard_balance", Resources: "shard_resources", Coordinator: "shard_coordinator", Audit: "shard_audit"}
	for _, group := range []string{groups.Monitoring, groups.Shards, groups.Balancing, groups.Resources, groups.Coordinator, groups.Audit} {
		cfg.AccessGroups[group] = access.LevelWrite
	}
	first, second := cfg.Database, cfg.Database
	first.URL, second.URL = runtimeURLs[1], runtimeURLs[2]
	policy := topology.Placement{Strategy: topology.Hash, Partitions: 2}
	cfg.Sharding = &config.ShardingConfig{Access: groups, SystemID: "system", MaxJournalChangeBytes: 16 << 20,
		MigrationWorker: config.MigrationWorkerConfig{Concurrency: 1, PageRows: 10, PageBytes: 32 << 20, StepsPerTask: 1, LeaseDuration: 6 * time.Second, TaskTimeout: 3 * time.Second, PollInterval: time.Second},
		Shards:          []config.ShardConfig{{ID: "first", Database: first, MigrationDatabaseURL: migrationURLs[1]}, {ID: "second", Database: second, MigrationDatabaseURL: migrationURLs[2]}},
		Assignments:     []topology.Assignment{{ModuleID: "engine.test", Namespace: "records", Policy: policy, InitialOwners: []string{"system", "first"}, Initialize: true}}}
	r, _, err := startTestRuntime(ctx, cfg)
	if err == nil {
		_ = r.Close()
		t.Fatal("missing second database started")
	}
	if !strings.Contains(err.Error(), "open shard second") {
		t.Fatalf("unexpected startup failure: %v", err)
	}
	// The migration connection is the only allowed remaining session.
	admin, err := pgx.Connect(ctx, migrationURLs[0])
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	var remaining int
	for {
		err = admin.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE datname = ANY($1) AND pid <> pg_backend_pid()`, names[:2]).Scan(&remaining)
		if err != nil {
			t.Fatal(err)
		}
		if remaining == 0 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%d database sessions retained: %v", remaining, ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
	// Only the generated, validated third database is created.
	if _, err = admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{names[2]}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	if err = admin.Close(ctx); err != nil {
		t.Fatal(err)
	}
	r, _, err = startTestRuntime(ctx, cfg)
	if err != nil {
		t.Fatalf("restart after creating the second database: %v", err)
	}
	if err = r.Close(); err != nil {
		t.Fatal(err)
	}
}
