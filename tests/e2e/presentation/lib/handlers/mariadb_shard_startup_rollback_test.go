//go:build core_test_sources

package handlers

import (
	"context"
	"database/sql"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/domain/access"
	"github.com/Zubrium/core/v3/domain/topology"
	maria "github.com/Zubrium/core/v3/infrastructure/db/adapters/mariadb"
	"github.com/Zubrium/core/v3/presentation/lib/config"
)

// Initialize only the validated disposable database, then grant table-level
// runtime access exactly as the production permission validator requires.
func initializeMariaStartupDB(t *testing.T, ctx context.Context, admin *sql.DB, name, user, migrationURL, atlas string) {
	t.Helper()
	pool, err := maria.OpenMariaDB(ctx, maria.MariaDBConfig{URL: migrationURL, MaxConnections: 2,
		ConnectTimeout: 2 * time.Second, MaxLifetime: time.Minute, MaxIdleTime: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	err = maria.MigrateMariaDB(ctx, pool, migrationURL, atlas, 15*time.Second)
	closeErr := pool.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("initialize disposable database: %v, close: %v", err, closeErr)
	}
	rows, err := admin.QueryContext(ctx, "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = ?", name)
	if err != nil {
		t.Fatal(err)
	}
	var tables []string
	for rows.Next() {
		var table string
		if err := rows.Scan(&table); err != nil || !regexp.MustCompile(`^[a-z][a-z0-9_]*$`).MatchString(table) {
			_ = rows.Close()
			t.Fatal("invalid disposable table")
		}
		tables = append(tables, table)
	}
	err = rows.Err()
	_ = rows.Close()
	if err != nil || len(tables) == 0 {
		t.Fatalf("inspect disposable tables: %v", err)
	}
	for _, table := range tables {
		privileges := "SELECT, INSERT, UPDATE, DELETE"
		if table == "atlas_schema_revisions" || table == "core_schema_state" || table == "coordination_transfer_state" {
			privileges = "SELECT"
		}
		if _, err := admin.ExecContext(ctx, "GRANT "+privileges+" ON `"+name+"`.`"+table+"` TO '"+user+"'@'%'"); err != nil {
			t.Fatal(err)
		}
	}
}

func TestMariaDBShardStartupFailureReleasesPools(t *testing.T) {
	runtimeURLs := []string{os.Getenv("CORE_TEST_STARTUP_SYSTEM_RUNTIME"), os.Getenv("CORE_TEST_STARTUP_FIRST_RUNTIME"), os.Getenv("CORE_TEST_STARTUP_SECOND_RUNTIME")}
	migrationURLs := []string{os.Getenv("CORE_TEST_STARTUP_SYSTEM_MIGRATION"), os.Getenv("CORE_TEST_STARTUP_FIRST_MIGRATION"), os.Getenv("CORE_TEST_STARTUP_SECOND_MIGRATION")}
	atlas := os.Getenv("CORE_TEST_STARTUP_ATLAS")
	if atlas == "" {
		t.Skip("disposable MariaDB startup controller not supplied")
	}
	pattern := regexp.MustCompile(`^/zubrium_core_qa_startup_([a-f0-9]{16})_(system|first|second)$`)
	var runID, server string
	suffixes := []string{"system", "first", "second"}
	names := make([]string, len(runtimeURLs))
	for i := range runtimeURLs {
		if err := maria.ValidateMariaDBURLs(runtimeURLs[i], migrationURLs[i]); err != nil {
			t.Fatal("invalid disposable MariaDB credentials")
		}
		for _, raw := range []string{runtimeURLs[i], migrationURLs[i]} {
			u, err := url.Parse(raw)
			if err != nil || u.Scheme != "mariadb" || u.Hostname() != "127.0.0.1" || !pattern.MatchString(u.Path) {
				t.Fatal("disposable loopback MariaDB URLs required")
			}
			match := pattern.FindStringSubmatch(u.Path)
			if runID == "" {
				runID, server = match[1], u.Host
			}
			if match[1] != runID || match[2] != suffixes[i] || u.Host != server {
				t.Fatal("databases must belong to one disposable run and server")
			}
			names[i] = strings.TrimPrefix(u.Path, "/")
		}
		u, _ := url.Parse(runtimeURLs[i])
		if u.User.Username() != "core_runtime_"+suffixes[i] {
			t.Fatal("distinct scoped runtime users required")
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	adminConfig, err := maria.MariaURLConfig(migrationURLs[0])
	if err != nil {
		t.Fatal(err)
	}
	admin, err := sql.Open("mysql", adminConfig.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	initializeMariaStartupDB(t, ctx, admin, names[0], "core_runtime_system", migrationURLs[0], atlas)
	initializeMariaStartupDB(t, ctx, admin, names[1], "core_runtime_first", migrationURLs[1], atlas)
	root := t.TempDir()
	objects := filepath.Join(root, "objects")
	if err := os.Mkdir(objects, 0700); err != nil {
		t.Fatal(err)
	}
	cfg := localStorageRuntimeConfig("", config.ObjectStoreConfig{Type: "fs", Directory: objects})
	cfg.Database = config.DatabaseConfig{PrimaryMode: config.StablePrimary, Type: config.DatabaseTypeMariaDB, URL: runtimeURLs[0], MaxConnections: 8, ConnectTimeout: 2 * time.Second, MaxLifetime: time.Minute, MaxIdleTime: time.Minute}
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
	var remaining int
	for {
		err = admin.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE DB IN (?, ?) AND ID <> CONNECTION_ID()", names[0], names[1]).Scan(&remaining)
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
	if _, err = admin.ExecContext(ctx, "CREATE DATABASE `"+names[2]+"` CHARACTER SET utf8mb4 COLLATE utf8mb4_bin"); err != nil {
		t.Fatal(err)
	}
	initializeMariaStartupDB(t, ctx, admin, names[2], "core_runtime_second", migrationURLs[2], atlas)
	if err = admin.Close(); err != nil {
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
