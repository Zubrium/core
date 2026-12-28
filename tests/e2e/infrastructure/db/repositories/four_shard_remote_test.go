//go:build core_test_sources

package repositories

import (
	"context"
	"net"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/infrastructure/db"
	maria "github.com/Zubrium/core/v3/infrastructure/db/adapters/mariadb"
	postgres "github.com/Zubrium/core/v3/infrastructure/db/adapters/postgres"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Only specifically named databases on a loopback service with the test
// runtime principal may be used. An incomplete configuration fails, not skips.
func fourShardURLs(t *testing.T, dialect string) map[string]string {
	t.Helper()
	names := []string{"catalog", "one", "two", "three", "four"}
	prefix := "TEST_FOUR_SHARD_" + strings.ToUpper(dialect) + "_"
	urls := make(map[string]string, len(names))
	present := 0
	for _, name := range names {
		raw := os.Getenv(prefix + strings.ToUpper(name) + "_URL")
		if raw != "" {
			present++
		}
		urls[name] = raw
	}
	if present == 0 {
		t.Skip("requires five explicitly named disposable databases")
	}
	if present != len(names) {
		t.Fatal("incomplete disposable database configuration")
	}
	expectedScheme := "postgres"
	if dialect == "maria" {
		expectedScheme = "mariadb"
	}
	for _, name := range names {
		u, err := url.Parse(urls[name])
		if err != nil || u.Scheme != expectedScheme || u.User == nil || u.User.Username() != "shard_runtime" ||
			net.ParseIP(u.Hostname()) == nil || !net.ParseIP(u.Hostname()).IsLoopback() ||
			u.Path != "/zubrium_core_qa_shard_"+dialect+"_"+name {
			t.Fatalf("unsafe disposable database configuration for %s", name)
		}
	}
	return urls
}

func postgresFourShardPools(t *testing.T) map[string]db.Pool {
	t.Helper()
	urls := fourShardURLs(t, "pg")
	ctx := t.Context()
	pools := make(map[string]db.Pool, len(urls))
	for name, raw := range urls {
		pg, err := pgxpool.New(ctx, raw)
		if err != nil {
			t.Fatal(err)
		}
		var superuser, createDB, createRole bool
		if err = pg.QueryRow(ctx, `SELECT rolsuper,rolcreatedb,rolcreaterole FROM pg_roles WHERE rolname=current_user`).Scan(&superuser, &createDB, &createRole); err != nil || superuser || createDB || createRole {
			t.Fatalf("runtime principal has unsafe privileges: %v", err)
		}
		pool := postgres.WrapPostgreSQL(pg)
		t.Cleanup(func() { _ = pool.Close() })
		pools[name] = pool
	}
	return pools
}

func mariaFourShardPools(t *testing.T) map[string]db.Pool {
	t.Helper()
	urls := fourShardURLs(t, "maria")
	pools := make(map[string]db.Pool, len(urls))
	for name, raw := range urls {
		pool, err := maria.OpenMariaDB(context.Background(), maria.MariaDBConfig{URL: raw, MinConnections: 0, MaxConnections: 4, ConnectTimeout: 5 * time.Second, MaxLifetime: time.Minute, MaxIdleTime: time.Minute})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = pool.Close() })
		var actor string
		if err = pool.QueryRow(t.Context(), `SELECT CURRENT_USER()`).Scan(&actor); err != nil || !strings.HasPrefix(actor, "shard_runtime@") {
			t.Fatalf("unexpected runtime principal: %v", err)
		}
		pools[name] = pool
	}
	return pools
}

func TestPostgresFourShardPaginationAndOutage(t *testing.T) {
	testFourShardPaginationAndOutage(t, postgresFourShardPools(t))
}

func TestMariaFourShardPaginationAndOutage(t *testing.T) {
	testFourShardPaginationAndOutage(t, mariaFourShardPools(t))
}

func TestPostgresMigrationContinuesBeyondWorkflowTaskLimit(t *testing.T) {
	testMigrationContinuesBeyondWorkflowTaskLimit(t, postgresFourShardPools(t), func() map[string]db.Pool { return postgresFourShardPools(t) })
}

func TestMariaMigrationContinuesBeyondWorkflowTaskLimit(t *testing.T) {
	testMigrationContinuesBeyondWorkflowTaskLimit(t, mariaFourShardPools(t), func() map[string]db.Pool { return mariaFourShardPools(t) })
}

func TestPostgresWorkflowCleanupSurvivesCancellationAndRestart(t *testing.T) {
	raw := fourShardURLs(t, "pg")["catalog"]
	open := func(ctx context.Context) (db.Pool, error) {
		pg, err := pgxpool.New(ctx, raw)
		if err != nil {
			return nil, err
		}
		return postgres.WrapPostgreSQL(pg), nil
	}
	testWorkflowCleanupSurvivesCancellationAndRestart(t, open)
}

func TestMariaWorkflowCleanupSurvivesCancellationAndRestart(t *testing.T) {
	raw := fourShardURLs(t, "maria")["catalog"]
	open := func(ctx context.Context) (db.Pool, error) {
		return maria.OpenMariaDB(ctx, maria.MariaDBConfig{URL: raw, MinConnections: 0, MaxConnections: 4, ConnectTimeout: 5 * time.Second, MaxLifetime: time.Minute, MaxIdleTime: time.Minute})
	}
	testWorkflowCleanupSurvivesCancellationAndRestart(t, open)
}
