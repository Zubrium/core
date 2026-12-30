//go:build core_test_sources

package postgres

import (
	"context"
	"net/url"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestPostgreSQLDurabilityOnDisposableServer(t *testing.T) {
	raw, id := os.Getenv("CORE_TEST_DURABILITY_POSTGRES"), os.Getenv("CORE_TEST_DURABILITY_RUN")
	if raw == "" {
		t.Skip("disposable PostgreSQL durability server not configured")
	}
	u, err := url.Parse(raw)
	if err != nil || !regexp.MustCompile(`^[a-f0-9]{16}$`).MatchString(id) ||
		u.Hostname() != "127.0.0.1" || u.Path != "/core_qa_durability_"+id {
		t.Fatal("invalid disposable PostgreSQL target")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cfg, err := pgxpool.ParseConfig(raw)
	if err != nil {
		t.Fatal("invalid PostgreSQL configuration")
	}
	cfg.MinConns, cfg.MaxConns = 0, 1
	rawPool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer rawPool.Close()
	if err := VerifyDurability(ctx, rawPool); err != nil {
		t.Fatalf("durable primary rejected: %v", err)
	}
	defer rawPool.Exec(context.Background(), "RESET synchronous_commit")
	for _, setting := range []string{"off", "local", "remote_write"} {
		if _, err := rawPool.Exec(ctx, "SET synchronous_commit="+setting); err != nil {
			t.Fatal(err)
		}
		if err := VerifyDurability(ctx, rawPool); err == nil {
			t.Fatalf("synchronous_commit=%s accepted", setting)
		}
	}
	if _, err := rawPool.Exec(ctx, "RESET synchronous_commit"); err != nil {
		t.Fatal(err)
	}
	durable, err := OpenDurablePostgreSQL(ctx, PostgreSQLPoolConfig{
		URL: raw, MaxConnections: 1, ConnectTimeout: 5 * time.Second,
		MaxLifetime: time.Minute, MaxIdleTime: time.Minute, HealthInterval: time.Minute,
	})
	if err != nil {
		t.Fatalf("open durable pool: %v", err)
	}
	defer durable.Close()
	role := pgx.Identifier{u.User.Username()}.Sanitize()
	database := pgx.Identifier{u.Path[1:]}.Sanitize()
	if _, err := rawPool.Exec(ctx, "ALTER ROLE "+role+" IN DATABASE "+database+" SET synchronous_commit=off"); err != nil {
		t.Fatal(err)
	}
	defer rawPool.Exec(context.Background(), "ALTER ROLE "+role+" IN DATABASE "+database+" RESET synchronous_commit")
	conn, err := durable.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	physical := conn.Hijack()
	if err := physical.Close(ctx); err != nil {
		t.Fatal(err)
	}
	reconnect, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	if err := durable.Ping(reconnect); err == nil || !strings.Contains(err.Error(), "unsafe PostgreSQL durability") {
		t.Fatalf("expected unsafe replacement rejection, got %v", err)
	}

}
