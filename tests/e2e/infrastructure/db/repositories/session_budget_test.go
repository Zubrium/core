//go:build core_test_sources

package repositories

import (
	"context"
	"os"
	"testing"
	"time"

	db "github.com/Zubrium/core/v3/infrastructure/db"
	maria "github.com/Zubrium/core/v3/infrastructure/db/adapters/mariadb"
	"github.com/Zubrium/core/v3/tests/testsupport/sessioncheck"
)

type sessionProbe struct {
	db.Pool
	reads, writes int
	updated       int64
}
type sessionProbeTx struct {
	db.Tx
	probe *sessionProbe
}

func (p *sessionProbe) QueryRow(ctx context.Context, q string, args ...any) db.Row {
	p.reads++
	return p.Pool.QueryRow(ctx, q, args...)
}
func (p *sessionProbe) Exec(ctx context.Context, q string, args ...any) (db.CommandTag, error) {
	p.writes++
	return p.Pool.Exec(ctx, q, args...)
}
func (p *sessionProbe) Begin(ctx context.Context) (db.Tx, error) {
	tx, err := p.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return sessionProbeTx{tx, p}, nil
}
func (tx sessionProbeTx) Exec(ctx context.Context, q string, args ...any) (db.CommandTag, error) {
	tx.probe.writes++
	tag, err := tx.Tx.Exec(ctx, q, args...)
	if err == nil {
		tx.probe.updated += tag.RowsAffected()
	}
	return tag, err
}

func checkSQLSessionModes(t *testing.T, pool db.Pool) {
	t.Helper()
	sessioncheck.Run(t, func(ctx context.Context) (int, error) {
		var count int
		err := pool.QueryRow(ctx, "SELECT count(*) FROM access.sessions").Scan(&count)
		return count, err
	}, func(ctx context.Context, id string) error {
		_, err := pool.Exec(ctx, "UPDATE access.credentials SET expires_at=$1 WHERE id=$2", time.Now().Add(-time.Second), id)
		return err
	}, IdentityRepository{Pool: pool}, func(hash []byte, start time.Time) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		probe := &sessionProbe{Pool: pool}
		auth := func(at time.Time) {
			t.Helper()
			if _, err := AuthenticateSession(ctx, probe, hash, at, time.Hour, time.Minute); err != nil {
				t.Fatal(err)
			}
		}
		for i := 0; i < 100; i++ {
			auth(start.Add(59 * time.Second))
		}
		if probe.reads != 100 || probe.writes != 0 {
			t.Fatalf("before interval: reads=%d writes=%d", probe.reads, probe.writes)
		}
		for i := 0; i < 2; i++ {
			auth(start.Add(time.Minute))
			if probe.writes != 1 || probe.updated != 1 {
				t.Fatalf("at interval call %d: writes=%d rows=%d", i+1, probe.writes, probe.updated)
			}
		}
	})
}

func TestMariaDBSessionStorageModes(t *testing.T) {
	raw := os.Getenv("TEST_MARIA_SESSIONS_URL")
	if raw == "" {
		t.Skip("requires disposable MariaDB sessions database")
	}
	cfg, err := maria.MariaURLConfig(raw)
	if err != nil || cfg.Addr != "127.0.0.1:3306" || cfg.DBName != "zubrium_core_qa_sessions_ci" {
		t.Fatal("requires isolated loopback MariaDB sessions database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool, err := maria.OpenMariaDB(ctx, maria.MariaDBConfig{URL: raw, MaxConnections: 4, ConnectTimeout: 5 * time.Second, MaxLifetime: time.Minute, MaxIdleTime: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	checkSQLSessionModes(t, pool)
}
