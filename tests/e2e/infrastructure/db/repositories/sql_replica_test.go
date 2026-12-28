//go:build core_test_sources

package repositories

import (
	"context"
	"errors"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/readrouting"
	"github.com/Zubrium/core/v3/application/resource"
	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/infrastructure/db"
	pg "github.com/Zubrium/core/v3/infrastructure/db/adapters/postgres"
)

// Requires an isolated PostgreSQL primary and streaming standby. Never use a
// production database. The test creates a schema in the named QA database.
func TestSQLReplicaStreamingConsistency(t *testing.T) {
	primaryURL, replicaURL := os.Getenv("CORE_TEST_REPLICA_PRIMARY"), os.Getenv("CORE_TEST_REPLICA_STANDBY")
	if primaryURL == "" && replicaURL == "" {
		t.Skip("disposable streaming replication endpoints not supplied")
	}
	for _, s := range []string{primaryURL, replicaURL} {
		u, e := url.Parse(s)
		if e != nil || !strings.HasPrefix(u.Path, "/core_qa_replica_") {
			t.Fatal("explicit disposable QA database required")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	open := func(url string) db.Pool {
		p, e := pg.OpenPostgreSQL(ctx, pg.PostgreSQLPoolConfig{URL: url, MaxConnections: 3, ConnectTimeout: 3 * time.Second, MaxLifetime: time.Minute, MaxIdleTime: time.Minute, HealthInterval: time.Second})
		if e != nil {
			t.Fatal("open database failed")
		}
		return pg.WrapPostgreSQL(p)
	}
	primary := open(primaryURL)
	defer primary.Close()
	standby := open(replicaURL)
	defer standby.Close()
	for _, q := range []string{
		"CREATE SCHEMA data",
		`CREATE TABLE data.records(engine_id text,namespace text,scope_type text,scope_id text,record_key text,
  payload jsonb,payload_version integer,index_data jsonb,revision bigint,expires_at timestamptz,created_at timestamptz,updated_at timestamptz)`,
		`INSERT INTO data.records VALUES ('test','items','scope','one','key','{"n":1}',1,'{}',1,NULL,now(),now())`,
	} {
		if _, e := primary.Exec(ctx, q); e != nil {
			t.Fatal("initialize QA schema failed", e)
		}
	}
	replica := &SQLReplica{Dialect: "postgres", Timeout: 2 * time.Second, Open: func(context.Context) (db.Pool, error) { return standby, nil }}
	defer replica.Close()
	key := data.Key{Namespace: "items", ScopeType: "scope", ScopeID: "one", RecordKey: "key"}
	for {
		_, _, e := replica.Read(ctx, "test", key)
		if e == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("standby did not catch up", e)
		}
		time.Sleep(50 * time.Millisecond)
	}
	lane := resource.Lane{MaxConcurrent: 1, Reserved: 1, Queue: 0, Wait: time.Second}
	budget, e := resource.New(resource.Config{Total: 3, Critical: lane, Interactive: lane, Background: lane})
	if e != nil {
		t.Fatal(e)
	}
	defer budget.Close()
	router, e := readrouting.New([]readrouting.Replica{replica}, budget)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = standby.Exec(ctx, "SELECT pg_wal_replay_pause()"); e != nil {
		t.Fatal(e)
	}
	defer func() { _, _ = standby.Exec(context.Background(), "SELECT pg_wal_replay_resume()") }()
	if _, e = primary.Exec(ctx, "UPDATE data.records SET revision=2,updated_at=now()"); e != nil {
		t.Fatal(e)
	}
	primaryReads := 0
	readPrimary := func(context.Context, string, data.Key) (data.Record, error) {
		primaryReads++
		return data.Record{Revision: "p:2"}, nil
	}
	rec, e := router.Read(ctx, data.ReadPolicy{Mode: data.ReadYourWrites, MinimumRevision: "p:2"}, "test", key, readPrimary)
	if e != nil || rec.Revision != "p:2" || primaryReads != 1 {
		t.Fatalf("stale replica was used: %+v %v", rec, e)
	}
	rec, e = router.Read(ctx, data.ReadPolicy{Mode: data.ReadYourWrites, MinimumRevision: "p:1"}, "test", key, readPrimary)
	if e != nil || rec.Revision != "p:1" || primaryReads != 1 {
		t.Fatalf("eligible replica not used: %+v %v", rec, e)
	}
	wrong := &SQLReplica{Dialect: "postgres", Timeout: time.Second, Open: func(context.Context) (db.Pool, error) { return primary, nil }}
	_, _, e = wrong.Read(ctx, "test", key)
	if !errors.Is(e, readrouting.ErrPolicy) {
		t.Fatalf("primary accepted as replica: %v", e)
	}
}
