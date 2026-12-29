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

	"github.com/Zubrium/core/v3/domain/coordination"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
	maria "github.com/Zubrium/core/v3/infrastructure/db/adapters/mariadb"
	pg "github.com/Zubrium/core/v3/infrastructure/db/adapters/postgres"
)

func shardTestURL(t *testing.T, key string) string {
	t.Helper()
	raw := os.Getenv(key)
	if raw == "" {
		t.Skip("requires dedicated disposable shard database")
	}
	u, err := url.Parse(raw)
	if err != nil || !strings.HasPrefix(strings.TrimPrefix(u.Path, "/"), "zubrium_core_qa_shard_") {
		t.Fatal("unsafe shard test database")
	}
	return raw
}
func TestPostgresPhysicalShardCatalog(t *testing.T) {
	raw := shardTestURL(t, "TEST_SHARD_POSTGRES_URL")
	ctx := t.Context()
	p, err := pg.OpenPostgreSQL(ctx, pg.PostgreSQLPoolConfig{URL: raw, MaxConnections: 6, ConnectTimeout: 5 * time.Second, MaxLifetime: time.Minute, MaxIdleTime: time.Minute, HealthInterval: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if err = pg.Migrate(ctx, p, os.Getenv("TEST_ATLAS_BINARY"), time.Minute); err != nil {
		t.Fatal(err)
	}
	testPhysicalShardCatalog(t, pg.WrapPostgreSQL(p))
}
func TestMariaPhysicalShardCatalog(t *testing.T) {
	raw := shardTestURL(t, "TEST_SHARD_MARIA_URL")
	ctx := t.Context()
	p, err := maria.OpenMariaDB(ctx, maria.MariaDBConfig{URL: raw, MaxConnections: 6, ConnectTimeout: 5 * time.Second, MaxLifetime: time.Minute, MaxIdleTime: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if err = maria.MigrateMariaDB(ctx, p, raw, os.Getenv("TEST_ATLAS_BINARY"), time.Minute); err != nil {
		t.Fatal(err)
	}
	testPhysicalShardCatalog(t, p)
}
func testPhysicalShardCatalog(t *testing.T, p db.Pool) {
	t.Helper()
	ctx := context.Background()
	id := strings.Repeat("a", 64)
	if err := VerifyShardIdentity(ctx, p, "physical", id, true); err != nil {
		t.Fatal(err)
	}
	if err := VerifyShardIdentity(ctx, p, "physical", id, false); err != nil {
		t.Fatal(err)
	}
	if err := VerifyShardIdentity(ctx, p, "other", id, false); err == nil {
		t.Fatal("wrong physical identity accepted")
	}
	c := ShardCatalog{Pool: p}
	if err := c.Register(ctx, ShardRecord{ID: "extra", Identity: id, State: ShardActive}, "actor"); err != nil {
		t.Fatal(err)
	}
	tx, err := p.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err = lockAdmission(ctx, tx, coordination.PartitionTaskClass); err != nil {
		t.Fatal(err)
	}
	if err = validateAdmissionInventory(ctx, tx, &coordination.ShardInventory{Static: []string{"system"}, Observed: []string{"system"}}); !errors.Is(err, topology.ErrStaleMap) {
		t.Fatalf("missing registered shard accepted: %v", err)
	}
	if err = validateAdmissionInventory(ctx, tx, &coordination.ShardInventory{Static: []string{"system"}, Observed: []string{"system", "extra"}}); err != nil {
		t.Fatal(err)
	}
	drained := make(chan error, 1)
	go func() { drained <- c.Drain(ctx, "extra", id, "actor") }()
	select {
	case err = <-drained:
		t.Fatalf("drain escaped admission lock: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err = <-drained; err != nil {
		t.Fatal(err)
	}
	placements := PlacementCatalog{Pool: p}
	policy := topology.Placement{Strategy: topology.Single, Partitions: 1}
	if err := placements.Create(ctx, "shard.test", "records", topology.Map{Generation: 1, Policy: policy, Owners: []string{"system"}}); err != nil {
		t.Fatal(err)
	}
	move := topology.Migration{ID: strings.Repeat("b", 64), Module: "shard.test", Namespace: "records", Generation: 1, Source: "system", Target: "extra", Phase: topology.Copying}
	if err := (MigrationCatalog{Pool: p}).Create(ctx, move); err == nil {
		t.Fatal("draining target accepted")
	}
	if err := c.Detach(ctx, "extra", id, "actor"); err != nil {
		t.Fatal(err)
	}
	entries, err := c.Audit(ctx, nil, 2)
	if err != nil || len(entries) != 2 {
		t.Fatalf("audit page %v %v", entries, err)
	}
	last := entries[len(entries)-1]
	entries, err = c.Audit(ctx, &ShardAuditCursor{AtMicroseconds: last.AtMicroseconds, ID: last.ID}, 2)
	if err != nil || len(entries) != 1 {
		t.Fatalf("audit continuation %v %v", entries, err)
	}
}
