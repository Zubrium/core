package repositories

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/Zubrium/core/v3/domain/coordination"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
)

type ShardState string

const (
	ShardActive   ShardState = "active"
	ShardDraining ShardState = "draining"
	ShardDetached ShardState = "detached"
)

type ShardRecord struct {
	ID       string     `json:"id"`
	Identity string     `json:"-"`
	State    ShardState `json:"state"`
}
type ShardCatalog struct{ Pool db.Pool }

func (c ShardCatalog) List(ctx context.Context) ([]ShardRecord, error) {
	rows, err := c.Pool.Query(ctx, `SELECT shard_id,identity,state FROM coordination.shards ORDER BY shard_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ShardRecord
	for rows.Next() {
		var r ShardRecord
		if err = rows.Scan(&r.ID, &r.Identity, &r.State); err != nil {
			return nil, err
		}
		if !topology.ValidShardID(r.ID) || len(r.Identity) != 64 || (r.State != ShardActive && r.State != ShardDraining && r.State != ShardDetached) {
			return nil, topology.ErrPlacementProof
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
func shardAudit(ctx context.Context, tx db.Tx, id, actor, action string) error {
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return err
	}
	return shardAuditEvent(ctx, tx, hex.EncodeToString(random[:]), id, actor, action)
}

func shardAuditEvent(ctx context.Context, tx db.Tx, event, id, actor, action string) error {
	if actor == "" || len(actor) > 64 {
		return topology.ErrPlacementProof
	}
	_, err := tx.Exec(ctx, `INSERT INTO coordination.shard_audit(event_id,shard_id,actor_id,action,at_us) VALUES($1,$2,$3,$4,$5)`, event, id, actor, action, time.Now().UTC().UnixMicro())
	return err
}
func (c ShardCatalog) Register(ctx context.Context, r ShardRecord, actor string) error {
	return c.register(ctx, r, actor, nil)
}

// RegisterBalanced admits a provisioned shard only while the observed inventory
// is current and automatic balancing is enabled.
func (c ShardCatalog) RegisterBalanced(ctx context.Context, r ShardRecord, actor string, inventory *coordination.ShardInventory) error {
	if inventory == nil {
		return topology.ErrPlacementProof
	}
	return c.register(ctx, r, actor, inventory)
}

func (c ShardCatalog) register(ctx context.Context, r ShardRecord, actor string, inventory *coordination.ShardInventory) error {
	if !topology.ValidShardID(r.ID) || len(r.Identity) != 64 || r.State != ShardActive {
		return topology.ErrPlacementProof
	}
	tx, err := c.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err = lockAdmission(ctx, tx, coordination.PartitionTaskClass); err != nil {
		return err
	}
	if inventory != nil {
		if err = validateAdmissionInventory(ctx, tx, inventory); err != nil {
			return err
		}
		enabled, checkErr := balancingEnabled(ctx, tx)
		if checkErr != nil {
			return checkErr
		}
		if !enabled {
			return ErrBalancingPaused
		}
	}
	_, err = tx.Exec(ctx, `INSERT INTO coordination.shards(shard_id,identity,state) VALUES($1,$2,$3)`, r.ID, r.Identity, string(r.State))
	if err != nil {
		return err
	}
	if err = shardAudit(ctx, tx, r.ID, actor, "register"); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
func (c ShardCatalog) Drain(ctx context.Context, id, identity, actor string) error {
	tx, err := c.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err = lockAdmission(ctx, tx, coordination.PartitionTaskClass); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE coordination.shards SET state='draining' WHERE shard_id=$1 AND identity=$2 AND state='active'`, id, identity)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return topology.ErrPlacementProof
	}
	if err = shardAudit(ctx, tx, id, actor, "drain"); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// ShardPools is shared by migration workers and the runtime shard manager.
type ShardPools struct {
	mu    sync.RWMutex
	pools map[string]db.Pool
}

func NewShardPools(pools map[string]db.Pool) *ShardPools {
	s := &ShardPools{pools: make(map[string]db.Pool, len(pools))}
	for id, p := range pools {
		s.pools[id] = p
	}
	return s
}
func (s *ShardPools) Get(id string) db.Pool {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.pools[id]
}
func (s *ShardPools) Add(id string, p db.Pool) error {
	if s == nil || p == nil {
		return errors.New("invalid shard pool")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pools[id] != nil {
		return errors.New("shard already open")
	}
	s.pools[id] = p
	return nil
}

func (s *ShardPools) Remove(id string) { s.mu.Lock(); defer s.mu.Unlock(); delete(s.pools, id) }

// Detach retains the resource identity as a tombstone. No physical data is deleted.
func (c ShardCatalog) Detach(ctx context.Context, id, identity, actor string) error {
	tx, err := c.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err = lockAdmission(ctx, tx, coordination.PartitionTaskClass); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE coordination.shards SET state=state WHERE shard_id=$1 AND identity=$2 AND state='draining'`, id, identity)
	if err != nil {
		return err
	}
	var state string
	if err = tx.QueryRow(ctx, `SELECT state FROM coordination.shards WHERE shard_id=$1 AND identity=$2`, id, identity).Scan(&state); err != nil || state != string(ShardDraining) {
		return topology.ErrPlacementProof
	}
	var claims int64
	if err = tx.QueryRow(ctx, `SELECT count(*) FROM coordination.partition_claims`).Scan(&claims); err != nil {
		return err
	}
	if claims != 0 {
		return topology.ErrStaleMap
	}
	rows, err := tx.Query(ctx, `SELECT manifest FROM coordination.placements`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var raw string
		if err = rows.Scan(&raw); err != nil {
			rows.Close()
			return err
		}
		var manifest placementManifest
		if json.Unmarshal([]byte(raw), &manifest) != nil {
			rows.Close()
			return topology.ErrInvalidMap
		}
		for _, owner := range manifest.Owners {
			if owner == id {
				rows.Close()
				return topology.ErrStaleMap
			}
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE coordination.shards SET state='detached' WHERE shard_id=$1 AND identity=$2 AND state='draining'`, id, identity)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return topology.ErrStaleMap
	}
	if err = shardAudit(ctx, tx, id, actor, "detach"); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// VerifyShardIdentity binds a prepared physical database to its catalog ID.
// A new binding is permitted only on an otherwise empty Core database.
func VerifyShardIdentity(ctx context.Context, pool db.Pool, id, identity string, claim bool) error {
	if pool == nil || !topology.ValidShardID(id) || len(identity) != 64 {
		return topology.ErrPlacementProof
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	var existingID, existingIdentity string
	err = tx.QueryRow(ctx, `SELECT shard_id,identity FROM coordination.shard_identity WHERE singleton=true`).Scan(&existingID, &existingIdentity)
	if err == nil {
		if existingID != id || existingIdentity != identity {
			return topology.ErrPlacementProof
		}
		return tx.Commit(ctx)
	}
	if !errors.Is(err, db.ErrNoRows) || !claim {
		return topology.ErrPlacementProof
	}
	// These are the mutable Core tables. Atlas history, schema seals and the
	// revision allocator are intentionally excluded.
	tables := []string{"access.users", "access.bootstrap", "access.credentials", "access.sessions", "access.groups", "access.grants",
		"files.objects", "files.memberships", "files.block_manifests", "files.replica_targets", "uploads.requests", "uploads.staged",
		"file_index.sets", "file_index.members", "data.records", "coordination.runtime", "coordination.instances", "coordination.workflows",
		"coordination.tasks", "coordination.dependencies", "coordination.placements", "coordination.partition_streams",
		"coordination.partition_journal", "coordination.partition_fences", "coordination.partition_migrations",
		"coordination.partition_claims", "coordination.admission_locks", "coordination.shards", "coordination.shard_audit"}
	for _, table := range tables {
		var occupied bool
		if err = tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM "+table+")").Scan(&occupied); err != nil {
			return err
		}
		if occupied {
			return topology.ErrPlacementProof
		}
	}
	_, err = tx.Exec(ctx, `INSERT INTO coordination.shard_identity(singleton,shard_id,identity) VALUES(true,$1,$2)`, id, identity)
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

type ShardAuditEntry struct {
	ID             string `json:"id"`
	Shard          string `json:"shard"`
	Actor          string `json:"actor"`
	Action         string `json:"action"`
	AtMicroseconds int64  `json:"at_us"`
}
type ShardAuditCursor struct {
	AtMicroseconds int64
	ID             string
}

// Audit returns a bounded page in descending timestamp and ID order.
func (c ShardCatalog) Audit(ctx context.Context, before *ShardAuditCursor, limit int) ([]ShardAuditEntry, error) {
	if limit < 1 || limit > 100 {
		return nil, topology.ErrPlacementProof
	}
	query := `SELECT event_id,shard_id,actor_id,action,at_us FROM coordination.shard_audit`
	var rows db.Rows
	var err error
	if before == nil {
		rows, err = c.Pool.Query(ctx, query+` ORDER BY at_us DESC,event_id DESC LIMIT $1`, limit)
	} else {
		if before.AtMicroseconds <= 0 || len(before.ID) != 32 {
			return nil, topology.ErrPlacementProof
		}
		rows, err = c.Pool.Query(ctx, query+` WHERE at_us<$1 OR (at_us=$1 AND event_id<$2) ORDER BY at_us DESC,event_id DESC LIMIT $3`, before.AtMicroseconds, before.ID, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]ShardAuditEntry, 0)
	for rows.Next() {
		var e ShardAuditEntry
		if err = rows.Scan(&e.ID, &e.Shard, &e.Actor, &e.Action, &e.AtMicroseconds); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}
