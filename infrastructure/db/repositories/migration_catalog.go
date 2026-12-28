package repositories

import (
	"context"
	"encoding/json"
	"errors"
	"math"

	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
)

// MigrationCatalog owns durable decisions and exclusive partition claims on
// the system database. It cannot itself fence a remote source shard.
type MigrationCatalog struct{ Pool db.Pool }

func (c MigrationCatalog) Load(ctx context.Context, id string) (topology.Migration, error) {
	if c.Pool == nil || !migrationIDPattern.MatchString(id) {
		return topology.Migration{}, topology.ErrMigrationState
	}
	return readMigration(ctx, c.Pool, id)
}

func readMigration(ctx context.Context, r streamReader, id string) (topology.Migration, error) {
	var raw, phase string
	err := r.QueryRow(ctx, `SELECT descriptor,phase FROM coordination.partition_migrations WHERE migration_id=$1`, id).Scan(&raw, &phase)
	if errors.Is(err, db.ErrNoRows) {
		return topology.Migration{}, topology.ErrMigrationState
	}
	if err != nil {
		return topology.Migration{}, err
	}
	var d struct {
		Module, Namespace string
		Partition         uint32
		Generation        int64
		Source, Target    string
		Automatic         bool
	}
	if json.Unmarshal([]byte(raw), &d) != nil {
		return topology.Migration{}, topology.ErrMigrationState
	}
	m := topology.Migration{ID: id, Module: d.Module, Namespace: d.Namespace, Partition: d.Partition, Generation: d.Generation, Source: d.Source, Target: d.Target, Phase: topology.MigrationPhase(phase), Automatic: d.Automatic}
	canonical, err := streamDescriptor(m)
	if err != nil || canonical != raw {
		return topology.Migration{}, topology.ErrMigrationState
	}
	return m, nil
}

func readLockedPlacement(ctx context.Context, tx db.Tx, m topology.Migration) (topology.Map, error) {
	if err := LockPlacement(ctx, tx, m.Module, m.Namespace, m.Generation); err != nil {
		return topology.Map{}, err
	}
	var raw string
	if err := tx.QueryRow(ctx, `SELECT manifest FROM coordination.placements WHERE engine_id=$1 AND namespace=$2`, m.Module, m.Namespace).Scan(&raw); err != nil {
		return topology.Map{}, err
	}
	var v placementManifest
	if json.Unmarshal([]byte(raw), &v) != nil {
		return topology.Map{}, topology.ErrInvalidMap
	}
	result := topology.Map{Generation: m.Generation, Policy: v.Policy, Owners: v.Owners}
	canonical, err := encodePlacement(result)
	if err != nil || canonical != raw {
		return topology.Map{}, topology.ErrInvalidMap
	}
	return result, nil
}

// validatePartitionMove serializes both workflow admission and execution
// against draining a dynamic target and changes to the namespace map.
func validatePartitionMove(ctx context.Context, tx db.Tx, m topology.Migration) error {
	var targetState string
	err := tx.QueryRow(ctx, `SELECT state FROM coordination.shards WHERE shard_id=$1 FOR UPDATE`, m.Target).Scan(&targetState)
	if err != nil && !errors.Is(err, db.ErrNoRows) {
		return err
	}
	// Only dynamically registered shards have state rows.
	if err == nil && targetState != string(ShardActive) {
		return topology.ErrMigrationState
	}
	placement, err := readLockedPlacement(ctx, tx, m)
	if err != nil {
		return err
	}
	if uint64(m.Partition) >= uint64(len(placement.Owners)) || placement.Owners[m.Partition] != m.Source {
		return topology.ErrStaleMap
	}
	return nil
}

// Create claims a partition and records the migration in one transaction.
func (c MigrationCatalog) Create(ctx context.Context, m topology.Migration) error {
	raw, err := streamDescriptor(m)
	if c.Pool == nil || err != nil || m.Phase != topology.Copying || m.Generation >= math.MaxInt64-1 {
		return topology.ErrMigrationState
	}
	tx, err := c.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err = validatePartitionMove(ctx, tx, m); err != nil {
		return err
	}
	// A map generation is namespace-wide. Serialize moves within a namespace
	// until the prior claim is released so a fenced move cannot become stale
	// because another partition advanced the same generation.
	var claims int64
	if err = tx.QueryRow(ctx, `SELECT count(*) FROM coordination.partition_claims WHERE engine_id=$1 AND namespace=$2`, m.Module, m.Namespace).Scan(&claims); err != nil {
		return err
	}
	if claims != 0 {
		return topology.ErrStaleMap
	}
	_, err = tx.Exec(ctx, `INSERT INTO coordination.partition_migrations(migration_id,descriptor,phase) VALUES($1,$2,$3)`, m.ID, raw, string(m.Phase))
	if db.IsUniqueViolation(err) {
		return topology.ErrStaleMap
	}
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO coordination.partition_claims(engine_id,namespace,partition_id,migration_id) VALUES($1,$2,$3,$4)`, m.Module, m.Namespace, int64(m.Partition), m.ID)
	if db.IsUniqueViolation(err) {
		return topology.ErrStaleMap
	}
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Advance records a verified external phase. Switching is handled exclusively
// by Switch, which commits the map and phase together.
func (c MigrationCatalog) Advance(ctx context.Context, id string, from, to topology.MigrationPhase) error {
	if c.Pool == nil || !migrationIDPattern.MatchString(id) || to == topology.Switched {
		return topology.ErrMigrationState
	}
	tx, err := c.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	m, err := readMigration(ctx, tx, id)
	if err != nil {
		return err
	}
	if m.Phase != from {
		return topology.ErrStaleMap
	}
	if _, err = m.Advance(to); err != nil {
		return err
	}
	if err = updateMigrationPhase(ctx, tx, id, from, to); err != nil {
		return err
	}
	if to == topology.Finished || to == topology.Cancelled {
		tag, e := tx.Exec(ctx, `DELETE FROM coordination.partition_claims WHERE engine_id=$1 AND namespace=$2 AND partition_id=$3 AND migration_id=$4`, m.Module, m.Namespace, int64(m.Partition), id)
		if e != nil {
			return e
		}
		if tag.RowsAffected() != 1 {
			return topology.ErrStaleMap
		}
	}
	return tx.Commit(ctx)
}

func updateMigrationPhase(ctx context.Context, tx db.Tx, id string, from, to topology.MigrationPhase) error {
	tag, err := tx.Exec(ctx, `UPDATE coordination.partition_migrations SET phase=$1 WHERE migration_id=$2 AND phase=$3`, string(to), id, string(from))
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return topology.ErrStaleMap
	}
	return nil
}

// Switch commits the ownership decision. The coordinator must first verify
// the source's durable fence and the target's complete replay.
func (c MigrationCatalog) Switch(ctx context.Context, id string) error {
	if c.Pool == nil || !migrationIDPattern.MatchString(id) {
		return topology.ErrMigrationState
	}
	tx, err := c.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	m, err := readMigration(ctx, tx, id)
	if err != nil {
		return err
	}
	if m.Phase != topology.Fenced || m.Generation >= math.MaxInt64-1 {
		return topology.ErrMigrationState
	}
	placement, err := readLockedPlacement(ctx, tx, m)
	if err != nil {
		return err
	}
	if int(m.Partition) >= len(placement.Owners) || placement.Owners[m.Partition] != m.Source {
		return topology.ErrStaleMap
	}
	var claim string
	if err = tx.QueryRow(ctx, `SELECT migration_id FROM coordination.partition_claims WHERE engine_id=$1 AND namespace=$2 AND partition_id=$3`, m.Module, m.Namespace, int64(m.Partition)).Scan(&claim); err != nil {
		return err
	}
	if claim != id {
		return topology.ErrStaleMap
	}
	placement.Generation++
	placement.Owners[m.Partition] = m.Target
	raw, err := encodePlacement(placement)
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE coordination.placements SET generation=$1,manifest=$2 WHERE engine_id=$3 AND namespace=$4 AND generation=$5`, placement.Generation, raw, m.Module, m.Namespace, m.Generation)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return topology.ErrStaleMap
	}
	if err = updateMigrationPhase(ctx, tx, id, topology.Fenced, topology.Switched); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
