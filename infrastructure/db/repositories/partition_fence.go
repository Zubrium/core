package repositories

import (
	"context"
	"errors"
	"math"

	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
)

// FenceState is persisted on the physical shard, not in the catalog.
type FenceState string

const (
	FenceActive  FenceState = "active"
	FenceCopying FenceState = "copying"
	FenceFenced  FenceState = "fenced"
	FenceStandby FenceState = "standby"
	FenceRetired FenceState = "retired"
)

type LocalFence struct {
	Module, Namespace string
	Partition         uint32
	Generation        int64
	State             FenceState
	MigrationID       string
}

func (f LocalFence) valid() bool {
	if !moduleIDPattern.MatchString(f.Module) || !validModuleNamespace(f.Namespace) || f.Partition >= topology.MaxPartitions || f.Generation <= 0 || f.Generation == math.MaxInt64 {
		return false
	}
	switch f.State {
	case FenceActive:
		return f.MigrationID == "" || migrationIDPattern.MatchString(f.MigrationID)
	case FenceCopying, FenceFenced, FenceStandby, FenceRetired:
		return migrationIDPattern.MatchString(f.MigrationID)
	}
	return false
}

type PartitionFences struct{ Pool db.Pool }

// Provision is an explicit operator/bootstrap operation. It never replaces an
// existing fence, including one left behind by an interrupted migration.
func (p PartitionFences) Provision(ctx context.Context, f LocalFence) error {
	if p.Pool == nil || !f.valid() || f.State != FenceActive && f.State != FenceStandby {
		return topology.ErrMigrationState
	}
	_, err := p.Pool.Exec(ctx, `INSERT INTO coordination.partition_fences(engine_id,namespace,partition_id,generation,state,migration_id) VALUES($1,$2,$3,$4,$5,$6)`, f.Module, f.Namespace, int64(f.Partition), f.Generation, string(f.State), f.MigrationID)
	if db.IsUniqueViolation(err) {
		return topology.ErrStaleMap
	}
	return err
}

func (p PartitionFences) Load(ctx context.Context, f LocalFence) (LocalFence, error) {
	if p.Pool == nil || !f.valid() {
		return LocalFence{}, topology.ErrMigrationState
	}
	var state, id string
	err := p.Pool.QueryRow(ctx, `SELECT generation,state,migration_id FROM coordination.partition_fences WHERE engine_id=$1 AND namespace=$2 AND partition_id=$3`, f.Module, f.Namespace, int64(f.Partition)).Scan(&f.Generation, &state, &id)
	if errors.Is(err, db.ErrNoRows) {
		return LocalFence{}, topology.ErrMissingMap
	}
	if err != nil {
		return LocalFence{}, err
	}
	f.State = FenceState(state)
	f.MigrationID = id
	if !f.valid() {
		return LocalFence{}, topology.ErrMigrationState
	}
	return f, nil
}

// Lock serializes writes against fence transitions on this physical shard.
// The caller must keep tx open until its mutation and journal append commit.
func (p PartitionFences) Lock(ctx context.Context, tx db.Tx, f LocalFence) (LocalFence, error) {
	if tx == nil || !f.valid() {
		return LocalFence{}, topology.ErrMigrationState
	}
	tag, err := tx.Exec(ctx, `UPDATE coordination.partition_fences SET generation=generation+1 WHERE engine_id=$1 AND namespace=$2 AND partition_id=$3 AND generation=$4 AND (state=$5 OR state=$6)`, f.Module, f.Namespace, int64(f.Partition), f.Generation, string(FenceActive), string(FenceCopying))
	if err != nil {
		return LocalFence{}, err
	}
	if tag.RowsAffected() != 1 {
		return LocalFence{}, topology.ErrStaleMap
	}
	tag, err = tx.Exec(ctx, `UPDATE coordination.partition_fences SET generation=$1 WHERE engine_id=$2 AND namespace=$3 AND partition_id=$4 AND generation=$5`, f.Generation, f.Module, f.Namespace, int64(f.Partition), f.Generation+1)
	if err != nil {
		return LocalFence{}, err
	}
	if tag.RowsAffected() != 1 {
		return LocalFence{}, topology.ErrStaleMap
	}
	var state, id string
	if err = tx.QueryRow(ctx, `SELECT state,migration_id FROM coordination.partition_fences WHERE engine_id=$1 AND namespace=$2 AND partition_id=$3`, f.Module, f.Namespace, int64(f.Partition)).Scan(&state, &id); err != nil {
		return LocalFence{}, err
	}
	f.State = FenceState(state)
	f.MigrationID = id
	if !f.valid() {
		return LocalFence{}, topology.ErrMigrationState
	}
	return f, nil
}

// Transition is a compare-and-swap. Activating a standby requires the caller
// to have verified the authoritative catalog decision and source fence.
func (p PartitionFences) Transition(ctx context.Context, from LocalFence, to FenceState, migrationID string) error {
	if p.Pool == nil || !from.valid() || !migrationIDPattern.MatchString(migrationID) {
		return topology.ErrMigrationState
	}
	allowed := from.State == FenceActive && to == FenceCopying ||
		from.State == FenceCopying && (to == FenceFenced || to == FenceActive) ||
		from.State == FenceStandby && (to == FenceActive || to == FenceRetired) ||
		from.State == FenceFenced && to == FenceRetired
	if !allowed || from.State != FenceActive && from.MigrationID != migrationID {
		return topology.ErrMigrationState
	}
	tag, err := p.Pool.Exec(ctx, `UPDATE coordination.partition_fences SET state=$1,migration_id=$2 WHERE engine_id=$3 AND namespace=$4 AND partition_id=$5 AND generation=$6 AND state=$7 AND migration_id=$8`, string(to), migrationID, from.Module, from.Namespace, int64(from.Partition), from.Generation, string(from.State), from.MigrationID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return topology.ErrStaleMap
	}
	return nil
}
