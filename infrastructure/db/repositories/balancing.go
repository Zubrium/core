package repositories

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"

	"github.com/Zubrium/core/v3/domain/coordination"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
)

// A persistent admission lock outside the grammar of task classes. A transfer
// of the coordination database preserves the pause independently of audit
// retention. Permission to run does not configure or start a planner.
const balancePauseLock = "@core.partition.paused"

var ErrBalancingPaused = errors.New("automatic balancing paused")

func balancingEnabled(ctx context.Context, r streamReader) (bool, error) {
	var enabled bool
	err := r.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM coordination.admission_locks WHERE class_id=$1)`, balancePauseLock).Scan(&enabled)
	return enabled, err
}

func (c ShardCatalog) Balancing(ctx context.Context) (bool, error) {
	return balancingEnabled(ctx, c.Pool)
}

// SetBalancing orders the switch against other operators and workflow starts.
// Repeating the same command has no effect on state or audit history.
func (c ShardCatalog) SetBalancing(ctx context.Context, systemID, actor string, enabled bool) error {
	if !topology.ValidShardID(systemID) || actor == "" || len(actor) > 64 {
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
	current, err := balancingEnabled(ctx, tx)
	if err != nil {
		return err
	}
	if current == enabled {
		return tx.Commit(ctx)
	}
	action := "balance_pause"
	if enabled {
		action = "balance_resume"
		_, err = tx.Exec(ctx, `DELETE FROM coordination.admission_locks WHERE class_id=$1`, balancePauseLock)
	} else {
		_, err = tx.Exec(ctx, `INSERT INTO coordination.admission_locks(class_id) VALUES($1)`, balancePauseLock)
	}
	if err != nil {
		return err
	}
	if err = shardAudit(ctx, tx, systemID, actor, action); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// admitPartition runs only for a newly inserted workflow under the class lock.
// The workflow and audit are committed or rolled back together. The event ID
// is the workflow UUID encoded without hyphens, never the idempotency key.
func admitPartition(ctx context.Context, tx db.Tx, request coordination.WorkflowRequest) error {
	a := request.Partition
	op := request.Root.Operation
	var m topology.Migration
	if a == nil || op == nil || op.ID != coordination.PartitionOperation || op.Version != 1 ||
		json.Unmarshal(request.Root.Payload, &m) != nil || !m.Valid() || m.Phase != topology.Copying || m.Generation >= math.MaxInt64-1 {
		return coordination.ErrInvalid
	}
	if !a.Attached {
		return topology.ErrMigrationState
	}
	action := "migrate"
	if m.Automatic {
		enabled, err := balancingEnabled(ctx, tx)
		if err != nil {
			return err
		}
		if !enabled {
			return ErrBalancingPaused
		}
		action = "auto_migrate"
	}
	if err := validatePartitionMove(ctx, tx, m); err != nil {
		return err
	}
	return shardAuditEvent(ctx, tx, hex.EncodeToString(request.ID[:]), m.Target, a.Actor, action)
}
