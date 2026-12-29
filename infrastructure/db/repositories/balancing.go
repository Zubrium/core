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
		if err := validateAdmissionInventory(ctx, tx, a.Inventory); err != nil {
			return err
		}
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

// Registry mutations and admission hold the same partition class lock. Static
// IDs come from the runtime configuration, and dynamic IDs from the database.
func validateAdmissionInventory(ctx context.Context, tx db.Tx, inventory *coordination.ShardInventory) error {
	if inventory == nil || len(inventory.Static) == 0 || len(inventory.Observed) == 0 {
		return topology.ErrPlacementProof
	}
	expected := make(map[string]bool)
	for _, id := range inventory.Static {
		if !topology.ValidShardID(id) || expected[id] {
			return topology.ErrPlacementProof
		}
		expected[id] = true
	}
	rows, err := tx.Query(ctx, `SELECT shard_id,state FROM coordination.shards`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var state ShardState
		if err = rows.Scan(&id, &state); err != nil {
			return err
		}
		if !topology.ValidShardID(id) || expected[id] || (state != ShardActive && state != ShardDraining && state != ShardDetached) {
			return topology.ErrPlacementProof
		}
		if state != ShardDetached {
			expected[id] = true
		}
	}
	if err = rows.Err(); err != nil {
		return err
	}
	for _, id := range inventory.Observed {
		if !expected[id] {
			return topology.ErrStaleMap
		}
		delete(expected, id)
	}
	if len(expected) != 0 {
		return topology.ErrStaleMap
	}
	return nil
}
