package repositories

import (
	"context"
	"math"

	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
)

// LockPlacement acquires a write lock until the caller's transaction ends.
// The caller must use the authoritative catalog pool for the transaction.
func LockPlacement(ctx context.Context, tx db.Tx, module, namespace string, generation int64) error {
	if tx == nil || generation <= 0 || generation == math.MaxInt64 || !moduleIDPattern.MatchString(module) || !validModuleNamespace(namespace) {
		return topology.ErrInvalidMap
	}
	tag, err := tx.Exec(ctx, "UPDATE coordination.placements SET generation=generation+1 WHERE engine_id=$1 AND namespace=$2 AND generation=$3", module, namespace, generation)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return topology.ErrStaleMap
	}
	// MariaDB reports changed rows, so a no-op UPDATE cannot establish
	// whether a matching row was locked. Restore the generation while
	// retaining the transaction lock.
	restored, err := tx.Exec(ctx, "UPDATE coordination.placements SET generation=$1 WHERE engine_id=$2 AND namespace=$3 AND generation=$4", generation, module, namespace, generation+1)
	if err != nil {
		return err
	}
	if restored.RowsAffected() != 1 {
		return topology.ErrStaleMap
	}
	return nil
}
