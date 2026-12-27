package repositories

import (
	"context"

	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
)

// LockPlacement acquires a write lock until the caller's transaction ends.
// The caller must use the authoritative catalog pool for the transaction.
func LockPlacement(ctx context.Context, tx db.Tx, module, namespace string, generation int64) error {
	if tx == nil || generation <= 0 || !moduleIDPattern.MatchString(module) || !validModuleNamespace(namespace) {
		return topology.ErrInvalidMap
	}
	tag, err := tx.Exec(ctx, "UPDATE coordination.placements SET generation=generation WHERE engine_id=$1 AND namespace=$2 AND generation=$3", module, namespace, generation)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return topology.ErrStaleMap
	}
	return nil
}
