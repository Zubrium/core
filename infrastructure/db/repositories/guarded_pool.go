package repositories

import (
	"context"

	"github.com/Zubrium/core/v3/infrastructure/db"
)

// GuardedPool protects transactions when the catalog and records share a database.
// Separate databases require a local fence before ownership can be changed.
type GuardedPool struct {
	db.Pool
	Module, Namespace string
	Generation        int64
}

func (p GuardedPool) Begin(ctx context.Context) (db.Tx, error) {
	tx, err := p.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	if err = LockPlacement(ctx, tx, p.Module, p.Namespace, p.Generation); err != nil {
		_ = tx.Rollback(context.Background())
		return nil, err
	}
	return tx, nil
}
