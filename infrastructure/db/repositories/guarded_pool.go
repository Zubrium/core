package repositories

import (
	"context"
	"github.com/Zubrium/core/v3/domain/data"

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

// Exec runs single-statement mutations under the same generation lock.
func (p GuardedPool) Exec(ctx context.Context, query string, args ...any) (db.CommandTag, error) {
	tx, err := p.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	tag, err := tx.Exec(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return tag, nil
}

// BindPlacement creates a repository for one catalog generation.
type ColocatedRepository struct{ ModuleDataRepository }

func (r ColocatedRepository) BindPlacement(module, namespace string, generation int64) data.Repository {
	return ModuleDataRepository{Pool: GuardedPool{Pool: r.Pool, Module: module, Namespace: namespace, Generation: generation}}
}
