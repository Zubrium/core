package repositories

import (
	"context"
	"errors"

	domain "github.com/Zubrium/core/v3/domain/storage"
	sqldb "github.com/Zubrium/core/v3/infrastructure/db"
	objectinfra "github.com/Zubrium/core/v3/infrastructure/storage"
	"github.com/google/uuid"
)

// fileReplicaIDs includes unconfirmed destinations so cleanup also covers
// interrupted writes. Confirmed copies are preferred for reads.
type replicaQuery interface {
	Query(context.Context, string, ...any) (sqldb.Rows, error)
}

func fileReplicaIDs(ctx context.Context, pool replicaQuery, id uuid.UUID) ([]string, error) {
	rows, err := pool.Query(ctx, `SELECT target_id FROM files.replica_targets WHERE object_id=$1 ORDER BY confirmed DESC,target_id`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func deleteFileBytes(ctx context.Context, pool replicaQuery, store ObjectWriter, replicas *objectinfra.ReplicaWriter, id uuid.UUID, key string) error {
	ids, err := fileReplicaIDs(ctx, pool, id)
	if err != nil {
		return err
	}
	if len(ids) > 0 {
		if replicas == nil {
			return errors.Join(domain.ErrUnavailable, errors.New("recorded replica targets are not configured"))
		}
		return replicas.DeleteReplicas(ctx, key, ids)
	}
	return store.Delete(ctx, key)
}
