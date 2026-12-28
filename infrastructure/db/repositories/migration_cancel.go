package repositories

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
)

// CancelPage first fences the cancellation against concurrent Prepare/Fence.
// If the old source was already fenced, its durable decision must be completed.
// Otherwise the source remains authoritative and only standby data is removed.
func (s MigrationStorage) CancelPage(ctx context.Context, m topology.Migration) (done, sourceFenced bool, err error) {
	source, target, err := s.resources(m)
	if err != nil || m.Phase != topology.Cancelling {
		return false, false, topology.ErrMigrationState
	}
	policy, err := s.policy(ctx, m)
	if err != nil {
		return false, false, err
	}
	sf := PartitionFences{Pool: source}
	f, err := sf.Load(ctx, migrationFence(m, m.Generation, FenceActive))
	if err != nil {
		return false, false, err
	}
	if f.State == FenceFenced && f.Generation == m.Generation && f.MigrationID == m.ID {
		return false, true, nil
	}
	if f.State == FenceCopying {
		if f.Generation != m.Generation || f.MigrationID != m.ID {
			return false, false, topology.ErrStaleMap
		}
		if err = sf.Transition(ctx, f, FenceActive, m.ID); err != nil {
			return false, false, err
		}
	} else if f.State == FenceActive {
		if f.Generation > m.Generation {
			return false, false, topology.ErrStaleMap
		}
		if f.MigrationID != m.ID || f.Generation != m.Generation {
			// Leave a tombstone so a stale Prepare cannot re-enable capture.
			tag, e := source.Exec(ctx, `UPDATE coordination.partition_fences SET generation=$1,migration_id=$2 WHERE engine_id=$3 AND namespace=$4 AND partition_id=$5 AND generation=$6 AND state=$7 AND migration_id=$8`,
				m.Generation, m.ID, m.Module, m.Namespace, int64(m.Partition), f.Generation, string(FenceActive), f.MigrationID)
			if e != nil {
				return false, false, e
			}
			if tag.RowsAffected() != 1 {
				return false, false, topology.ErrStaleMap
			}
		}
	} else {
		return false, false, topology.ErrStaleMap
	}
	// Both streams are explicit and identity-checked, including cancellation
	// before Prepare completed. The source stream holds the cleanup cursor.
	if err = s.journal(source).Open(ctx, m); err != nil {
		return false, false, err
	}
	if err = s.journal(target).Open(ctx, m); err != nil {
		return false, false, err
	}
	tf := PartitionFences{Pool: target}
	wanted := migrationFence(m, m.Generation+1, FenceStandby)
	t, err := tf.Load(ctx, wanted)
	if errors.Is(err, topology.ErrMissingMap) {
		if err = verifyEmptyPartition(ctx, target, m, policy); err != nil {
			return false, false, err
		}
		if err = tf.Provision(ctx, wanted); err != nil {
			return false, false, err
		}
		t = wanted
	} else if err == nil && t.State == FenceRetired && t.Generation <= wanted.Generation && t.MigrationID != m.ID {
		if err = verifyEmptyPartition(ctx, target, m, policy); err != nil {
			return false, false, err
		}
		tag, e := target.Exec(ctx, `UPDATE coordination.partition_fences SET generation=$1,state=$2,migration_id=$3 WHERE engine_id=$4 AND namespace=$5 AND partition_id=$6 AND generation=$7 AND state=$8 AND migration_id=$9`,
			wanted.Generation, string(FenceStandby), m.ID, m.Module, m.Namespace, int64(m.Partition), t.Generation, string(FenceRetired), t.MigrationID)
		if e != nil {
			return false, false, e
		}
		if tag.RowsAffected() != 1 {
			return false, false, topology.ErrStaleMap
		}
		t = wanted
	} else if err != nil {
		return false, false, err
	}
	if t.Generation != wanted.Generation || t.MigrationID != m.ID {
		return false, false, topology.ErrStaleMap
	}
	if t.State == FenceStandby {
		// This serializes against all target image transactions.
		if err = tf.Transition(ctx, t, FenceRetired, m.ID); err != nil {
			return false, false, err
		}
	} else if t.State != FenceRetired {
		return false, false, topology.ErrStaleMap
	}
	j := s.journal(source)
	cursor, complete, err := j.CopyProgress(ctx, m)
	if err != nil || complete {
		return complete, false, err
	}
	// The retired target cannot receive further images. Deleting a page before
	// advancing the source cursor is safe to repeat after a lost acknowledgement.
	scan := m
	scan.Source = m.Target
	scan.Target = m.Source
	scan.Generation = m.Generation + 1
	page, err := (PartitionSource{Pool: target, Shard: m.Target, MaxChangeBytes: s.MaxChangeBytes, MaxPageBytes: s.MaxPageBytes}).scan(ctx, scan, policy, cursor, s.PageRows, FenceRetired)
	if err != nil {
		return false, false, err
	}
	tx, err := target.Begin(ctx)
	if err != nil {
		return false, false, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	for _, change := range page.Changes {
		var key data.Key
		if json.Unmarshal([]byte(change.Key), &key) != nil || key.Namespace != m.Namespace {
			return false, false, topology.ErrJournal
		}
		part, e := topology.PartitionFor(policy, key)
		if e != nil || part != m.Partition {
			return false, false, topology.ErrJournal
		}
		if _, e = tx.Exec(ctx, `DELETE FROM data.records WHERE engine_id=$1 AND namespace=$2 AND scope_type=$3 AND scope_id=$4 AND record_key=$5`, m.Module, key.Namespace, key.ScopeType, key.ScopeID, key.RecordKey); e != nil {
			return false, false, e
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return false, false, err
	}
	completeValue := 0
	if page.Complete {
		completeValue = 1
	}
	tag, err := source.Exec(ctx, `UPDATE coordination.partition_streams SET copy_cursor=$1,copy_complete=$2 WHERE migration_id=$3 AND copy_cursor=$4 AND copy_complete=0`, page.Next, completeValue, m.ID, cursor)
	if err != nil {
		return false, false, err
	}
	return tag.RowsAffected() == 1 && page.Complete, false, nil
}
