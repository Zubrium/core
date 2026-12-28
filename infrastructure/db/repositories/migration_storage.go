package repositories

import (
	"context"
	"encoding/json"
	"errors"
	"math"

	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
)

// MigrationStorage connects the durable catalog to physical shard steps.
// Shards are explicitly configured pools belonging to the same SQL dialect.
type MigrationStorage struct {
	Catalog                                MigrationCatalog
	Shards                                 *ShardPools
	MaxChangeBytes, MaxPageBytes, PageRows int
}

func (s MigrationStorage) resources(m topology.Migration) (db.Pool, db.Pool, error) {
	source, target := s.Shards.Get(m.Source), s.Shards.Get(m.Target)
	if !m.Valid() || m.Generation >= math.MaxInt64-1 || s.Catalog.Pool == nil || source == nil || target == nil || s.MaxChangeBytes <= 0 || s.MaxPageBytes < s.MaxChangeBytes || s.PageRows < 1 || s.PageRows > 1000 {
		return nil, nil, topology.ErrMigrationState
	}
	return source, target, nil
}
func (s MigrationStorage) journal(pool db.Pool) PartitionJournal {
	return PartitionJournal{Pool: pool, MaxChangeBytes: s.MaxChangeBytes}
}
func migrationFence(m topology.Migration, generation int64, state FenceState) LocalFence {
	return LocalFence{Module: m.Module, Namespace: m.Namespace, Partition: m.Partition, Generation: generation, State: state, MigrationID: m.ID}
}
func (s MigrationStorage) policy(ctx context.Context, m topology.Migration) (topology.Placement, error) {
	placement, err := (PlacementCatalog{Pool: s.Catalog.Pool}).Load(ctx, m.Module, m.Namespace)
	if err != nil {
		return topology.Placement{}, err
	}
	if _, err = m.Recovery(placement); err != nil {
		return topology.Placement{}, err
	}
	return placement.Policy, nil
}

// A new standby must not silently overwrite orphaned records on the target.
func verifyEmptyPartition(ctx context.Context, pool db.Pool, m topology.Migration, p topology.Placement) error {
	rows, err := pool.Query(ctx, `SELECT scope_type,scope_id,record_key FROM data.records WHERE engine_id=$1 AND namespace=$2`, m.Module, m.Namespace)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		k := data.Key{Namespace: m.Namespace}
		if err = rows.Scan(&k.ScopeType, &k.ScopeID, &k.RecordKey); err != nil {
			return err
		}
		part, e := topology.PartitionFor(p, k)
		if e != nil {
			return e
		}
		if part == m.Partition {
			return topology.ErrMigrationState
		}
	}
	return rows.Err()
}

func (s MigrationStorage) Prepare(ctx context.Context, m topology.Migration) error {
	source, target, err := s.resources(m)
	if err != nil {
		return err
	}
	if m.Phase != topology.Copying {
		return topology.ErrMigrationState
	}
	policy, err := s.policy(ctx, m)
	if err != nil {
		return err
	}
	sj, tj := s.journal(source), s.journal(target)
	if err = sj.Open(ctx, m); err != nil {
		return err
	}
	if err = tj.Open(ctx, m); err != nil {
		return err
	}
	tf := PartitionFences{Pool: target}
	wanted := migrationFence(m, m.Generation+1, FenceStandby)
	existing, err := tf.Load(ctx, wanted)
	if errors.Is(err, topology.ErrMissingMap) {
		if err = verifyEmptyPartition(ctx, target, m, policy); err != nil {
			return err
		}
		err = tf.Provision(ctx, wanted)
		if errors.Is(err, topology.ErrStaleMap) {
			err = nil
		}
		if err == nil {
			existing, err = tf.Load(ctx, wanted)
		}
	} else if err == nil && existing.State == FenceRetired && existing.Generation <= wanted.Generation && existing.MigrationID != m.ID {
		// Retired means the previous owner completed physical cleanup.
		if err = verifyEmptyPartition(ctx, target, m, policy); err != nil {
			return err
		}
		tag, e := target.Exec(ctx, `UPDATE coordination.partition_fences SET generation=$1,state=$2,migration_id=$3 WHERE engine_id=$4 AND namespace=$5 AND partition_id=$6 AND generation=$7 AND state=$8 AND migration_id=$9`,
			wanted.Generation, string(FenceStandby), m.ID, m.Module, m.Namespace, int64(m.Partition), existing.Generation, string(FenceRetired), existing.MigrationID)
		if e != nil {
			return e
		}
		if tag.RowsAffected() != 1 {
			return topology.ErrStaleMap
		}
		existing, err = tf.Load(ctx, wanted)
	}
	if err != nil {
		return err
	}
	if existing.Generation != wanted.Generation || existing.State != FenceStandby || existing.MigrationID != m.ID {
		return topology.ErrStaleMap
	}
	sf := PartitionFences{Pool: source}
	f, err := sf.Load(ctx, migrationFence(m, m.Generation, FenceActive))
	if err != nil {
		return err
	}
	if f.State == FenceCopying || f.State == FenceFenced {
		if f.Generation != m.Generation || f.MigrationID != m.ID {
			return topology.ErrStaleMap
		}
		return nil
	}
	if f.State != FenceActive || f.Generation > m.Generation || f.MigrationID == m.ID {
		return topology.ErrStaleMap
	}
	// Rebase an unchanged partition to the current namespace generation while
	// starting capture. An older routing snapshot then fails closed.
	tag, err := source.Exec(ctx, `UPDATE coordination.partition_fences SET generation=$1,state=$2,migration_id=$3 WHERE engine_id=$4 AND namespace=$5 AND partition_id=$6 AND generation=$7 AND state=$8 AND migration_id=$9`,
		m.Generation, string(FenceCopying), m.ID, m.Module, m.Namespace, int64(m.Partition), f.Generation, string(FenceActive), f.MigrationID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return topology.ErrStaleMap
	}
	return nil
}

func (s MigrationStorage) CopyPage(ctx context.Context, m topology.Migration) (bool, error) {
	source, target, err := s.resources(m)
	if err != nil {
		return false, err
	}
	p, err := s.policy(ctx, m)
	if err != nil {
		return false, err
	}
	f, err := (PartitionFences{Pool: target}).Load(ctx, migrationFence(m, m.Generation+1, FenceStandby))
	if err != nil {
		return false, err
	}
	if f.State != FenceStandby || f.Generation != m.Generation+1 || f.MigrationID != m.ID {
		return false, topology.ErrStaleMap
	}
	j := s.journal(target)
	cursor, done, err := j.CopyProgress(ctx, m)
	if err != nil || done {
		return done, err
	}
	page, err := (PartitionSource{Pool: source, Shard: m.Source, MaxChangeBytes: s.MaxChangeBytes, MaxPageBytes: s.MaxPageBytes}).Page(ctx, m, p, cursor, s.PageRows)
	if err != nil {
		return false, err
	}
	ok, err := CopyJournalPage(ctx, j, m, PartitionImageApplier{Migration: m, Policy: p, Shard: m.Target}, cursor, page, s.MaxPageBytes)
	if err != nil || !ok {
		return false, err
	}
	return page.Complete, nil
}

func (s MigrationStorage) Fence(ctx context.Context, m topology.Migration) error {
	source, target, err := s.resources(m)
	if err != nil {
		return err
	}
	_, done, err := s.journal(target).CopyProgress(ctx, m)
	if err != nil {
		return err
	}
	if !done {
		return topology.ErrMigrationState
	}
	fences := PartitionFences{Pool: source}
	f, err := fences.Load(ctx, migrationFence(m, m.Generation, FenceActive))
	if err != nil {
		return err
	}
	if f.Generation != m.Generation || f.MigrationID != m.ID {
		return topology.ErrStaleMap
	}
	if f.State == FenceFenced {
		return nil
	}
	if f.State != FenceCopying {
		return topology.ErrStaleMap
	}
	return fences.Transition(ctx, f, FenceFenced, m.ID)
}

func (s MigrationStorage) fencedSequence(ctx context.Context, m topology.Migration, source db.Pool) (int64, error) {
	f, err := (PartitionFences{Pool: source}).Load(ctx, migrationFence(m, m.Generation, FenceActive))
	if err != nil {
		return 0, err
	}
	if f.Generation != m.Generation || f.State != FenceFenced || f.MigrationID != m.ID {
		return 0, topology.ErrStaleMap
	}
	var seq int64
	if err = source.QueryRow(ctx, `SELECT last_sequence FROM coordination.partition_streams WHERE migration_id=$1`, m.ID).Scan(&seq); err != nil {
		return 0, err
	}
	if seq < 0 {
		return 0, topology.ErrJournal
	}
	return seq, nil
}

func (s MigrationStorage) ReplayPage(ctx context.Context, m topology.Migration) (bool, error) {
	source, target, err := s.resources(m)
	if err != nil {
		return false, err
	}
	p, err := s.policy(ctx, m)
	if err != nil {
		return false, err
	}
	last, err := s.fencedSequence(ctx, m, source)
	if err != nil {
		return false, err
	}
	j := s.journal(target)
	applier := PartitionImageApplier{Migration: m, Policy: p, Shard: m.Target}
	replay := ReplayJournal{Journal: j, Migration: m, ApplyChange: applier.Apply}
	cursor, err := replay.Cursor(ctx, m.ID)
	if err != nil {
		return false, err
	}
	if cursor > last {
		return false, topology.ErrJournal
	}
	if cursor == last {
		return true, nil
	}
	changes, err := s.journal(source).Read(ctx, m, cursor, s.PageRows)
	if err != nil {
		return false, err
	}
	next, err := topology.ValidateChanges(cursor, changes)
	if err != nil || next <= cursor || next > last {
		return false, topology.ErrJournal
	}
	ok, err := replay.Apply(ctx, m.ID, cursor, changes)
	if err != nil || !ok {
		return false, err
	}
	return next == last, nil
}

func (s MigrationStorage) VerifySwitch(ctx context.Context, m topology.Migration) error {
	source, target, err := s.resources(m)
	if err != nil {
		return err
	}
	if _, err = s.policy(ctx, m); err != nil {
		return err
	}
	last, err := s.fencedSequence(ctx, m, source)
	if err != nil {
		return err
	}
	j := s.journal(target)
	_, done, err := j.CopyProgress(ctx, m)
	if err != nil {
		return err
	}
	if !done {
		return topology.ErrMigrationState
	}
	cursor, err := (ReplayJournal{Journal: j, Migration: m}).Cursor(ctx, m.ID)
	if err != nil {
		return err
	}
	if cursor != last {
		return topology.ErrJournal
	}
	f, err := (PartitionFences{Pool: target}).Load(ctx, migrationFence(m, m.Generation+1, FenceStandby))
	if err != nil {
		return err
	}
	if f.State != FenceStandby || f.Generation != m.Generation+1 || f.MigrationID != m.ID {
		return topology.ErrStaleMap
	}
	return nil
}

func (s MigrationStorage) Activate(ctx context.Context, m topology.Migration) error {
	source, target, err := s.resources(m)
	if err != nil {
		return err
	}
	if m.Phase != topology.Switched {
		return topology.ErrMigrationState
	}
	if _, err = s.policy(ctx, m); err != nil {
		return err
	}
	if _, err = s.fencedSequence(ctx, m, source); err != nil {
		return err
	}
	fences := PartitionFences{Pool: target}
	f, err := fences.Load(ctx, migrationFence(m, m.Generation+1, FenceStandby))
	if err != nil {
		return err
	}
	if f.Generation != m.Generation+1 || f.MigrationID != m.ID {
		return topology.ErrStaleMap
	}
	if f.State == FenceActive {
		return nil
	}
	if f.State != FenceStandby {
		return topology.ErrStaleMap
	}
	return fences.Transition(ctx, f, FenceActive, m.ID)
}

func (s MigrationStorage) CleanupPage(ctx context.Context, m topology.Migration) (bool, error) {
	source, target, err := s.resources(m)
	if err != nil {
		return false, err
	}
	if m.Phase != topology.Switched {
		return false, topology.ErrMigrationState
	}
	p, err := s.policy(ctx, m)
	if err != nil {
		return false, err
	}
	tf, err := (PartitionFences{Pool: target}).Load(ctx, migrationFence(m, m.Generation+1, FenceActive))
	if err != nil {
		return false, err
	}
	if tf.State != FenceActive || tf.Generation != m.Generation+1 || tf.MigrationID != m.ID {
		return false, topology.ErrStaleMap
	}
	fences := PartitionFences{Pool: source}
	sf, err := fences.Load(ctx, migrationFence(m, m.Generation, FenceActive))
	if err != nil {
		return false, err
	}
	if sf.Generation != m.Generation || sf.MigrationID != m.ID {
		return false, topology.ErrStaleMap
	}
	if sf.State == FenceRetired {
		return true, nil
	}
	if sf.State != FenceFenced {
		return false, topology.ErrStaleMap
	}
	j := s.journal(source)
	cursor, done, err := j.CopyProgress(ctx, m)
	if err != nil {
		return false, err
	}
	if !done {
		page, e := (PartitionSource{Pool: source, Shard: m.Source, MaxChangeBytes: s.MaxChangeBytes, MaxPageBytes: s.MaxPageBytes}).scan(ctx, m, p, cursor, s.PageRows, FenceFenced)
		if e != nil {
			return false, e
		}
		tx, e := source.Begin(ctx)
		if e != nil {
			return false, e
		}
		defer func() { _ = tx.Rollback(context.Background()) }()
		tag, e := tx.Exec(ctx, `UPDATE coordination.partition_streams SET copy_cursor=$1,copy_complete=$2 WHERE migration_id=$3 AND copy_cursor=$4 AND copy_complete=0`, page.Next, func() int {
			if page.Complete {
				return 1
			}
			return 0
		}(), m.ID, cursor)
		if e != nil {
			return false, e
		}
		if tag.RowsAffected() != 1 {
			return false, nil
		}
		for _, change := range page.Changes {
			var k data.Key
			if json.Unmarshal([]byte(change.Key), &k) != nil || k.Namespace != m.Namespace {
				return false, topology.ErrJournal
			}
			part, e := topology.PartitionFor(p, k)
			if e != nil || part != m.Partition {
				return false, topology.ErrJournal
			}
			if _, e = tx.Exec(ctx, `DELETE FROM data.records WHERE engine_id=$1 AND namespace=$2 AND scope_type=$3 AND scope_id=$4 AND record_key=$5`, m.Module, k.Namespace, k.ScopeType, k.ScopeID, k.RecordKey); e != nil {
				return false, e
			}
		}
		if e = tx.Commit(ctx); e != nil {
			return false, e
		}
		if !page.Complete {
			return false, nil
		}
	}
	if err = fences.Transition(ctx, sf, FenceRetired, m.ID); err != nil {
		return false, err
	}
	return true, nil
}
