package repositories

import (
	"context"
	"encoding/json"

	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
)

// JournaledRepository captures mutations in the same transaction as the
// source data. Pool must enforce the source partition's write fence in Begin.
// This wrapper is installed only while a migration is copying.
type JournaledRepository struct {
	ModuleDataRepository
	Journal   PartitionJournal
	Migration topology.Migration
	Policy    topology.Placement
}

func (r JournaledRepository) valid(module string, k data.Key) bool {
	if !r.Migration.Valid() || r.Migration.Phase != topology.Copying || module != r.Migration.Module || k.Namespace != r.Migration.Namespace || !validModuleDataKey(module, k) {
		return false
	}
	p, err := topology.PartitionFor(r.Policy, k)
	return err == nil && p == r.Migration.Partition
}

func (r JournaledRepository) capture(ctx context.Context, tx db.Tx, k data.Key, record *data.Record) error {
	key, err := json.Marshal(k)
	if err != nil {
		return err
	}
	c := topology.Change{Key: string(key), Deleted: record == nil}
	if record != nil {
		c.Record, err = json.Marshal(record)
		if err != nil {
			return err
		}
	}
	_, err = r.Journal.Append(ctx, tx, r.Migration, c)
	return err
}

func (r JournaledRepository) Put(ctx context.Context, module string, k data.Key, v data.Value, rev data.Revision, maxPayload, maxIndex int) (data.Record, error) {
	if !r.valid(module, k) || r.Pool == nil {
		return data.Record{}, data.ErrInvalid
	}
	expected, ok := rev.Persistent()
	if !ok {
		return data.Record{}, data.ErrInvalid
	}
	if err := validateModuleDataValue(v, maxPayload, maxIndex); err != nil {
		return data.Record{}, err
	}
	if len(v.IndexData) == 0 {
		v.IndexData = json.RawMessage(`{}`)
	}
	tx, err := r.Pool.Begin(ctx)
	if err != nil {
		return data.Record{}, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	record, err := putModuleData(ctx, tx, module, k, v, expected)
	if err != nil {
		return data.Record{}, err
	}
	if err = r.capture(ctx, tx, k, &record); err != nil {
		return data.Record{}, err
	}
	if err = tx.Commit(ctx); err != nil {
		return data.Record{}, err
	}
	return record, nil
}

func (r JournaledRepository) Delete(ctx context.Context, module string, k data.Key, rev data.Revision) error {
	if !r.valid(module, k) || r.Pool == nil {
		return data.ErrInvalid
	}
	n, ok := rev.Persistent()
	if !ok || n <= 0 {
		return data.ErrInvalid
	}
	tx, err := r.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err = r.delete(ctx, tx, module, k, n); err != nil {
		return err
	}
	if err = r.capture(ctx, tx, k, nil); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (r JournaledRepository) delete(ctx context.Context, tx db.Tx, module string, k data.Key, n int64) error {
	tag, err := tx.Exec(ctx, `DELETE FROM data.records WHERE engine_id=$1 AND namespace=$2 AND scope_type=$3 AND scope_id=$4 AND record_key=$5 AND revision=$6`, module, k.Namespace, k.ScopeType, k.ScopeID, k.RecordKey, n)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return data.ErrConflict
	}
	return nil
}

func (r JournaledRepository) Batch(ctx context.Context, module string, ops []data.Mutation, maxOps, maxBytes, maxPayload, maxIndex int) error {
	if r.Pool == nil {
		return data.ErrInvalid
	}
	if err := validateModuleDataBatchKeys(module, ops); err != nil {
		return err
	}
	if err := validateModuleDataBatchSize(ops, maxOps, maxBytes, maxPayload, maxIndex); err != nil {
		return err
	}
	for _, op := range ops {
		if !r.valid(module, op.Key) {
			return data.ErrInvalid
		}
	}
	tx, err := r.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	for _, op := range ops {
		n, ok := op.ExpectedRevision.Persistent()
		if !ok {
			return data.ErrInvalid
		}
		if op.Value == nil {
			if err = r.delete(ctx, tx, module, op.Key, n); err != nil {
				return err
			}
			if err = r.capture(ctx, tx, op.Key, nil); err != nil {
				return err
			}
		} else {
			v := *op.Value
			if len(v.IndexData) == 0 {
				v.IndexData = json.RawMessage(`{}`)
			}
			record, e := putModuleData(ctx, tx, module, op.Key, v, n)
			if e != nil {
				return e
			}
			if err = r.capture(ctx, tx, op.Key, &record); err != nil {
				return err
			}
		}
	}
	return tx.Commit(ctx)
}

var _ data.Repository = JournaledRepository{}
