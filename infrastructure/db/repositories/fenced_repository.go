package repositories

import (
	"context"
	"encoding/json"

	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
)

// FencedPartitionRepository owns writes to exactly one physical partition.
// Every mutation locks the local fence before touching data. During copying
// the same transaction also appends the complete change to the source journal.
type FencedPartitionRepository struct {
	ModuleDataRepository
	Fence   LocalFence
	Policy  topology.Placement
	Shard   string
	Journal PartitionJournal
}

func (r FencedPartitionRepository) accepts(module string, k data.Key) bool {
	if r.Pool == nil || !r.Fence.valid() || module != r.Fence.Module || k.Namespace != r.Fence.Namespace || !validModuleDataKey(module, k) {
		return false
	}
	n, err := topology.PartitionFor(r.Policy, k)
	return err == nil && n == r.Fence.Partition
}

func (r FencedPartitionRepository) begin(ctx context.Context) (db.Tx, *topology.Migration, error) {
	if r.Pool == nil || r.Journal.Pool == nil || r.Journal.MaxChangeBytes <= 0 || !topology.ValidShardID(r.Shard) {
		return nil, nil, topology.ErrMigrationState
	}
	tx, err := r.Pool.Begin(ctx)
	if err != nil {
		return nil, nil, err
	}
	fail := func(err error) (db.Tx, *topology.Migration, error) {
		_ = tx.Rollback(context.Background())
		return nil, nil, err
	}
	fence, err := (PartitionFences{}).Lock(ctx, tx, r.Fence)
	if err != nil {
		return fail(err)
	}
	if fence.State == FenceActive {
		return tx, nil, nil
	}
	if fence.State != FenceCopying {
		return fail(topology.ErrStaleMap)
	}
	var raw string
	if err = tx.QueryRow(ctx, `SELECT descriptor FROM coordination.partition_streams WHERE migration_id=$1`, fence.MigrationID).Scan(&raw); err != nil {
		return fail(err)
	}
	var d struct {
		Module, Namespace string
		Partition         uint32
		Generation        int64
		Source, Target    string
		Automatic         bool
	}
	if json.Unmarshal([]byte(raw), &d) != nil {
		return fail(topology.ErrMigrationState)
	}
	m := topology.Migration{ID: fence.MigrationID, Module: d.Module, Namespace: d.Namespace, Partition: d.Partition, Generation: d.Generation, Source: d.Source, Target: d.Target, Phase: topology.Copying, Automatic: d.Automatic}
	canonical, e := streamDescriptor(m)
	if e != nil || canonical != raw || m.Module != fence.Module || m.Namespace != fence.Namespace || m.Partition != fence.Partition || m.Generation != fence.Generation || m.Source != r.Shard {
		return fail(topology.ErrMigrationState)
	}
	return tx, &m, nil
}

func (r FencedPartitionRepository) capture(ctx context.Context, tx db.Tx, m *topology.Migration, k data.Key, record *data.Record) error {
	if m == nil {
		return nil
	}
	key, err := json.Marshal(k)
	if err != nil {
		return err
	}
	change := topology.Change{Key: string(key), Deleted: record == nil}
	if record != nil {
		change.Record, err = json.Marshal(record)
		if err != nil {
			return err
		}
	}
	_, err = r.Journal.Append(ctx, tx, *m, change)
	return err
}

func (r FencedPartitionRepository) Put(ctx context.Context, module string, k data.Key, v data.Value, rev data.Revision, maxPayload, maxIndex int) (data.Record, error) {
	if !r.accepts(module, k) {
		return data.Record{}, data.ErrInvalid
	}
	n, ok := rev.Persistent()
	if !ok {
		return data.Record{}, data.ErrInvalid
	}
	if err := validateModuleDataValue(v, maxPayload, maxIndex); err != nil {
		return data.Record{}, err
	}
	if len(v.IndexData) == 0 {
		v.IndexData = json.RawMessage(`{}`)
	}
	tx, m, err := r.begin(ctx)
	if err != nil {
		return data.Record{}, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	record, err := putModuleData(ctx, tx, module, k, v, n)
	if err != nil {
		return data.Record{}, err
	}
	if err = r.capture(ctx, tx, m, k, &record); err != nil {
		return data.Record{}, err
	}
	if err = commitModuleData(ctx, tx); err != nil {
		return data.Record{}, err
	}
	return record, nil
}

func (r FencedPartitionRepository) Delete(ctx context.Context, module string, k data.Key, rev data.Revision) error {
	if !r.accepts(module, k) {
		return data.ErrInvalid
	}
	n, ok := rev.Persistent()
	if !ok || n <= 0 {
		return data.ErrInvalid
	}
	tx, m, err := r.begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err = deletePartitionRecord(ctx, tx, module, k, n); err != nil {
		return err
	}
	if err = r.capture(ctx, tx, m, k, nil); err != nil {
		return err
	}
	return commitModuleData(ctx, tx)
}

func (r FencedPartitionRepository) Batch(ctx context.Context, module string, ops []data.Mutation, maxOps, maxBytes, maxPayload, maxIndex int) error {
	if err := validateModuleDataBatchKeys(module, ops); err != nil {
		return err
	}
	if err := validateModuleDataBatchSize(ops, maxOps, maxBytes, maxPayload, maxIndex); err != nil {
		return err
	}
	for _, op := range ops {
		if !r.accepts(module, op.Key) {
			return data.ErrInvalid
		}
	}
	tx, m, err := r.begin(ctx)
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
			if err = deletePartitionRecord(ctx, tx, module, op.Key, n); err != nil {
				return err
			}
			if err = r.capture(ctx, tx, m, op.Key, nil); err != nil {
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
			if err = r.capture(ctx, tx, m, op.Key, &record); err != nil {
				return err
			}
		}
	}
	return commitModuleData(ctx, tx)
}

var _ data.Repository = FencedPartitionRepository{}

// visible checks ownership after a read. A concurrent fence transition can
// invalidate the read, in which case the caller must refresh its placement.
func (r FencedPartitionRepository) visible(ctx context.Context) error {
	f, err := (PartitionFences{Pool: r.Pool}).Load(ctx, r.Fence)
	if err != nil {
		return err
	}
	if f.Generation != r.Fence.Generation || f.State != FenceActive && f.State != FenceCopying {
		return topology.ErrStaleMap
	}
	return nil
}

func (r FencedPartitionRepository) Get(ctx context.Context, module string, k data.Key) (data.Record, error) {
	if !r.accepts(module, k) {
		return data.Record{}, data.ErrInvalid
	}
	v, err := r.ModuleDataRepository.Get(ctx, module, k)
	if e := r.visible(ctx); e != nil {
		return data.Record{}, e
	}
	return v, err
}

func (r FencedPartitionRepository) GetExpired(ctx context.Context, module string, k data.Key) (data.Record, error) {
	if !r.accepts(module, k) {
		return data.Record{}, data.ErrInvalid
	}
	v, err := r.ModuleDataRepository.GetExpired(ctx, module, k)
	if e := r.visible(ctx); e != nil {
		return data.Record{}, e
	}
	return v, err
}

func (r FencedPartitionRepository) List(ctx context.Context, module, ns, scope, id, after string, selectors []data.ContainmentSelector, limit int) ([]data.Key, []data.Record, string, error) {
	return r.page(ctx, module, ns, scope, id, after, selectors, limit, false)
}

func (r FencedPartitionRepository) ListExpired(ctx context.Context, module, ns, scope, id, after string, limit int) ([]data.Key, []data.Record, string, error) {
	return r.page(ctx, module, ns, scope, id, after, nil, limit, true)
}

func (r FencedPartitionRepository) page(ctx context.Context, module, ns, scope, id, after string, selectors []data.ContainmentSelector, limit int, expired bool) ([]data.Key, []data.Record, string, error) {
	if module != r.Fence.Module || ns != r.Fence.Namespace || limit < 1 || limit > 1000 {
		return nil, nil, "", data.ErrInvalid
	}
	var keys []data.Key
	var records []data.Record
	for {
		var ks []data.Key
		var vs []data.Record
		var next string
		var err error
		if expired {
			ks, vs, next, err = r.ModuleDataRepository.ListExpired(ctx, module, ns, scope, id, after, 1000)
		} else {
			ks, vs, next, err = r.ModuleDataRepository.List(ctx, module, ns, scope, id, after, selectors, 1000)
		}
		if err != nil {
			return nil, nil, "", err
		}
		for i, k := range ks {
			if !r.accepts(module, k) {
				continue
			}
			keys = append(keys, k)
			records = append(records, vs[i])
			if len(keys) > limit {
				if err = r.visible(ctx); err != nil {
					return nil, nil, "", err
				}
				return keys[:limit], records[:limit], keys[limit-1].RecordKey, nil
			}
		}
		if next == "" {
			break
		}
		if next <= after {
			return nil, nil, "", topology.ErrInvalidMap
		}
		after = next
	}
	if err := r.visible(ctx); err != nil {
		return nil, nil, "", err
	}
	return keys, records, "", nil
}

func deletePartitionRecord(ctx context.Context, tx db.Tx, module string, k data.Key, n int64) error {
	tag, err := tx.Exec(ctx, `DELETE FROM data.records WHERE engine_id=$1 AND namespace=$2 AND scope_type=$3 AND scope_id=$4 AND record_key=$5 AND revision=$6`, module, k.Namespace, k.ScopeType, k.ScopeID, k.RecordKey, n)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return data.ErrConflict
	}
	return nil
}
