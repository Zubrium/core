package repositories

import (
	"context"
	"fmt"
	"strings"

	"github.com/Zubrium/core/v3/application/readrouting"
	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
)

// PhysicalRepository binds a physical shard to an immutable catalog snapshot.
type PhysicalRepository struct {
	Pool           db.Pool
	Reads          *readrouting.Router
	Shard          string
	MaxChangeBytes int
}

type physicalBinding struct {
	physical          PhysicalRepository
	module, namespace string
	generation        int64
	policy            topology.Placement
	owned             map[uint32]bool
}

func (r PhysicalRepository) BindPhysicalPlacement(ctx context.Context, module, namespace string, generation int64, p topology.Placement, owners []string, initialize bool) (data.Repository, error) {
	if r.Pool == nil || !topology.ValidShardID(r.Shard) || r.MaxChangeBytes <= 0 || generation <= 0 || !p.Valid() || len(owners) != int(p.Partitions) {
		return nil, topology.ErrInvalidMap
	}
	b := &physicalBinding{physical: r, module: module, namespace: namespace, generation: generation, policy: p, owned: map[uint32]bool{}}
	for i, owner := range owners {
		if owner == r.Shard {
			b.owned[uint32(i)] = true
		}
	}
	if len(b.owned) == 0 {
		return b, nil
	}
	if initialize {
		if generation != 1 {
			return nil, topology.ErrMigrationState
		}
		tx, err := r.Pool.Begin(ctx)
		if err != nil {
			return nil, err
		}
		defer func() { _ = tx.Rollback(context.Background()) }()
		// Bound parameter counts across all supported dialects.
		var args []any
		var values []string
		flush := func() error {
			if len(values) == 0 {
				return nil
			}
			_, e := tx.Exec(ctx, "INSERT INTO coordination.partition_fences(engine_id,namespace,partition_id,generation,state,migration_id) VALUES "+strings.Join(values, ","), args...)
			args = nil
			values = nil
			return e
		}
		for part := range b.owned {
			f := LocalFence{Module: module, Namespace: namespace, Partition: part, Generation: generation, State: FenceActive}
			if !f.valid() {
				return nil, topology.ErrMigrationState
			}
			n := len(args)
			values = append(values, fmt.Sprintf("($%d,$%d,$%d,$%d,$%d,$%d)", n+1, n+2, n+3, n+4, n+5, n+6))
			args = append(args, module, namespace, int64(part), generation, string(FenceActive), "")
			if len(values) == 100 {
				if err = flush(); err != nil {
					return nil, err
				}
			}
		}
		if err = flush(); err != nil {
			return nil, err
		}
		if err = tx.Commit(ctx); err != nil {
			return nil, err
		}
	}
	if err := b.verifyOwned(ctx, true, nil); err != nil {
		return nil, err
	}
	return b, nil
}

func (b *physicalBinding) partition(ctx context.Context, module string, k data.Key) (FencedPartitionRepository, error) {
	if module != b.module || k.Namespace != b.namespace || !validModuleDataKey(module, k) {
		return FencedPartitionRepository{}, data.ErrInvalid
	}
	part, err := topology.PartitionFor(b.policy, k)
	if err != nil || !b.owned[part] {
		return FencedPartitionRepository{}, topology.ErrStaleMap
	}
	f := LocalFence{Module: module, Namespace: k.Namespace, Partition: part, Generation: b.generation, State: FenceActive}
	f, err = (PartitionFences{Pool: b.physical.Pool}).Load(ctx, f)
	if err != nil {
		return FencedPartitionRepository{}, err
	}
	if f.Generation > b.generation || f.State != FenceActive && f.State != FenceCopying {
		return FencedPartitionRepository{}, topology.ErrStaleMap
	}
	return FencedPartitionRepository{ModuleDataRepository: ModuleDataRepository{Pool: b.physical.Pool, Reads: b.physical.Reads}, Fence: f, Policy: b.policy, Shard: b.physical.Shard, Journal: PartitionJournal{Pool: b.physical.Pool, MaxChangeBytes: b.physical.MaxChangeBytes}}, nil
}

func (b *physicalBinding) Get(ctx context.Context, m string, k data.Key) (data.Record, error) {
	r, e := b.partition(ctx, m, k)
	if e != nil {
		return data.Record{}, e
	}
	return r.Get(ctx, m, k)
}
func (b *physicalBinding) GetWithPolicy(ctx context.Context, m string, k data.Key, policy data.ReadPolicy) (data.Record, error) {
	r, err := b.partition(ctx, m, k)
	if err != nil {
		return data.Record{}, err
	}
	value, err := r.ModuleDataRepository.GetWithPolicy(ctx, m, k, policy)
	if fenceErr := r.visible(ctx); fenceErr != nil {
		return data.Record{}, fenceErr
	}
	return value, err
}

func (b *physicalBinding) GetExpired(ctx context.Context, m string, k data.Key) (data.Record, error) {
	r, e := b.partition(ctx, m, k)
	if e != nil {
		return data.Record{}, e
	}
	return r.GetExpired(ctx, m, k)
}
func (b *physicalBinding) Put(ctx context.Context, m string, k data.Key, v data.Value, rev data.Revision, a, c int) (data.Record, error) {
	r, e := b.partition(ctx, m, k)
	if e != nil {
		return data.Record{}, e
	}
	return r.Put(ctx, m, k, v, rev, a, c)
}
func (b *physicalBinding) Delete(ctx context.Context, m string, k data.Key, rev data.Revision) error {
	r, e := b.partition(ctx, m, k)
	if e != nil {
		return e
	}
	return r.Delete(ctx, m, k, rev)
}
func (b *physicalBinding) Batch(ctx context.Context, m string, ops []data.Mutation, a, c, d, e int) error {
	if len(ops) == 0 {
		return data.ErrInvalid
	}
	r, err := b.partition(ctx, m, ops[0].Key)
	if err != nil {
		return err
	}
	return r.Batch(ctx, m, ops, a, c, d, e)
}

func (b *physicalBinding) List(ctx context.Context, m, ns, t, id, after string, s []data.ContainmentSelector, limit int) ([]data.Key, []data.Record, string, error) {
	return b.page(ctx, m, ns, t, id, after, s, limit, false)
}
func (b *physicalBinding) ListExpired(ctx context.Context, m, ns, t, id, after string, limit int) ([]data.Key, []data.Record, string, error) {
	return b.page(ctx, m, ns, t, id, after, nil, limit, true)
}

// verifyOwned checks the entire shard binding after a range read. Checking
// only returned keys would miss a partition whose rows were already removed.
func (b *physicalBinding) verifyOwned(ctx context.Context, allowStandby bool, relevant map[uint32]bool) error {
	rows, err := b.physical.Pool.Query(ctx, `SELECT partition_id,generation,state,migration_id FROM coordination.partition_fences WHERE engine_id=$1 AND namespace=$2`, b.module, b.namespace)
	if err != nil {
		return err
	}
	defer rows.Close()
	seen := 0
	for rows.Next() {
		var part, gen int64
		var state, id string
		if err = rows.Scan(&part, &gen, &state, &id); err != nil {
			return err
		}
		if part < 0 || part >= int64(b.policy.Partitions) {
			return topology.ErrInvalidMap
		}
		if !b.owned[uint32(part)] || relevant != nil && !relevant[uint32(part)] {
			continue
		}
		standby := allowStandby && FenceState(state) == FenceStandby && gen == b.generation && migrationIDPattern.MatchString(id)
		if gen <= 0 || gen > b.generation || !standby && FenceState(state) != FenceActive && FenceState(state) != FenceCopying {
			return topology.ErrStaleMap
		}
		seen++
	}
	if err = rows.Err(); err != nil {
		return err
	}
	expected := len(b.owned)
	if relevant != nil {
		expected = 0
		for part := range relevant {
			if b.owned[part] {
				expected++
			}
		}
	}
	if seen != expected {
		return topology.ErrStaleMap
	}
	return nil
}

func (b *physicalBinding) page(ctx context.Context, m, ns, t, id, after string, s []data.ContainmentSelector, limit int, expired bool) ([]data.Key, []data.Record, string, error) {
	if m != b.module || ns != b.namespace || limit < 1 || limit > 1000 {
		return nil, nil, "", data.ErrInvalid
	}
	parts, err := topology.ScopePartitions(b.policy, t, id)
	if err != nil {
		return nil, nil, "", err
	}
	relevant := make(map[uint32]bool, len(parts))
	for _, part := range parts {
		relevant[part] = true
	}
	raw := ModuleDataRepository{Pool: b.physical.Pool, Reads: b.physical.Reads}
	var keys []data.Key
	var records []data.Record
	for {
		var ks []data.Key
		var vs []data.Record
		var next string
		var err error
		if expired {
			ks, vs, next, err = raw.ListExpired(ctx, m, ns, t, id, after, limit)
		} else {
			ks, vs, next, err = raw.List(ctx, m, ns, t, id, after, s, limit)
		}
		if err != nil {
			return nil, nil, "", err
		}
		for i, k := range ks {
			part, e := topology.PartitionFor(b.policy, k)
			if e != nil {
				return nil, nil, "", e
			}
			if !b.owned[part] {
				continue
			}
			keys = append(keys, k)
			records = append(records, vs[i])
			if len(keys) > limit {
				if err = b.verifyOwned(ctx, false, relevant); err != nil {
					return nil, nil, "", err
				}
				return keys[:limit], records[:limit], keys[limit-1].RecordKey, nil
			}
		}
		if next == "" {
			if err = b.verifyOwned(ctx, false, relevant); err != nil {
				return nil, nil, "", err
			}
			return keys, records, "", nil
		}
		if next <= after {
			return nil, nil, "", topology.ErrInvalidMap
		}
		after = next
	}
}

var _ data.Repository = (*physicalBinding)(nil)
