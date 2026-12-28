package repositories

import (
	"context"
	"encoding/json"
	"math"

	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
)

// PartitionImageApplier restores full record images on a migration-owned
// standby. The caller supplies the replay transaction, including its cursor.
type PartitionImageApplier struct {
	Migration topology.Migration
	Policy    topology.Placement
	Shard     string
}

func (a PartitionImageApplier) Apply(ctx context.Context, tx db.Tx, c topology.Change) error {
	m := a.Migration
	if tx == nil || !m.Valid() || a.Shard != m.Target || m.Generation >= math.MaxInt64-1 || !a.Policy.Valid() || m.Partition >= a.Policy.Partitions || !c.Valid() {
		return topology.ErrJournal
	}
	var k data.Key
	if json.Unmarshal([]byte(c.Key), &k) != nil || !validModuleDataKey(m.Module, k) || k.Namespace != m.Namespace {
		return topology.ErrJournal
	}
	canonical, err := json.Marshal(k)
	if err != nil || string(canonical) != c.Key {
		return topology.ErrJournal
	}
	part, err := topology.PartitionFor(a.Policy, k)
	if err != nil || part != m.Partition {
		return topology.ErrJournal
	}
	if err = lockStandby(ctx, tx, m); err != nil {
		return err
	}
	var record data.Record
	var revision int64
	if !c.Deleted {
		if json.Unmarshal(c.Record, &record) != nil || record.PayloadVersion <= 0 || record.PayloadVersion > math.MaxInt32 || !json.Valid(record.Payload) || !json.Valid(record.IndexData) || record.CreatedAt.IsZero() || record.UpdatedAt.IsZero() {
			return topology.ErrJournal
		}
		var ok bool
		revision, ok = record.Revision.Persistent()
		if !ok || revision <= 0 || revision == math.MaxInt64 {
			return topology.ErrJournal
		}
		if err = tx.EnsureModuleDataRevision(ctx, revision); err != nil {
			return err
		}
	}
	_, err = tx.Exec(ctx, `DELETE FROM data.records WHERE engine_id=$1 AND namespace=$2 AND scope_type=$3 AND scope_id=$4 AND record_key=$5`, m.Module, k.Namespace, k.ScopeType, k.ScopeID, k.RecordKey)
	if err != nil || c.Deleted {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO data.records(engine_id,namespace,scope_type,scope_id,record_key,payload,payload_version,index_data,revision,expires_at,created_at,updated_at)
 VALUES($1,$2,$3,$4,$5,$6::jsonb,$7,$8::jsonb,$9,$10,$11,$12)`,
		m.Module, k.Namespace, k.ScopeType, k.ScopeID, k.RecordKey, []byte(record.Payload), record.PayloadVersion, []byte(record.IndexData), revision, record.ExpiresAt, record.CreatedAt, record.UpdatedAt)
	return err
}

func lockStandby(ctx context.Context, tx db.Tx, m topology.Migration) error {
	if tx == nil || !m.Valid() || m.Generation >= math.MaxInt64-1 {
		return topology.ErrMigrationState
	}
	// Serialize against activation and reject stale or unrelated migration writes.
	tag, err := tx.Exec(ctx, `UPDATE coordination.partition_fences SET generation=generation+1 WHERE engine_id=$1 AND namespace=$2 AND partition_id=$3 AND generation=$4 AND state=$5 AND migration_id=$6`, m.Module, m.Namespace, int64(m.Partition), m.Generation+1, string(FenceStandby), m.ID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return topology.ErrStaleMap
	}
	tag, err = tx.Exec(ctx, `UPDATE coordination.partition_fences SET generation=$1 WHERE engine_id=$2 AND namespace=$3 AND partition_id=$4 AND generation=$5`, m.Generation+1, m.Module, m.Namespace, int64(m.Partition), m.Generation+2)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return topology.ErrStaleMap
	}
	return nil
}
