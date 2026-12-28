package repositories

import (
	"context"
	"encoding/base64"
	"encoding/json"

	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
)

// PartitionSource scans all stored rows, including expired records. The
// source journal must already be active before the first page is read.
type PartitionSource struct {
	Pool           db.Pool
	Shard          string
	MaxChangeBytes int
	MaxPageBytes   int
}

type copyKey struct{ ScopeType, ScopeID, RecordKey string }

type CopyPage struct {
	Changes  []topology.Change
	Next     string
	Complete bool
}

func (s PartitionSource) verify(ctx context.Context, m topology.Migration, state FenceState) error {
	if s.Pool == nil || !m.Valid() || s.Shard != m.Source {
		return topology.ErrMigrationState
	}
	f, err := (PartitionFences{Pool: s.Pool}).Load(ctx, LocalFence{Module: m.Module, Namespace: m.Namespace, Partition: m.Partition, Generation: m.Generation, State: FenceActive})
	if err != nil {
		return err
	}
	if f.Generation != m.Generation || f.State != state || f.MigrationID != m.ID {
		return topology.ErrStaleMap
	}
	return nil
}

// Page's cursor advances over physical rows, including rows belonging to
// other partitions. Replaying the journal after the scan reconciles concurrent
// inserts, changes and deletes before the target becomes visible.
func (s PartitionSource) Page(ctx context.Context, m topology.Migration, p topology.Placement, cursor string, limit int) (CopyPage, error) {
	if m.Phase != topology.Copying {
		return CopyPage{}, topology.ErrMigrationState
	}
	return s.scan(ctx, m, p, cursor, limit, FenceCopying)
}

func (s PartitionSource) scan(ctx context.Context, m topology.Migration, p topology.Placement, cursor string, limit int, state FenceState) (CopyPage, error) {
	if !p.Valid() || m.Partition >= p.Partitions || limit < 1 || limit > 1000 || s.MaxChangeBytes <= 0 || s.MaxPageBytes < s.MaxChangeBytes {
		return CopyPage{}, topology.ErrJournal
	}
	if err := s.verify(ctx, m, state); err != nil {
		return CopyPage{}, err
	}
	var after copyKey
	if cursor != "" {
		raw, err := base64.RawURLEncoding.DecodeString(cursor)
		if err != nil || len(raw) > 8192 || json.Unmarshal(raw, &after) != nil {
			return CopyPage{}, topology.ErrJournal
		}
		canonical, _ := json.Marshal(after)
		if base64.RawURLEncoding.EncodeToString(canonical) != cursor {
			return CopyPage{}, topology.ErrJournal
		}
	}
	rows, err := s.Pool.Query(ctx, `SELECT scope_type,scope_id,record_key,payload,payload_version,index_data,revision,expires_at,created_at,updated_at
 FROM data.records WHERE engine_id=$1 AND namespace=$2 AND
 (scope_type COLLATE "C">$3 OR (scope_type COLLATE "C"=$3 AND scope_id COLLATE "C">$4)
 OR (scope_type COLLATE "C"=$3 AND scope_id COLLATE "C"=$4 AND record_key COLLATE "C">$5))
 ORDER BY scope_type COLLATE "C",scope_id COLLATE "C",record_key COLLATE "C" LIMIT $6`, m.Module, m.Namespace, after.ScopeType, after.ScopeID, after.RecordKey, limit)
	if err != nil {
		return CopyPage{}, err
	}
	page := CopyPage{Next: cursor}
	count := 0
	totalBytes := 0
	limited := false
	for rows.Next() {
		var key copyKey
		var record data.Record
		if err = rows.Scan(&key.ScopeType, &key.ScopeID, &key.RecordKey, &record.Payload, &record.PayloadVersion, &record.IndexData, &record.Revision, &record.ExpiresAt, &record.CreatedAt, &record.UpdatedAt); err != nil {
			rows.Close()
			return CopyPage{}, err
		}
		count++
		k := data.Key{Namespace: m.Namespace, ScopeType: key.ScopeType, ScopeID: key.ScopeID, RecordKey: key.RecordKey}
		part, e := topology.PartitionFor(p, k)
		if e != nil {
			rows.Close()
			return CopyPage{}, e
		}
		if part == m.Partition {
			kb, e := json.Marshal(k)
			if e != nil {
				rows.Close()
				return CopyPage{}, e
			}
			rb, e := json.Marshal(record)
			if e != nil {
				rows.Close()
				return CopyPage{}, e
			}
			change := topology.Change{Sequence: 1, Key: string(kb), Record: rb}
			encoded, e := (PartitionJournal{MaxChangeBytes: s.MaxChangeBytes}).encode(change)
			if e != nil {
				rows.Close()
				return CopyPage{}, e
			}
			if len(encoded) > s.MaxPageBytes-totalBytes {
				limited = true
				break
			}
			totalBytes += len(encoded)
			page.Changes = append(page.Changes, change)
		}
		raw, _ := json.Marshal(key)
		page.Next = base64.RawURLEncoding.EncodeToString(raw)
	}
	err = rows.Err()
	_ = rows.Close()
	if err != nil {
		return CopyPage{}, err
	}
	if err = s.verify(ctx, m, state); err != nil {
		return CopyPage{}, err
	}
	page.Complete = !limited && count < limit
	return page, nil
}

// CopyJournalPage commits the page images and source scan cursor atomically.
// A repeated page is rejected by CAS; the caller reads the durable cursor.
func CopyJournalPage(ctx context.Context, j PartitionJournal, m topology.Migration, applier PartitionImageApplier, expected string, page CopyPage, maxBytes int) (bool, error) {
	descriptor, err := streamDescriptor(m)
	if err != nil || j.Pool == nil || j.MaxChangeBytes <= 0 || applier.Migration != m || !page.Complete && page.Next == expected || len(page.Next) > 16384 || maxBytes <= 0 {
		return false, topology.ErrJournal
	}
	total := 0
	for _, change := range page.Changes {
		raw, e := j.encode(change)
		if e != nil {
			return false, e
		}
		if len(raw) > maxBytes-total {
			return false, topology.ErrJournal
		}
		total += len(raw)
	}
	tx, err := j.Pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err = j.check(ctx, tx, m.ID, descriptor); err != nil {
		return false, err
	}
	if err = lockStandby(ctx, tx, m); err != nil {
		return false, err
	}
	complete := 0
	if page.Complete {
		complete = 1
	}
	tag, err := tx.Exec(ctx, `UPDATE coordination.partition_streams SET copy_cursor=$1,copy_complete=$2 WHERE migration_id=$3 AND copy_cursor=$4 AND copy_complete=0`, page.Next, complete, m.ID, expected)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() != 1 {
		return false, nil
	}
	for _, change := range page.Changes {
		if err = applier.Apply(ctx, tx, change); err != nil {
			return false, err
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

func (j PartitionJournal) CopyProgress(ctx context.Context, m topology.Migration) (string, bool, error) {
	descriptor, err := streamDescriptor(m)
	if err != nil || j.Pool == nil {
		return "", false, topology.ErrJournal
	}
	if err = j.check(ctx, j.Pool, m.ID, descriptor); err != nil {
		return "", false, err
	}
	var cursor string
	var complete int
	err = j.Pool.QueryRow(ctx, `SELECT copy_cursor,copy_complete FROM coordination.partition_streams WHERE migration_id=$1`, m.ID).Scan(&cursor, &complete)
	if err != nil {
		return "", false, err
	}
	if complete != 0 && complete != 1 || len(cursor) > 16384 {
		return "", false, topology.ErrJournal
	}
	return cursor, complete == 1, nil
}
