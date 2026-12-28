package repositories

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"regexp"

	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
)

// PartitionJournal stores a migration stream on one shard. The source and
// destination each own their stream row; appends must use the source write
// transaction. Replay writes and the destination cursor share a transaction.
type PartitionJournal struct {
	Pool           db.Pool
	MaxChangeBytes int
}

var migrationIDPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,128}$`)

func streamDescriptor(m topology.Migration) (string, error) {
	if !m.Valid() || !migrationIDPattern.MatchString(m.ID) {
		return "", topology.ErrMigrationState
	}
	// Phase changes over time and is deliberately excluded from stream identity.
	b, err := json.Marshal(struct {
		Module, Namespace string
		Partition         uint32
		Generation        int64
		Source, Target    string
		Automatic         bool `json:",omitempty"`
	}{m.Module, m.Namespace, m.Partition, m.Generation, m.Source, m.Target, m.Automatic})
	return string(b), err
}

// Open creates a stream explicitly. Reopening verifies its immutable identity.
func (j PartitionJournal) Open(ctx context.Context, m topology.Migration) error {
	descriptor, err := streamDescriptor(m)
	if err != nil || j.Pool == nil || j.MaxChangeBytes <= 0 {
		return topology.ErrJournal
	}
	_, err = j.Pool.Exec(ctx, `INSERT INTO coordination.partition_streams(migration_id,descriptor,last_sequence,applied_sequence,copy_cursor,copy_complete) VALUES($1,$2,0,0,'',0)`, m.ID, descriptor)
	if db.IsUniqueViolation(err) {
		return j.check(ctx, j.Pool, m.ID, descriptor)
	}
	return err
}

type streamReader interface {
	QueryRow(context.Context, string, ...any) db.Row
}

func (j PartitionJournal) check(ctx context.Context, r streamReader, id, descriptor string) error {
	var stored string
	err := r.QueryRow(ctx, `SELECT descriptor FROM coordination.partition_streams WHERE migration_id=$1`, id).Scan(&stored)
	if errors.Is(err, db.ErrNoRows) || err == nil && stored != descriptor {
		return topology.ErrMigrationState
	}
	return err
}

type journalChange struct {
	Key     string
	Record  json.RawMessage `json:",omitempty"`
	Deleted bool
}

func (j PartitionJournal) encode(c topology.Change) (string, error) {
	if j.MaxChangeBytes <= 0 || !c.Valid() {
		return "", topology.ErrJournal
	}
	b, err := json.Marshal(journalChange{c.Key, c.Record, c.Deleted})
	if err != nil || len(b) > j.MaxChangeBytes {
		return "", topology.ErrJournal
	}
	return string(b), nil
}

// Append must be called inside the same transaction as the source mutation.
// It assigns a contiguous sequence and rolls back with that mutation.
func (j PartitionJournal) Append(ctx context.Context, tx db.Tx, m topology.Migration, c topology.Change) (int64, error) {
	descriptor, err := streamDescriptor(m)
	if err != nil || tx == nil || m.Phase != topology.Copying {
		return 0, topology.ErrJournal
	}
	c.Sequence = 1
	raw, err := j.encode(c)
	if err != nil {
		return 0, err
	}
	if err = j.check(ctx, tx, m.ID, descriptor); err != nil {
		return 0, err
	}
	tag, err := tx.Exec(ctx, `UPDATE coordination.partition_streams SET last_sequence=last_sequence+1 WHERE migration_id=$1 AND last_sequence<$2`, m.ID, int64(math.MaxInt64))
	if err != nil {
		return 0, err
	}
	if tag.RowsAffected() != 1 {
		return 0, topology.ErrJournal
	}
	var seq int64
	if err = tx.QueryRow(ctx, `SELECT last_sequence FROM coordination.partition_streams WHERE migration_id=$1`, m.ID).Scan(&seq); err != nil {
		return 0, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO coordination.partition_journal(migration_id,sequence,change_data) VALUES($1,$2,$3)`, m.ID, seq, raw)
	return seq, err
}

// Read returns a bounded contiguous page, including tombstones.
func (j PartitionJournal) Read(ctx context.Context, m topology.Migration, after int64, limit int) ([]topology.Change, error) {
	descriptor, err := streamDescriptor(m)
	if err != nil || j.Pool == nil || after < 0 || limit <= 0 || j.MaxChangeBytes <= 0 {
		return nil, topology.ErrJournal
	}
	if err = j.check(ctx, j.Pool, m.ID, descriptor); err != nil {
		return nil, err
	}
	rows, err := j.Pool.Query(ctx, `SELECT sequence,change_data FROM coordination.partition_journal WHERE migration_id=$1 AND sequence>$2 ORDER BY sequence LIMIT $3`, m.ID, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []topology.Change
	for rows.Next() {
		var seq int64
		var raw string
		if err = rows.Scan(&seq, &raw); err != nil {
			return nil, err
		}
		var v journalChange
		if len(raw) > j.MaxChangeBytes || json.Unmarshal([]byte(raw), &v) != nil {
			return nil, topology.ErrJournal
		}
		out = append(out, topology.Change{Sequence: seq, Key: v.Key, Record: v.Record, Deleted: v.Deleted})
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if _, err = topology.ValidateChanges(after, out); err != nil {
		return nil, err
	}
	return out, nil
}

// ReplayJournal binds the cursor to one migration and an explicit transactional
// record applier. The applier must validate partition membership and preserve
// the full stored image. It must not commit or perform external effects.
type ReplayJournal struct {
	Journal     PartitionJournal
	Migration   topology.Migration
	ApplyChange func(context.Context, db.Tx, topology.Change) error
}

func (r ReplayJournal) Cursor(ctx context.Context, id string) (int64, error) {
	descriptor, err := streamDescriptor(r.Migration)
	if err != nil || id != r.Migration.ID || r.Journal.Pool == nil {
		return 0, topology.ErrJournal
	}
	if err = r.Journal.check(ctx, r.Journal.Pool, id, descriptor); err != nil {
		return 0, err
	}
	var cursor int64
	err = r.Journal.Pool.QueryRow(ctx, `SELECT applied_sequence FROM coordination.partition_streams WHERE migration_id=$1`, id).Scan(&cursor)
	if err == nil && cursor < 0 {
		return 0, topology.ErrJournal
	}
	return cursor, err
}

func (r ReplayJournal) Apply(ctx context.Context, id string, expected int64, changes []topology.Change) (bool, error) {
	descriptor, err := streamDescriptor(r.Migration)
	next, e := topology.ValidateChanges(expected, changes)
	if err != nil || e != nil || id != r.Migration.ID || r.Journal.Pool == nil || r.ApplyChange == nil || len(changes) == 0 {
		return false, topology.ErrJournal
	}
	for _, c := range changes {
		if _, err = r.Journal.encode(c); err != nil {
			return false, err
		}
	}
	tx, err := r.Journal.Pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err = r.Journal.check(ctx, tx, id, descriptor); err != nil {
		return false, err
	}
	tag, err := tx.Exec(ctx, `UPDATE coordination.partition_streams SET applied_sequence=$1 WHERE migration_id=$2 AND applied_sequence=$3 AND copy_complete=1`, next, id, expected)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() != 1 {
		return false, nil
	}
	for _, c := range changes {
		if err = r.ApplyChange(ctx, tx, c); err != nil {
			return false, err
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}
