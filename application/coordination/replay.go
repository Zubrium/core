package coordinator

import (
	"context"
	"github.com/Zubrium/core/v3/domain/topology"
)

// ReplayStore commits record changes and the cursor atomically. Apply must
// reject a stale expected cursor and bind the cursor to the migration ID.
type ReplayStore interface {
	Cursor(context.Context, string) (int64, error)
	Apply(context.Context, string, int64, []topology.Change) (bool, error)
}

// Replay applies a contiguous batch. A lost commit response can be resolved
// by reading the durable cursor before retrying.
func Replay(ctx context.Context, store ReplayStore, migrationID string, changes []topology.Change) (int64, error) {
	if store == nil || migrationID == "" {
		return 0, topology.ErrJournal
	}
	cursor, err := store.Cursor(ctx, migrationID)
	if err != nil {
		return 0, err
	}
	if cursor < 0 {
		return cursor, topology.ErrJournal
	}
	// Validate the entire supplied batch, including previously committed entries.
	// Otherwise a malformed prefix could be silently accepted on retry.
	if len(changes) > 0 {
		if changes[0].Sequence <= 0 {
			return cursor, topology.ErrJournal
		}
		if _, err := topology.ValidateChanges(changes[0].Sequence-1, changes); err != nil {
			return cursor, err
		}
	}
	start := 0
	for start < len(changes) && changes[start].Sequence <= cursor {
		start++
	}
	next, err := topology.ValidateChanges(cursor, changes[start:])
	if err != nil {
		return cursor, err
	}
	if next == cursor {
		return cursor, nil
	}
	applied, err := store.Apply(ctx, migrationID, cursor, changes[start:])
	if err != nil {
		return cursor, err
	}
	if !applied {
		return cursor, topology.ErrStaleMap
	}
	return next, nil
}
