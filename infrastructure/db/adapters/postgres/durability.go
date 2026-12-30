package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

type durabilityQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

// VerifyDurability checks the primary's observable WAL durability settings.
// Physical replication and fencing still require a placement proof.
func VerifyDurability(ctx context.Context, pool durabilityQuerier) error {
	var fsync, fullPageWrites, synchronousCommit string
	err := pool.QueryRow(ctx, `SELECT current_setting('fsync'),
		current_setting('full_page_writes'), current_setting('synchronous_commit')`).
		Scan(&fsync, &fullPageWrites, &synchronousCommit)
	if err != nil {
		return fmt.Errorf("inspect PostgreSQL durability settings: %w", err)
	}
	if fsync != "on" || fullPageWrites != "on" ||
		(synchronousCommit != "on" && synchronousCommit != "remote_apply") {
		return fmt.Errorf("unsafe PostgreSQL durability settings: fsync=%s full_page_writes=%s synchronous_commit=%s",
			fsync, fullPageWrites, synchronousCommit)
	}
	return nil
}
