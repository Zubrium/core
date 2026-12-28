package coordinator

import (
	"context"

	"github.com/Zubrium/core/v3/domain/topology"
)

// MigrationDecisions persists the claim and the ownership decision.
type MigrationDecisions interface {
	Load(context.Context, string) (topology.Migration, error)
	Advance(context.Context, string, topology.MigrationPhase, topology.MigrationPhase) error
	Switch(context.Context, string) error
}

// MigrationStorage performs idempotent shard-local steps. Each method must
// recover from a lost acknowledgement by reading durable state.
type MigrationStorage interface {
	Prepare(context.Context, topology.Migration) error
	CopyPage(context.Context, topology.Migration) (bool, error)
	Fence(context.Context, topology.Migration) error
	ReplayPage(context.Context, topology.Migration) (bool, error)
	VerifySwitch(context.Context, topology.Migration) error
	Activate(context.Context, topology.Migration) error
	CleanupPage(context.Context, topology.Migration) (bool, error)
}

type PartitionMigration struct {
	Decisions MigrationDecisions
	Storage   MigrationStorage
}

// Step performs bounded work. A durable Coordinator task can retry this step
// after any interruption; no process-local progress is authoritative.
func (w PartitionMigration) Step(ctx context.Context, id string) (bool, error) {
	if isNilInterface(w.Decisions) || isNilInterface(w.Storage) {
		return false, topology.ErrMigrationState
	}
	m, err := w.Decisions.Load(ctx, id)
	if err != nil {
		return false, err
	}
	switch m.Phase {
	case topology.Copying:
		if err = w.Storage.Prepare(ctx, m); err != nil {
			return false, err
		}
		done, e := w.Storage.CopyPage(ctx, m)
		if e != nil || !done {
			return false, e
		}
		if err = w.Storage.Fence(ctx, m); err != nil {
			return false, err
		}
		return false, w.Decisions.Advance(ctx, id, topology.Copying, topology.Fenced)
	case topology.Fenced:
		done, e := w.Storage.ReplayPage(ctx, m)
		if e != nil || !done {
			return false, e
		}
		if err = w.Storage.VerifySwitch(ctx, m); err != nil {
			return false, err
		}
		return false, w.Decisions.Switch(ctx, id)
	case topology.Switched:
		if err = w.Storage.Activate(ctx, m); err != nil {
			return false, err
		}
		done, e := w.Storage.CleanupPage(ctx, m)
		if e != nil || !done {
			return false, e
		}
		if err = w.Decisions.Advance(ctx, id, topology.Switched, topology.Finished); err != nil {
			return false, err
		}
		return true, nil
	case topology.Finished, topology.Cancelled:
		return true, nil
	}
	return false, topology.ErrMigrationState
}
