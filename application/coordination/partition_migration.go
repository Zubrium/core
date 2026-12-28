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
	Decisions    MigrationDecisions
	Storage      MigrationStorage
	ShouldCancel func(context.Context, topology.Migration) (bool, error)
}

// CancellationStorage resolves the physical fence race before discarding
// standby data. A fenced source must finish switching instead.
type CancellationStorage interface {
	CancelPage(context.Context, topology.Migration) (done, sourceFenced bool, err error)
}

func (w PartitionMigration) checkCancellation(ctx context.Context, m topology.Migration) (bool, error) {
	if !m.Automatic {
		return false, nil
	}
	if w.ShouldCancel == nil {
		return false, topology.ErrMigrationState
	}
	cancel, err := w.ShouldCancel(ctx, m)
	if err != nil || !cancel {
		return false, err
	}
	err = w.Decisions.Advance(ctx, m.ID, topology.Copying, topology.Cancelling)
	return true, err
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
		if cancel, e := w.checkCancellation(ctx, m); e != nil || cancel {
			return false, e
		}
		if err = w.Storage.Prepare(ctx, m); err != nil {
			return false, err
		}
		done, e := w.Storage.CopyPage(ctx, m)
		if e != nil || !done {
			return false, e
		}
		if cancel, e := w.checkCancellation(ctx, m); e != nil || cancel {
			return false, e
		}
		if err = w.Storage.Fence(ctx, m); err != nil {
			return false, err
		}
		return false, w.Decisions.Advance(ctx, id, topology.Copying, topology.Fenced)
	case topology.Cancelling:
		storage, ok := w.Storage.(CancellationStorage)
		if !ok {
			return false, topology.ErrMigrationState
		}
		done, fenced, e := storage.CancelPage(ctx, m)
		if e != nil {
			return false, e
		}
		if fenced {
			return false, w.Decisions.Advance(ctx, id, topology.Cancelling, topology.Fenced)
		}
		if !done {
			return false, nil
		}
		if e = w.Decisions.Advance(ctx, id, topology.Cancelling, topology.Cancelled); e != nil {
			return false, e
		}
		return true, nil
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
