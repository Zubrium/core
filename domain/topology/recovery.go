package topology

// RecoveryAction describes the next safe step after reading durable state.
type RecoveryAction string

const (
	ResumeCopy          RecoveryAction = "resume_copy"
	ResolveFence        RecoveryAction = "resolve_fence"
	FinishSwitch        RecoveryAction = "finish_switch"
	CleanupSource       RecoveryAction = "cleanup_source"
	ResolveCancellation RecoveryAction = "resolve_cancellation"
	NoAction            RecoveryAction = "none"
)

// Recovery validates the catalog decision before allowing any recovery action.
// A fenced source remains fenced until the decision is resolved.
func (m Migration) Recovery(catalog Map) (RecoveryAction, error) {
	if !m.Valid() || !catalog.Valid() || uint64(m.Partition) >= uint64(len(catalog.Owners)) {
		return "", ErrMigrationState
	}
	owner := catalog.Owners[m.Partition]
	// Terminal history remains terminal after later migrations advance the map.
	if m.Phase == Cancelled && catalog.Generation > m.Generation {
		return NoAction, nil
	}
	if m.Phase == Finished && catalog.Generation-1 > m.Generation {
		return NoAction, nil
	}
	switch m.Phase {
	case Copying, Cancelling, Cancelled:
		if catalog.Generation != m.Generation || owner != m.Source {
			return "", ErrMigrationState
		}
		if m.Phase == Cancelled {
			return NoAction, nil
		}
		if m.Phase == Cancelling {
			return ResolveCancellation, nil
		}
		return ResumeCopy, nil
	case Fenced:
		if catalog.Generation == m.Generation && owner == m.Source {
			return ResolveFence, nil
		}
		if catalog.Generation-1 == m.Generation && owner == m.Target {
			return FinishSwitch, nil
		}
	case Switched, Finished:
		if catalog.Generation-1 != m.Generation || owner != m.Target {
			return "", ErrMigrationState
		}
		if m.Phase == Finished {
			return NoAction, nil
		}
		return CleanupSource, nil
	}
	return "", ErrMigrationState
}
