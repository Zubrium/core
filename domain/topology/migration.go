package topology

import "errors"

var ErrMigrationState = errors.New("invalid partition migration transition")

type MigrationPhase string

const (
	Copying   MigrationPhase = "copying"
	Fenced    MigrationPhase = "fenced"
	Switched  MigrationPhase = "switched"
	Finished  MigrationPhase = "finished"
	Cancelled MigrationPhase = "cancelled"
)

// Migration describes the durable decisions required for moving one partition.
type Migration struct {
	ID         string         `json:"id"`
	Module     string         `json:"module"`
	Namespace  string         `json:"namespace"`
	Partition  uint32         `json:"partition"`
	Generation int64          `json:"generation"`
	Source     string         `json:"source"`
	Target     string         `json:"target"`
	Phase      MigrationPhase `json:"phase"`
}

func (m Migration) Valid() bool {
	if m.ID == "" || m.Module == "" || m.Namespace == "" || m.Generation <= 0 || !ValidShardID(m.Source) || !ValidShardID(m.Target) || m.Source == m.Target {
		return false
	}
	switch m.Phase {
	case Copying, Fenced, Switched, Finished, Cancelled:
		return true
	}
	return false
}

// Advance permits cancellation only before the source has been fenced.
// A fenced migration must recover its durable decision before proceeding.
func (m Migration) Advance(next MigrationPhase) (Migration, error) {
	if !m.Valid() {
		return Migration{}, ErrMigrationState
	}
	allowed := m.Phase == Copying && (next == Fenced || next == Cancelled) || m.Phase == Fenced && next == Switched || m.Phase == Switched && next == Finished
	if !allowed {
		return Migration{}, ErrMigrationState
	}
	m.Phase = next
	return m, nil
}
