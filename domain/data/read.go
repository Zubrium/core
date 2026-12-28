package data

import (
	"context"
	"time"
)

type ReadMode string

const (
	ReadStrong           ReadMode = "strong"
	ReadYourWrites       ReadMode = "read-your-writes"
	ReadBoundedStaleness ReadMode = "bounded-staleness"
)

// ReadPolicy is scoped to one key. MinimumRevision must come from an
// authoritative write of that same key.
type ReadPolicy struct {
	Mode            ReadMode
	MinimumRevision Revision
	MaxStaleness    time.Duration
}

func (p ReadPolicy) Valid() bool {
	switch p.Mode {
	case ReadStrong:
		return p.MinimumRevision == "" && p.MaxStaleness == 0
	case ReadYourWrites:
		n, ok := p.MinimumRevision.Persistent()
		return ok && n > 0 && p.MaxStaleness == 0
	case ReadBoundedStaleness:
		return p.MinimumRevision == "" && p.MaxStaleness > 0
	}
	return false
}

type ConsistentRepository interface {
	GetWithPolicy(context.Context, string, Key, ReadPolicy) (Record, error)
}
