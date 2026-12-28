// Package readrouting selects a source for an explicitly requested record read.
// Authorization and placement checks remain the caller's responsibility.
package readrouting

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/Zubrium/core/v3/application/resource"
	"github.com/Zubrium/core/v3/domain/data"
)

type Mode = data.ReadMode

const (
	Strong           = data.ReadStrong
	ReadYourWrites   = data.ReadYourWrites
	BoundedStaleness = data.ReadBoundedStaleness
)

var ErrPolicy = errors.New("invalid read consistency policy")

type Policy = data.ReadPolicy

// Proof must describe the snapshot actually read, not a separate probe.
// A zero or future timestamp cannot establish bounded staleness.
type Proof struct{ SnapshotTime time.Time }

// Replica is a trusted infrastructure adapter. Read must bind its result and
// proof to the same database snapshot and the requested key and placement.
type Replica interface {
	Read(context.Context, string, data.Key) (data.Record, Proof, error)
}
type Primary func(context.Context, string, data.Key) (data.Record, error)

// Router has a separate admission budget for replica-to-primary fallback.
// The primary callback must also obey the normal system resource limits.
type Router struct {
	replicas []Replica
	fallback *resource.Manager
	turn     atomic.Uint64
}

func New(replicas []Replica, fallback *resource.Manager) (*Router, error) {
	if fallback == nil {
		return nil, ErrPolicy
	}
	for _, r := range replicas {
		if r == nil {
			return nil, ErrPolicy
		}
	}
	return &Router{replicas: append([]Replica(nil), replicas...), fallback: fallback}, nil
}

func (r *Router) Read(ctx context.Context, policy Policy, module string, key data.Key, primary Primary) (data.Record, error) {
	if r == nil || ctx == nil || primary == nil || module == "" || !policy.Valid() {
		return data.Record{}, ErrPolicy
	}
	if err := ctx.Err(); err != nil {
		return data.Record{}, err
	}
	if policy.Mode == Strong {
		return primary(ctx, module, key)
	}
	count := len(r.replicas)
	if count > 0 {
		start := int((r.turn.Add(1) - 1) % uint64(count))
		for i := 0; i < count; i++ {
			record, proof, err := r.replicas[(start+i)%count].Read(ctx, module, key)
			if e := ctx.Err(); e != nil {
				return data.Record{}, e
			}
			if err != nil {
				continue
			}
			switch policy.Mode {
			case ReadYourWrites:
				actual, ok := record.Revision.Persistent()
				minimum, _ := policy.MinimumRevision.Persistent()
				if ok && actual >= minimum {
					return record, nil
				}
			case BoundedStaleness:
				now := time.Now()
				if !proof.SnapshotTime.IsZero() && !proof.SnapshotTime.After(now) && now.Sub(proof.SnapshotTime) <= policy.MaxStaleness {
					return record, nil
				}
			}
		}
	}
	release, err := r.fallback.Acquire(ctx, resource.Interactive)
	if err != nil {
		return data.Record{}, err
	}
	defer release()
	return primary(ctx, module, key)
}
