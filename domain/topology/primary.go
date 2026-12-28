package topology

import (
	"context"
	"errors"
	"time"
)

var ErrPrimaryUnavailable = errors.New("verified primary is unavailable")
var ErrPrimaryChanged = errors.New("primary generation changed")

// PrimaryLease identifies a server selected by a trusted infrastructure
// resolver. WriteFenced asserts that old primaries cannot accept writes.
type PrimaryLease struct {
	Resource    Resource
	Endpoint    string
	Generation  uint64
	ValidUntil  time.Time
	WriteFenced bool
}

type PrimaryResolver interface {
	ResolvePrimary(context.Context, Resource) (PrimaryLease, error)
}
