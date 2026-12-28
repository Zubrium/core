package topology

import (
	"context"
	"errors"
	"regexp"
)

var (
	ErrMoveUnavailable = errors.New("partition move requires a write fence")
	ErrInvalidMap      = errors.New("invalid partition map")
	ErrMissingMap      = errors.New("partition map missing")
	ErrStaleMap        = errors.New("partition generation conflict")
	shardID            = regexp.MustCompile("^[a-z][a-z0-9_-]{0,63}$")
)

type Map struct {
	Generation int64     `json:"generation"`
	Policy     Placement `json:"policy"`
	Owners     []string  `json:"owners"`
}

func (m Map) Valid() bool {
	if m.Generation <= 0 || !m.Policy.Valid() || uint64(len(m.Owners)) != uint64(m.Policy.Partitions) {
		return false
	}
	for _, owner := range m.Owners {
		if !shardID.MatchString(owner) {
			return false
		}
	}
	return true
}

type Catalog interface {
	Load(ctx context.Context, module, namespace string) (Map, error)
	Create(ctx context.Context, module, namespace string, initial Map) error
	// Move records a decision after the old owner has been fenced by the workflow.
	Move(ctx context.Context, module, namespace string, expected int64, partition uint32, source, target string) error
}

func ValidShardID(id string) bool { return shardID.MatchString(id) }

type Assignment struct {
	ModuleID      string
	Namespace     string
	Policy        Placement
	InitialOwners []string
	Initialize    bool
}
