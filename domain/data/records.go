// Package data defines opaque JSON record storage for registered owners.
// Core never interprets fields in an owner's payload.
package data

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

var (
	ErrNotFound       = errors.New("module data record not found")
	ErrConflict       = errors.New("module data revision conflict")
	ErrInvalid        = errors.New("invalid module data operation")
	ErrLimit          = errors.New("module data limit exceeded")
	ErrOutcomeUnknown = errors.New("module data write outcome unknown")
)

type Key struct {
	Namespace string
	ScopeType string
	ScopeID   string
	RecordKey string
}

type Value struct {
	Payload        json.RawMessage
	PayloadVersion int
	IndexData      json.RawMessage
	TTL            time.Duration
}

type Record struct {
	Payload        json.RawMessage
	PayloadVersion int
	IndexData      json.RawMessage
	Revision       Revision
	ExpiresAt      *time.Time
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

type Mutation struct {
	Key              Key
	ExpectedRevision Revision
	Value            *Value
}

// ContainmentSelector is a bounded set of parameterized JSONB containment
// alternatives prepared by the application layer.
type ContainmentSelector struct{ Alternatives []json.RawMessage }

// PartialPage is a bounded diagnostic view. It deliberately has no cursor:
// missing partitions cannot be skipped safely in a complete export.
type PartialPage struct {
	Keys              []Key
	Records           []Record
	MissingPartitions []uint32
	Complete          bool
	Truncated         bool
}

type PartialRepository interface {
	ListPartial(context.Context, string, string, string, string, []ContainmentSelector, int) (PartialPage, error)
}

type Repository interface {
	Get(context.Context, string, Key) (Record, error)
	GetExpired(context.Context, string, Key) (Record, error)
	Put(context.Context, string, Key, Value, Revision, int, int) (Record, error)
	Delete(context.Context, string, Key, Revision) error
	Batch(context.Context, string, []Mutation, int, int, int, int) error
	List(context.Context, string, string, string, string, string, []ContainmentSelector, int) ([]Key, []Record, string, error)
	ListExpired(context.Context, string, string, string, string, string, int) ([]Key, []Record, string, error)
}
