package topology

import (
	"encoding/json"
	"errors"
)

var ErrJournal = errors.New("invalid partition journal")

// Change carries the complete stored record or a deletion tombstone.
type Change struct {
	Sequence int64
	Key      string
	Record   json.RawMessage
	Deleted  bool
}

func (c Change) Valid() bool {
	if c.Sequence <= 0 || c.Key == "" {
		return false
	}
	if c.Deleted {
		return len(c.Record) == 0
	}
	return json.Valid(c.Record)
}

// ValidateChanges checks a contiguous replay batch before any destination writes.
func ValidateChanges(after int64, changes []Change) (int64, error) {
	if after < 0 {
		return after, ErrJournal
	}
	cursor := after
	for _, c := range changes {
		if !c.Valid() || c.Sequence <= cursor || c.Sequence-cursor != 1 {
			return after, ErrJournal
		}
		cursor = c.Sequence
	}
	return cursor, nil
}
