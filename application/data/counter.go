package data

import (
	"context"
	"encoding/json"
	"errors"
	"math"

	coredata "github.com/Zubrium/core/v3/domain/data"
)

// CounterValue includes the CAS revision of the committed value.
type CounterValue struct {
	Value    int64
	Revision coredata.Revision
}

type counterPayload struct {
	Value *int64 `json:"value"`
}

func decodeCounter(record coredata.Record) (int64, error) {
	var p counterPayload
	if record.PayloadVersion != 1 || json.Unmarshal(record.Payload, &p) != nil || p.Value == nil {
		return 0, ErrModuleDataInvalid
	}
	return *p.Value, nil
}

// GetCounter reads a strictly consistent counter from an explicitly registered
// persistent counter namespace. A missing counter is reported as not found.
func (s *Store) GetCounter(ctx context.Context, key ModuleDataKey) (CounterValue, error) {
	if !s.validateKey(key) || s.namespaces[key.Namespace].counter == nil || s.namespaces[key.Namespace].counter.Mode != CounterStrict {
		return CounterValue{}, ErrModuleDataInvalid
	}
	record, err := s.Get(ctx, key)
	if err != nil {
		return CounterValue{}, err
	}
	value, err := decodeCounter(record)
	return CounterValue{Value: value, Revision: record.Revision}, err
}

// AddCounter applies a signed delta with CAS. Only a confirmed conflict is
// retried. A failed or uncertain write is returned to the caller unchanged.
func (s *Store) AddCounter(ctx context.Context, key ModuleDataKey, delta int64) (CounterValue, error) {
	if !s.validateKey(key) {
		return CounterValue{}, ErrModuleDataInvalid
	}
	cfg := s.namespaces[key.Namespace].counter
	if cfg == nil || cfg.Mode != CounterStrict || ctx == nil {
		return CounterValue{}, ErrModuleDataInvalid
	}
	release, err := s.admitKeys(ctx, key)
	if err != nil {
		return CounterValue{}, err
	}
	defer release()
	repo := s.repo(key.Namespace)
	for attempt := 0; attempt < cfg.MaxAttempts; attempt++ {
		if err = ctx.Err(); err != nil {
			return CounterValue{}, err
		}
		record, e := repo.Get(ctx, s.moduleID, key)
		var value int64
		var revision coredata.Revision
		switch {
		case errors.Is(e, ErrModuleDataNotFound):
		case e != nil:
			return CounterValue{}, moduleDataStoreError(e)
		default:
			value, e = decodeCounter(record)
			if e != nil {
				return CounterValue{}, e
			}
			revision = record.Revision
		}
		if delta > 0 && value > math.MaxInt64-delta || delta < 0 && value < math.MinInt64-delta {
			return CounterValue{}, ErrModuleDataLimitExceeded
		}
		value += delta
		payload, e := json.Marshal(counterPayload{Value: &value})
		if e != nil {
			return CounterValue{}, e
		}
		written, e := repo.Put(ctx, s.moduleID, key, coredata.Value{Payload: payload, PayloadVersion: 1}, revision, s.limits.MaxPayloadBytes, s.limits.MaxIndexBytes)
		if errors.Is(e, ErrModuleDataConflict) {
			continue
		}
		if e != nil {
			return CounterValue{}, moduleDataStoreError(e)
		}
		return CounterValue{Value: value, Revision: written.Revision}, nil
	}
	return CounterValue{}, ErrModuleDataConflict
}
