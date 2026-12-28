package data

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/Zubrium/core/v3/application/resource"
	coredata "github.com/Zubrium/core/v3/domain/data"
	"github.com/google/uuid"
)

type CounterMode string

const (
	CounterStrict  CounterMode = "strict"
	CounterStriped CounterMode = "striped"
)

type StripedCounterConfig struct {
	Stripes          int
	SnapshotAttempts int
	PauseDuration    time.Duration
}

func (c CounterConfig) valid() bool {
	switch c.Mode {
	case CounterStrict:
		return c.Striped == nil
	case CounterStriped:
		s := c.Striped
		return s != nil && s.Stripes >= 2 && s.Stripes <= 256 && s.SnapshotAttempts >= 1 && s.SnapshotAttempts <= 100 && s.PauseDuration > 0 && s.PauseDuration <= time.Minute
	default:
		return false
	}
}

type stripeValue struct {
	Value      int64
	PauseID    string
	PauseUntil time.Time
}

type stripeRecord struct {
	value    stripeValue
	revision coredata.Revision
}

func stripeKey(k coredata.Key, n int) coredata.Key {
	hash := sha256.Sum256([]byte(k.RecordKey))
	k.RecordKey = fmt.Sprintf("stripe:%x:%03d", hash, n)
	return k
}

func (s *Store) stripeConfig(k coredata.Key) (*CounterConfig, error) {
	if !s.validateKey(k) {
		return nil, ErrModuleDataInvalid
	}
	cfg := s.namespaces[k.Namespace].counter
	if cfg == nil || cfg.Mode != CounterStriped {
		return nil, ErrModuleDataInvalid
	}
	return cfg, nil
}

func (s *Store) readStripe(ctx context.Context, k coredata.Key) (stripeRecord, error) {
	row, err := s.repo(k.Namespace).Get(ctx, s.moduleID, k)
	if errors.Is(err, ErrModuleDataNotFound) {
		return stripeRecord{}, nil
	}
	if err != nil {
		return stripeRecord{}, moduleDataStoreError(err)
	}
	var v stripeValue
	if row.PayloadVersion != 1 || json.Unmarshal(row.Payload, &v) != nil {
		return stripeRecord{}, ErrModuleDataInvalid
	}
	return stripeRecord{v, row.Revision}, nil
}

func (s *Store) writeStripe(ctx context.Context, k coredata.Key, v stripeValue, rev coredata.Revision) (coredata.Revision, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	row, err := s.repo(k.Namespace).Put(ctx, s.moduleID, k, coredata.Value{Payload: raw, PayloadVersion: 1}, rev, s.limits.MaxPayloadBytes, s.limits.MaxIndexBytes)
	return row.Revision, moduleDataStoreError(err)
}

func sumCounter(a, b int64) (int64, error) {
	if b > 0 && a > math.MaxInt64-b || b < 0 && a < math.MinInt64-b {
		return 0, ErrModuleDataLimitExceeded
	}
	return a + b, nil
}

// IncrementStripedCounter selects a random stripe. Its result has no global
// value; use EstimateCounter or SnapshotCounter for reads.
func (s *Store) IncrementStripedCounter(ctx context.Context, key coredata.Key, delta int64) error {
	cfg, err := s.stripeConfig(key)
	if err != nil || ctx == nil {
		return ErrModuleDataInvalid
	}
	release, err := s.admitKeys(ctx, key)
	if err != nil {
		return err
	}
	defer release()
	var random [8]byte
	if _, err = rand.Read(random[:]); err != nil {
		return err
	}
	k := stripeKey(key, int(binary.BigEndian.Uint64(random[:])%uint64(cfg.Striped.Stripes)))
	waitUntil := time.Now().Add(cfg.Striped.PauseDuration)
	for attempt := 0; attempt < cfg.MaxAttempts; attempt++ {
		row, e := s.readStripe(ctx, k)
		if e != nil {
			return e
		}
		if row.value.PauseID != "" && time.Now().Before(row.value.PauseUntil) {
			wait := time.Until(row.value.PauseUntil)
			remaining := time.Until(waitUntil)
			if remaining <= 0 {
				return resource.ErrOverloaded
			}
			timer := time.NewTimer(min(wait, remaining))
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
			if !time.Now().Before(waitUntil) {
				return resource.ErrOverloaded
			}
			attempt--
			continue
		}
		row.value.PauseID = ""
		row.value.PauseUntil = time.Time{}
		row.value.Value, e = sumCounter(row.value.Value, delta)
		if e != nil {
			return e
		}
		_, e = s.writeStripe(ctx, k, row.value, row.revision)
		if errors.Is(e, ErrModuleDataConflict) {
			continue
		}
		return e
	}
	return ErrModuleDataConflict
}

// EstimateCounter sums independent reads. It is not a consistent snapshot.
func (s *Store) EstimateCounter(ctx context.Context, key coredata.Key) (int64, error) {
	cfg, err := s.stripeConfig(key)
	if err != nil || ctx == nil {
		return 0, ErrModuleDataInvalid
	}
	var total int64
	for i := 0; i < cfg.Striped.Stripes; i++ {
		row, e := s.readStripe(ctx, stripeKey(key, i))
		if e != nil {
			return 0, e
		}
		total, e = sumCounter(total, row.value.Value)
		if e != nil {
			return 0, e
		}
	}
	return total, nil
}

// SnapshotCounter first attempts a stable double collect. If writes keep
// changing, it briefly fences individual stripes with CAS. A final revision
// check proves that all stripe values coexisted before returning.
func (s *Store) SnapshotCounter(ctx context.Context, key coredata.Key) (int64, error) {
	cfg, err := s.stripeConfig(key)
	if err != nil || ctx == nil {
		return 0, ErrModuleDataInvalid
	}
	var generation uint64
	placement := s.namespaces[key.Namespace].routed
	if placement != nil {
		generation, err = placement.PlacementGeneration(ctx)
		if err != nil {
			return 0, moduleDataStoreError(err)
		}
		if generation == 0 {
			return 0, ErrModuleDataUnavailable
		}
	}
	n := cfg.Striped.Stripes
	collect := func() ([]stripeRecord, error) {
		rows := make([]stripeRecord, n)
		for i := range rows {
			var e error
			rows[i], e = s.readStripe(ctx, stripeKey(key, i))
			if e != nil {
				return nil, e
			}
		}
		return rows, nil
	}
	sum := func(check context.Context, rows []stripeRecord) (int64, error) {
		if placement != nil {
			current, e := placement.PlacementGeneration(check)
			if e != nil {
				return 0, moduleDataStoreError(e)
			}
			if current != generation {
				return 0, ErrModuleDataConflict
			}
		}
		if e := check.Err(); e != nil {
			return 0, e
		}
		var value int64
		for _, row := range rows {
			var e error
			value, e = sumCounter(value, row.value.Value)
			if e != nil {
				return 0, e
			}
		}
		return value, nil
	}
	for attempt := 0; attempt < cfg.Striped.SnapshotAttempts; attempt++ {
		a, e := collect()
		if e != nil {
			return 0, e
		}
		b, e := collect()
		if e != nil {
			return 0, e
		}
		same := true
		for i := range a {
			if a[i].revision != b[i].revision {
				same = false
				break
			}
		}
		if same {
			return sum(ctx, b)
		}
	}
	pauseID := uuid.NewString()
	until := time.Now().UTC().Add(cfg.Striped.PauseDuration)
	frozen := make([]stripeRecord, 0, n)
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), cfg.Striped.PauseDuration)
		defer cancel()
		for i, row := range frozen {
			k := stripeKey(key, i)
			row.value.PauseID = ""
			row.value.PauseUntil = time.Time{}
			_, _ = s.writeStripe(cleanup, k, row.value, row.revision)
		}
	}()
	bounded, cancel := context.WithDeadline(ctx, until)
	defer cancel()
	for i := 0; i < n; i++ {
		k := stripeKey(key, i)
		row, e := s.readStripe(bounded, k)
		if e != nil {
			return 0, e
		}
		if row.value.PauseID != "" && time.Now().Before(row.value.PauseUntil) {
			return 0, resource.ErrOverloaded
		}
		row.value.PauseID = pauseID
		row.value.PauseUntil = until
		row.revision, e = s.writeStripe(bounded, k, row.value, row.revision)
		if e != nil {
			return 0, e
		}
		frozen = append(frozen, row)
	}
	for i, row := range frozen {
		current, e := s.readStripe(bounded, stripeKey(key, i))
		if e != nil {
			return 0, e
		}
		if current.revision != row.revision || current.value.PauseID != pauseID {
			return 0, ErrModuleDataConflict
		}
	}
	if !time.Now().Before(until) {
		return 0, resource.ErrOverloaded
	}
	return sum(bounded, frozen)
}
