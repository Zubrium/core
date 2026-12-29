package data

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	coredata "github.com/Zubrium/core/v3/domain/data"
)

// Bound retries under contention. An unconfirmed write is returned to the
// caller; a later attempt recovers the durable transfer before starting one.
const quotaAttempts = 32

type eventQuotaNeeded struct{ bytes int64 }

func (*eventQuotaNeeded) Error() string { return "event partition needs quota" }

type quotaTransfer struct {
	Partition uint32
	Sequence  uint64
	Delta     int64
}

type quotaReserve struct {
	Policy   string
	Bytes    int64
	Sequence uint64
	Pending  *quotaTransfer
}

func initialEventUsage(cfg *EventConfig) eventUsage {
	return eventUsage{Policy: eventPolicy(cfg), Limit: cfg.InitialPartitionBytes, Pending: map[string]int64{}}
}

func (s *Store) initialQuotaReserve(ns string, cfg *EventConfig) quotaReserve {
	partitions := int64(s.namespaces[ns].placement.Partitions)
	return quotaReserve{Policy: eventPolicy(cfg), Bytes: cfg.MaxTotalBytes - partitions*cfg.InitialPartitionBytes}
}

func (s *Store) validQuotaReserve(ns string, cfg *EventConfig, r quotaReserve) bool {
	initial := s.initialQuotaReserve(ns, cfg)
	if r.Policy != initial.Policy || r.Bytes < 0 || r.Bytes > initial.Bytes {
		return false
	}
	p := r.Pending
	return p == nil || p.Partition < s.namespaces[ns].placement.Partitions &&
		p.Sequence != 0 && p.Sequence == r.Sequence && p.Delta != 0 &&
		p.Delta >= -cfg.MaxPartitionBytes && p.Delta <= cfg.MaxPartitionBytes
}

func (s *Store) quotaWrite(ctx context.Context, key coredata.Key, revision coredata.Revision, value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return ErrModuleDataInvalid
	}
	_, err = s.repo(key.Namespace).Put(ctx, s.moduleID, key, coredata.Value{Payload: raw, PayloadVersion: 1},
		revision, s.limits.MaxPayloadBytes, s.limits.MaxIndexBytes)
	return moduleDataStoreError(err)
}

func (s *Store) readQuotaReserve(ctx context.Context, ns string, cfg *EventConfig) (quotaReserve, coredata.Revision, error) {
	var r quotaReserve
	rev, err := s.internalRead(ctx, internalKey(ns, 0, "event:quota:reserve"), &r)
	if err == nil && rev == "" {
		r = s.initialQuotaReserve(ns, cfg)
	}
	if err != nil || !s.validQuotaReserve(ns, cfg, r) {
		if err == nil {
			err = ErrModuleDataInvalid
		}
		return quotaReserve{}, "", err
	}
	return r, rev, nil
}

func (s *Store) readQuotaUsage(ctx context.Context, ns string, part uint32, cfg *EventConfig) (eventUsage, coredata.Revision, error) {
	var u eventUsage
	rev, err := s.internalRead(ctx, internalKey(ns, part, "event:usage"), &u)
	if err == nil && rev == "" {
		u = initialEventUsage(cfg)
	}
	if err != nil || !validEventUsage(u, cfg) {
		if err == nil {
			err = ErrModuleDataInvalid
		}
		return eventUsage{}, "", err
	}
	return u, rev, nil
}

// recoverEventQuota completes the single durable transfer, if any. The local
// sequence makes a lost acknowledgement safe, including when several processes
// recover the same transfer. No timeout releases reserved capacity.
func (s *Store) recoverEventQuota(ctx context.Context, ns string, cfg *EventConfig) error {
	for attempt := 0; attempt < quotaAttempts; attempt++ {
		r, rev, err := s.readQuotaReserve(ctx, ns, cfg)
		if err != nil || r.Pending == nil {
			return err
		}
		p := *r.Pending
		u, urev, err := s.readQuotaUsage(ctx, ns, p.Partition, cfg)
		if err != nil {
			return err
		}
		if u.QuotaSequence > p.Sequence {
			continue // another recovery already completed this transfer
		}
		if u.QuotaSequence < p.Sequence {
			u.QuotaSequence, u.QuotaDelta = p.Sequence, 0
			u.QuotaUpdatedAt = time.Now().UTC()
			if p.Delta > 0 && p.Delta <= cfg.MaxPartitionBytes-u.Limit ||
				p.Delta < 0 && -p.Delta <= u.Limit-cfg.InitialPartitionBytes && u.Bytes <= u.Limit+p.Delta {
				u.Limit += p.Delta
				u.QuotaDelta = p.Delta
			}
			err = s.quotaWrite(ctx, internalKey(ns, p.Partition, "event:usage"), urev, u)
			if errors.Is(err, ErrModuleDataConflict) {
				continue
			}
			if err != nil {
				return err
			}
		}
		if u.QuotaDelta != 0 && u.QuotaDelta != p.Delta {
			return ErrModuleDataInvalid
		}
		// A grant was already debited. Refund a cancelled grant, or
		// credit a completed return only after the local shrink is durable.
		if p.Delta > 0 && u.QuotaDelta == 0 {
			r.Bytes += p.Delta
		} else if p.Delta < 0 && u.QuotaDelta == p.Delta {
			r.Bytes -= p.Delta
		}
		r.Pending = nil
		if !s.validQuotaReserve(ns, cfg, r) {
			return ErrModuleDataInvalid
		}
		err = s.quotaWrite(ctx, internalKey(ns, 0, "event:quota:reserve"), rev, r)
		if errors.Is(err, ErrModuleDataConflict) {
			continue
		}
		return err
	}
	return ErrModuleDataConflict
}

// changeEventQuota reserves capacity before a grant, and records a return
// before shrinking the local quota. target is the required local limit.
func (s *Store) changeEventQuota(ctx context.Context, ns string, part uint32, cfg *EventConfig, target int64, grow bool) error {
	for attempt := 0; attempt < quotaAttempts; attempt++ {
		if err := s.recoverEventQuota(ctx, ns, cfg); err != nil {
			return err
		}
		r, rev, err := s.readQuotaReserve(ctx, ns, cfg)
		if err != nil {
			return err
		}
		if r.Pending != nil {
			continue
		}
		u, _, err := s.readQuotaUsage(ctx, ns, part, cfg)
		if err != nil {
			return err
		}
		var delta int64
		if grow {
			if target <= u.Limit {
				return nil
			}
			if target > cfg.MaxPartitionBytes || target-u.Limit > r.Bytes {
				return ErrModuleDataLimitExceeded
			}
			delta = cfg.QuotaTransferBytes
			if delta < target-u.Limit {
				delta = target - u.Limit
			}
			if delta > cfg.MaxPartitionBytes-u.Limit {
				delta = cfg.MaxPartitionBytes - u.Limit
			}
			if delta > r.Bytes {
				delta = r.Bytes
			}
			r.Bytes -= delta
		} else {
			if u.QuotaSequence == 0 || time.Now().UTC().Before(u.QuotaUpdatedAt.Add(cfg.QuotaReclaimDelay)) {
				return nil
			}
			if target < cfg.InitialPartitionBytes {
				target = cfg.InitialPartitionBytes
			}
			if target < u.Bytes {
				target = u.Bytes
			}
			if target >= u.Limit {
				return nil
			}
			delta = target - u.Limit
		}
		if r.Sequence == math.MaxUint64 {
			return ErrModuleDataLimitExceeded
		}
		r.Sequence++
		r.Pending = &quotaTransfer{Partition: part, Sequence: r.Sequence, Delta: delta}
		err = s.quotaWrite(ctx, internalKey(ns, 0, "event:quota:reserve"), rev, r)
		if errors.Is(err, ErrModuleDataConflict) {
			continue
		}
		if err != nil {
			return err
		}
		if err = s.recoverEventQuota(ctx, ns, cfg); err != nil {
			return err
		}
		// The local operation may have been cancelled after concurrent usage.
	}
	return ErrModuleDataConflict
}

func (s *Store) growEventQuota(ctx context.Context, ns string, part uint32, target int64) error {
	cfg, err := s.eventConfig(ns)
	if err != nil {
		return err
	}
	return s.changeEventQuota(ctx, ns, part, cfg, target, true)
}

// ReclaimEventQuota returns unused capacity above the initial allocation.
// It is safe to retry after an interrupted maintenance pass.
func (s *Store) ReclaimEventQuota(ctx context.Context, ns string, part uint32) error {
	cfg, err := s.eventConfig(ns)
	if err != nil || ctx == nil || part >= s.namespaces[ns].placement.Partitions {
		return ErrModuleDataInvalid
	}
	return s.changeEventQuota(ctx, ns, part, cfg, cfg.InitialPartitionBytes, false)
}
