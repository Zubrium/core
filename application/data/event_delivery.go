package data

import (
	"context"
	"errors"
	"sync"
	"time"
)

// EventDeliveryHandler must persist external effects idempotently using the
// event ID. A crash after the effect and before acknowledgement causes replay.
type EventDeliveryHandler func(context.Context, DurableEvent) EventFailure

// EventRecoveryProbe is supplied by the trusted host for a dependency. A true
// result permits a bounded automatic retry of a temporarily paused cursor.
type EventRecoveryProbe func(context.Context, string) bool

// EventPause identifies a paused ordering key without exposing event payloads.
type EventPause struct {
	Namespace, Subscriber, OrderingKey string
	Failure                            EventFailure
	RecoveryRounds                     int
}

type EventDeliveryConfig struct {
	Namespace        string
	Subscriber       string
	PageSize         int
	Concurrency      int
	PollInterval     time.Duration
	OperationTimeout time.Duration
	Handler          EventDeliveryHandler
	RecoveryProbe    EventRecoveryProbe
	// Observe receives errors without payloads or credentials. It must return promptly.
	Observe  func(error)
	OnPaused func(EventPause)
}

// DeliverEvents scans the journal until cancellation. Each ordering key is
// processed serially within this runner. Other runners may redeliver the same
// event, so handlers must be idempotent across processes.
func (s *Store) DeliverEvents(ctx context.Context, cfg EventDeliveryConfig) error {
	if ctx == nil || cfg.Handler == nil || cfg.RecoveryProbe == nil || cfg.Observe == nil || cfg.OnPaused == nil ||
		cfg.PageSize < 1 || cfg.PageSize > s.maxEventPageSize() || cfg.Concurrency < 1 || cfg.Concurrency > 256 ||
		cfg.PollInterval <= 0 || cfg.PollInterval > time.Hour || cfg.OperationTimeout <= 0 || cfg.OperationTimeout > time.Hour {
		return ErrModuleDataInvalid
	}
	policy, err := s.eventConfig(cfg.Namespace)
	if err != nil || !containsSubscriber(policy.Subscribers, cfg.Subscriber) {
		return ErrModuleDataInvalid
	}
	partitions := s.namespaces[cfg.Namespace].placement.Partitions
	for {
		for part := uint32(0); part < partitions; part++ {
			cursor := ""
			for {
				if err := ctx.Err(); err != nil {
					return err
				}
				op, cancel := context.WithTimeout(ctx, cfg.OperationTimeout)
				keys, next, err := s.ListEventKeys(op, cfg.Namespace, part, cursor, cfg.PageSize)
				cancel()
				if err != nil {
					cfg.Observe(err)
					break
				}
				var wg sync.WaitGroup
				slots := make(chan struct{}, cfg.Concurrency)
				for _, key := range keys {
					select {
					case slots <- struct{}{}:
					case <-ctx.Done():
						wg.Wait()
						return ctx.Err()
					}
					wg.Add(1)
					go func(key string) {
						defer wg.Done()
						defer func() { <-slots }()
						op, cancel := context.WithTimeout(ctx, cfg.OperationTimeout)
						defer cancel()
						if err := s.deliverEvent(op, cfg, key); err != nil && !errors.Is(err, ErrModuleDataNotFound) &&
							!errors.Is(err, ErrEventDeferred) && !errors.Is(err, ErrEventPaused) && !errors.Is(err, ErrModuleDataConflict) {
							cfg.Observe(err)
						}
						// Pruning checks every subscriber and the retention deadline.
						if _, err := s.PruneEvents(op, cfg.Namespace, key, cfg.PageSize); err != nil && !errors.Is(err, ErrModuleDataConflict) {
							cfg.Observe(err)
						}
					}(key)
				}
				wg.Wait()
				if next == "" {
					break
				}
				if next == cursor {
					cfg.Observe(ErrModuleDataInvalid)
					break
				}
				cursor = next
			}
			// Recover transfers left by a stopped writer, including grants
			// for partitions whose commit never completed.
			op, cancel := context.WithTimeout(ctx, cfg.OperationTimeout)
			err := s.ReclaimEventQuota(op, cfg.Namespace, part)
			cancel()
			if err != nil && !errors.Is(err, ErrModuleDataConflict) {
				cfg.Observe(err)
			}
		}
		timer := time.NewTimer(cfg.PollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (s *Store) maxEventPageSize() int {
	if s == nil {
		return 0
	}
	return s.limits.MaxPageSize
}

func (s *Store) deliverEvent(ctx context.Context, cfg EventDeliveryConfig, key string) error {
	event, err := s.NextEvent(ctx, cfg.Namespace, key, cfg.Subscriber)
	if errors.Is(err, ErrEventPaused) {
		_, _, cursor, e := s.eventKeys(cfg.Namespace, key, cfg.Subscriber)
		if e != nil {
			return e
		}
		var state eventCursor
		if _, e = s.internalRead(ctx, cursor, &state); e != nil {
			return e
		}
		if state.Paused == "" {
			return ErrModuleDataConflict
		}
		policy, e := s.eventConfig(cfg.Namespace)
		if e != nil {
			return e
		}
		cfg.OnPaused(EventPause{Namespace: cfg.Namespace, Subscriber: cfg.Subscriber, OrderingKey: key, Failure: EventFailure(state.Paused), RecoveryRounds: state.RecoveryRounds})
		if state.Paused != string(EventTemporary) || state.RecoveryRounds >= policy.MaxRecoveryRounds || !cfg.RecoveryProbe(ctx, key) {
			return ErrEventPaused
		}
		if err = s.ResumeEvent(ctx, cfg.Namespace, key, cfg.Subscriber, false); err != nil {
			return err
		}
		event, err = s.NextEvent(ctx, cfg.Namespace, key, cfg.Subscriber)
	}
	if err != nil {
		return err
	}
	failure := cfg.Handler(ctx, event)
	if err := ctx.Err(); err != nil {
		return err
	}
	switch failure {
	case "":
		return s.AckEvent(ctx, cfg.Namespace, key, cfg.Subscriber, event.Sequence, event.ID)
	case EventTemporary, EventPermanent:
		return s.FailEvent(ctx, cfg.Namespace, key, cfg.Subscriber, event.Sequence, event.ID, failure)
	default:
		return ErrModuleDataInvalid
	}
}
