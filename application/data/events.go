package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"time"

	coredata "github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
)

// EventConfig bounds the durable journal and its transferable partition quotas.
type EventConfig struct {
	Subscribers                      []string
	Retention                        time.Duration
	MaxPartitionBytes                int64
	MaxTotalBytes                    int64
	InitialPartitionBytes            int64
	QuotaTransferBytes               int64
	QuotaReclaimDelay                time.Duration
	MaxPendingPerSubscriber          int64
	MaxPendingPerSubscriberPartition int64
	MaxAttempts                      int
	MaxRecoveryRounds                int
	RetryDelay                       time.Duration
}

func (c EventConfig) valid() bool {
	if len(c.Subscribers) == 0 || len(c.Subscribers) > 64 || c.Retention <= 0 || c.Retention > 365*24*time.Hour ||
		c.MaxPartitionBytes <= 0 || c.MaxTotalBytes < c.MaxPartitionBytes ||
		c.InitialPartitionBytes <= 0 || c.InitialPartitionBytes > c.MaxPartitionBytes ||
		c.QuotaTransferBytes <= 0 || c.QuotaTransferBytes > c.MaxPartitionBytes ||
		c.QuotaReclaimDelay <= 0 || c.QuotaReclaimDelay > 365*24*time.Hour ||
		c.MaxPendingPerSubscriber <= 0 || c.MaxPendingPerSubscriberPartition <= 0 ||
		c.MaxPendingPerSubscriberPartition > c.MaxPendingPerSubscriber || c.MaxAttempts < 1 || c.MaxAttempts > 100 ||
		c.MaxRecoveryRounds < 0 || c.MaxRecoveryRounds > 100 || c.RetryDelay <= 0 || c.RetryDelay > 24*time.Hour {
		return false
	}
	seen := map[string]bool{}
	for _, s := range c.Subscribers {
		if !moduleNamePattern.MatchString(s) || seen[s] {
			return false
		}
		seen[s] = true
	}
	return true
}

type EventRequest struct {
	OrderingKey string
	Payload     json.RawMessage
}

type DurableEvent struct {
	ID          string
	OrderingKey string
	Sequence    int64
	Payload     json.RawMessage
	CreatedAt   time.Time
	Subscribers []string
	Bytes       int64
}

type eventHead struct {
	OrderingKey string
	Sequence    int64
	Pruned      int64
}
type eventCursor struct {
	Sequence       int64
	Attempts       int
	RecoveryRounds int
	Paused         string
	RetryAt        time.Time
}
type eventUsage struct {
	Policy         string
	Bytes          int64
	Limit          int64
	QuotaSequence  uint64
	QuotaDelta     int64
	QuotaUpdatedAt time.Time
	Pending        map[string]int64
}

func eventPolicy(cfg *EventConfig) string {
	h, _ := commitHash(cfg)
	return h
}

func validEventUsage(usage eventUsage, cfg *EventConfig) bool {
	if !(usage.Policy == eventPolicy(cfg) && usage.Limit >= cfg.InitialPartitionBytes &&
		usage.Limit <= cfg.MaxPartitionBytes && usage.Bytes >= 0 && usage.Bytes <= usage.Limit && usage.Pending != nil &&
		(usage.QuotaSequence != 0 || usage.QuotaDelta == 0) &&
		(usage.QuotaSequence == 0 || !usage.QuotaUpdatedAt.IsZero()) &&
		usage.QuotaDelta >= -cfg.MaxPartitionBytes && usage.QuotaDelta <= cfg.MaxPartitionBytes) {
		return false
	}
	for sub, count := range usage.Pending {
		if !containsSubscriber(cfg.Subscribers, sub) || count < 0 || count > cfg.MaxPendingPerSubscriberPartition {
			return false
		}
	}
	return true
}

func internalKey(ns string, part uint32, key string) coredata.Key {
	return coredata.Key{Namespace: ns, ScopeType: topology.InternalScope, ScopeID: strconv.FormatUint(uint64(part), 10), RecordKey: key}
}

func eventKeyHash(key string) string {
	h, _ := commitHash(key)
	return h
}

func (s *Store) eventConfig(ns string) (*EventConfig, error) {
	if s == nil {
		return nil, ErrModuleDataInvalid
	}
	n, ok := s.namespaces[ns]
	if !ok || n.commit == nil || n.commit.Events == nil {
		return nil, ErrModuleDataInvalid
	}
	return n.commit.Events, nil
}

// EventPartition returns the partition that must also contain the mutations
// associated with this ordering key.
func (s *Store) EventPartition(namespace, orderingKey string) (uint32, error) {
	if _, err := s.eventConfig(namespace); err != nil || !validModuleDataText(orderingKey, 256) {
		return 0, ErrModuleDataInvalid
	}
	p := s.namespaces[namespace].placement
	return topology.PartitionFor(p, coredata.Key{Namespace: namespace, ScopeType: "event", ScopeID: orderingKey, RecordKey: orderingKey})
}

func (s *Store) internalRead(ctx context.Context, key coredata.Key, dst any) (coredata.Revision, error) {
	r, err := s.repo(key.Namespace).Get(ctx, s.moduleID, key)
	if errors.Is(err, ErrModuleDataNotFound) {
		return "", nil
	}
	if err != nil {
		return "", moduleDataStoreError(err)
	}
	if r.PayloadVersion != 1 || json.Unmarshal(r.Payload, dst) != nil {
		return "", ErrModuleDataInvalid
	}
	return r.Revision, nil
}

func internalMutation(key coredata.Key, rev coredata.Revision, value any) (coredata.Mutation, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return coredata.Mutation{}, ErrModuleDataInvalid
	}
	return coredata.Mutation{Key: key, ExpectedRevision: rev, Value: &coredata.Value{Payload: raw, PayloadVersion: 1}}, nil
}

func (s *Store) prepareEvents(ctx context.Context, ns string, part uint32, token string, requests []EventRequest, cfg *EventConfig) ([]coredata.Mutation, error) {
	for attempt := 0; attempt < quotaAttempts; attempt++ {
		ops, err := s.prepareEventsOnce(ctx, ns, part, token, requests, cfg)
		var needed *eventQuotaNeeded
		if !errors.As(err, &needed) {
			return ops, err
		}
		if err = s.growEventQuota(ctx, ns, part, needed.bytes); err != nil {
			return nil, err
		}
	}
	return nil, ErrModuleDataConflict
}

func (s *Store) prepareEventsOnce(ctx context.Context, ns string, part uint32, token string, requests []EventRequest, cfg *EventConfig) ([]coredata.Mutation, error) {
	if cfg == nil || len(requests) > s.limits.MaxBatchOperations {
		return nil, ErrModuleDataInvalid
	}
	usageKey := internalKey(ns, part, "event:usage")
	usage, usageRev, err := s.readQuotaUsage(ctx, ns, part, cfg)
	if err != nil {
		return nil, err
	}
	if !validEventUsage(usage, cfg) {
		return nil, ErrModuleDataInvalid
	}
	type headState struct {
		key  coredata.Key
		rev  coredata.Revision
		head eventHead
	}
	heads := map[string]*headState{}
	var ops []coredata.Mutation
	for i, request := range requests {
		p, e := s.EventPartition(ns, request.OrderingKey)
		if e != nil || p != part || !json.Valid(request.Payload) || len(request.Payload) > s.limits.MaxPayloadBytes {
			return nil, ErrModuleDataInvalid
		}
		hash := eventKeyHash(request.OrderingKey)
		h := heads[hash]
		if h == nil {
			h = &headState{key: internalKey(ns, part, "event:head:"+hash)}
			h.rev, e = s.internalRead(ctx, h.key, &h.head)
			if e != nil {
				return nil, e
			}
			if h.rev != "" && h.head.OrderingKey != request.OrderingKey {
				return nil, ErrModuleDataInvalid
			}
			h.head.OrderingKey = request.OrderingKey
			heads[hash] = h
		}
		if h.head.Sequence == math.MaxInt64 {
			return nil, ErrModuleDataLimitExceeded
		}
		h.head.Sequence++
		id, _ := commitHash(struct {
			Module, Namespace, Token string
			Partition                uint32
			Index                    int
		}{s.moduleID, ns, token, part, i})
		event := DurableEvent{ID: id, OrderingKey: request.OrderingKey, Sequence: h.head.Sequence, Payload: append(json.RawMessage(nil), request.Payload...), CreatedAt: time.Now().UTC(), Subscribers: append([]string(nil), cfg.Subscribers...)}
		// Include the serialized Bytes field itself in the journal budget.
		for {
			raw, e := json.Marshal(event)
			if e != nil {
				return nil, ErrModuleDataInvalid
			}
			size := int64(len(raw))
			if event.Bytes == size {
				break
			}
			event.Bytes = size
		}
		if event.Bytes > cfg.MaxPartitionBytes-usage.Bytes {
			return nil, ErrModuleDataLimitExceeded
		}
		if event.Bytes > usage.Limit-usage.Bytes {
			return nil, &eventQuotaNeeded{bytes: usage.Bytes + event.Bytes}
		}
		usage.Bytes += event.Bytes
		for _, sub := range cfg.Subscribers {
			if usage.Pending[sub] >= cfg.MaxPendingPerSubscriberPartition {
				return nil, ErrModuleDataLimitExceeded
			}
			usage.Pending[sub]++
		}
		key := internalKey(ns, part, fmt.Sprintf("event:item:%s:%020d", hash, event.Sequence))
		op, e := internalMutation(key, "", event)
		if e != nil {
			return nil, e
		}
		ops = append(ops, op)
	}
	for _, h := range heads {
		op, e := internalMutation(h.key, h.rev, h.head)
		if e != nil {
			return nil, e
		}
		ops = append(ops, op)
	}
	op, err := internalMutation(usageKey, usageRev, usage)
	if err != nil {
		return nil, err
	}
	return append(ops, op), nil
}

func (s *Store) eventKeys(ns, ordering, subscriber string) (uint32, coredata.Key, coredata.Key, error) {
	cfg, err := s.eventConfig(ns)
	if err != nil {
		return 0, coredata.Key{}, coredata.Key{}, err
	}
	allowed := false
	for _, sub := range cfg.Subscribers {
		if sub == subscriber {
			allowed = true
		}
	}
	if !allowed {
		return 0, coredata.Key{}, coredata.Key{}, ErrModuleDataInvalid
	}
	part, err := s.EventPartition(ns, ordering)
	if err != nil {
		return 0, coredata.Key{}, coredata.Key{}, err
	}
	hash := eventKeyHash(ordering)
	return part, internalKey(ns, part, "event:head:"+hash), internalKey(ns, part, "event:cursor:"+hash+":"+subscriber), nil
}

func eventItem(head coredata.Key, sequence int64) coredata.Key {
	head.RecordKey = strings.Replace(head.RecordKey, "event:head:", "event:item:", 1) + fmt.Sprintf(":%020d", sequence)
	return head
}

// NextEvent returns the first unacknowledged event for this subscriber and key.
// Redelivery retains the same ID until AckEvent commits.
func (s *Store) NextEvent(ctx context.Context, namespace, orderingKey, subscriber string) (DurableEvent, error) {
	_, head, cursor, err := s.eventKeys(namespace, orderingKey, subscriber)
	if err != nil || ctx == nil {
		return DurableEvent{}, ErrModuleDataInvalid
	}
	cfg, _ := s.eventConfig(namespace)
	part, _, _, _ := s.eventKeys(namespace, orderingKey, subscriber)
	var usage eventUsage
	usageRev, e := s.internalRead(ctx, internalKey(namespace, part, "event:usage"), &usage)
	if e != nil {
		return DurableEvent{}, e
	}
	if usageRev == "" {
		return DurableEvent{}, ErrModuleDataNotFound
	}
	if !validEventUsage(usage, cfg) {
		return DurableEvent{}, ErrModuleDataInvalid
	}
	var c eventCursor
	if _, err = s.internalRead(ctx, cursor, &c); err != nil {
		return DurableEvent{}, err
	}
	if c.Paused != "" {
		return DurableEvent{}, ErrEventPaused
	}
	if time.Now().UTC().Before(c.RetryAt) {
		return DurableEvent{}, ErrEventDeferred
	}
	if c.Sequence == math.MaxInt64 {
		return DurableEvent{}, ErrModuleDataLimitExceeded
	}
	var event DurableEvent
	rev, err := s.internalRead(ctx, eventItem(head, c.Sequence+1), &event)
	if err != nil {
		return DurableEvent{}, err
	}
	if rev == "" {
		return DurableEvent{}, ErrModuleDataNotFound
	}
	if event.OrderingKey != orderingKey || event.Sequence != c.Sequence+1 || !containsSubscriber(event.Subscribers, subscriber) {
		return DurableEvent{}, ErrModuleDataInvalid
	}
	return event, nil
}

func containsSubscriber(list []string, sub string) bool {
	for _, s := range list {
		if s == sub {
			return true
		}
	}
	return false
}

// AckEvent advances only the next event for this key. An already acknowledged
// event is accepted only when its immutable ID matches the stored event.
func (s *Store) AckEvent(ctx context.Context, namespace, orderingKey, subscriber string, sequence int64, id string) error {
	part, head, cursor, err := s.eventKeys(namespace, orderingKey, subscriber)
	if err != nil || ctx == nil || sequence < 1 || id == "" {
		return ErrModuleDataInvalid
	}
	var c eventCursor
	cursorRev, err := s.internalRead(ctx, cursor, &c)
	if err != nil {
		return err
	}
	var event DurableEvent
	eventRev, err := s.internalRead(ctx, eventItem(head, sequence), &event)
	if err != nil {
		return err
	}
	if eventRev == "" || event.ID != id || event.OrderingKey != orderingKey || !containsSubscriber(event.Subscribers, subscriber) {
		return ErrModuleDataConflict
	}
	if sequence <= c.Sequence {
		return nil
	}
	if sequence != c.Sequence+1 {
		return ErrModuleDataConflict
	}
	usageKey := internalKey(namespace, part, "event:usage")
	var usage eventUsage
	usageRev, err := s.internalRead(ctx, usageKey, &usage)
	if err != nil {
		return err
	}
	cfg, _ := s.eventConfig(namespace)
	if usageRev == "" || !validEventUsage(usage, cfg) || usage.Pending[subscriber] < 1 {
		return ErrModuleDataInvalid
	}
	usage.Pending[subscriber]--
	c = eventCursor{Sequence: sequence}
	a, err := internalMutation(cursor, cursorRev, c)
	if err != nil {
		return err
	}
	b, err := internalMutation(usageKey, usageRev, usage)
	if err != nil {
		return err
	}
	err = s.repo(namespace).Batch(ctx, s.moduleID, []coredata.Mutation{a, b}, s.limits.MaxBatchOperations, s.limits.MaxBatchBytes, s.limits.MaxPayloadBytes, s.limits.MaxIndexBytes)
	return moduleDataStoreError(err)
}

// PruneEvents removes an ordered prefix only after every subscriber has
// acknowledged it and the retention period has elapsed. The per-partition
// budget is released in the same transaction. The head and cursors remain.
func (s *Store) PruneEvents(ctx context.Context, namespace, orderingKey string, limit int) (int, error) {
	cfg, err := s.eventConfig(namespace)
	if err != nil || ctx == nil || limit < 1 || limit > s.limits.MaxPageSize {
		return 0, ErrModuleDataInvalid
	}
	part, err := s.EventPartition(namespace, orderingKey)
	if err != nil {
		return 0, err
	}
	hash := eventKeyHash(orderingKey)
	head := internalKey(namespace, part, "event:head:"+hash)
	var minimum int64 = math.MaxInt64
	for _, sub := range cfg.Subscribers {
		var cursor eventCursor
		_, err = s.internalRead(ctx, internalKey(namespace, part, "event:cursor:"+hash+":"+sub), &cursor)
		if err != nil {
			return 0, err
		}
		if cursor.Sequence < minimum {
			minimum = cursor.Sequence
		}
	}
	usageKey := internalKey(namespace, part, "event:usage")
	removed := 0
	for removed < limit {
		var h eventHead
		headRev, e := s.internalRead(ctx, head, &h)
		if e != nil {
			return removed, e
		}
		if headRev == "" || h.Pruned >= minimum || h.Pruned >= h.Sequence {
			return removed, nil
		}
		item := eventItem(head, h.Pruned+1)
		var event DurableEvent
		itemRev, e := s.internalRead(ctx, item, &event)
		if e != nil {
			return removed, e
		}
		if itemRev == "" || event.OrderingKey != orderingKey || event.Sequence != h.Pruned+1 || event.Bytes <= 0 {
			return removed, ErrModuleDataInvalid
		}
		if time.Now().UTC().Before(event.CreatedAt.Add(cfg.Retention)) {
			return removed, nil
		}
		var usage eventUsage
		usageRev, e := s.internalRead(ctx, usageKey, &usage)
		if e != nil {
			return removed, e
		}
		if usageRev == "" || !validEventUsage(usage, cfg) || event.Bytes > usage.Bytes {
			return removed, ErrModuleDataInvalid
		}
		usage.Bytes -= event.Bytes
		h.Pruned++
		a, e := internalMutation(usageKey, usageRev, usage)
		if e != nil {
			return removed, e
		}
		b, e := internalMutation(head, headRev, h)
		if e != nil {
			return removed, e
		}
		e = s.repo(namespace).Batch(ctx, s.moduleID, []coredata.Mutation{{Key: item, ExpectedRevision: itemRev}, a, b}, s.limits.MaxBatchOperations, s.limits.MaxBatchBytes, s.limits.MaxPayloadBytes, s.limits.MaxIndexBytes)
		if e != nil {
			return removed, moduleDataStoreError(e)
		}
		removed++
	}
	return removed, nil
}

// ListEventKeys discovers ordering keys in one bounded physical page. A page
// may contain no keys while Next is nonempty because internal records share
// the partition. Continue with Next until it is empty.
func (s *Store) ListEventKeys(ctx context.Context, namespace string, partition uint32, after string, limit int) ([]string, string, error) {
	cfg, err := s.eventConfig(namespace)
	if err != nil || ctx == nil || partition >= s.namespaces[namespace].placement.Partitions || limit < 1 || limit > s.limits.MaxPageSize {
		return nil, "", ErrModuleDataInvalid
	}
	_ = cfg
	keys, rows, next, err := s.repo(namespace).List(ctx, s.moduleID, namespace, topology.InternalScope, strconv.FormatUint(uint64(partition), 10), after, nil, limit)
	if err != nil {
		return nil, "", moduleDataStoreError(err)
	}
	var result []string
	for i, key := range keys {
		if !strings.HasPrefix(key.RecordKey, "event:head:") {
			continue
		}
		var h eventHead
		if json.Unmarshal(rows[i].Payload, &h) != nil || !validModuleDataText(h.OrderingKey, 256) {
			return nil, "", ErrModuleDataInvalid
		}
		if h.Pruned < h.Sequence {
			result = append(result, h.OrderingKey)
		}
	}
	return result, next, nil
}

var (
	ErrEventPaused   = errors.New("durable event delivery paused")
	ErrEventDeferred = errors.New("durable event delivery deferred")
)

type EventFailure string

const (
	EventTemporary EventFailure = "temporary"
	EventPermanent EventFailure = "permanent"
)

// FailEvent records a delivery failure without advancing the cursor. A
// permanent failure or exhausted retry budget pauses only this key/subscriber.
func (s *Store) FailEvent(ctx context.Context, namespace, orderingKey, subscriber string, sequence int64, id string, failure EventFailure) error {
	cfg, err := s.eventConfig(namespace)
	if err != nil || ctx == nil || failure != EventTemporary && failure != EventPermanent {
		return ErrModuleDataInvalid
	}
	_, _, cursor, err := s.eventKeys(namespace, orderingKey, subscriber)
	if err != nil {
		return err
	}
	event, err := s.NextEvent(ctx, namespace, orderingKey, subscriber)
	if err != nil {
		return err
	}
	if event.Sequence != sequence || event.ID != id {
		return ErrModuleDataConflict
	}
	var c eventCursor
	rev, err := s.internalRead(ctx, cursor, &c)
	if err != nil {
		return err
	}
	if c.Sequence+1 != sequence || c.Paused != "" {
		return ErrModuleDataConflict
	}
	c.Attempts++
	if failure == EventPermanent || c.Attempts >= cfg.MaxAttempts {
		c.Paused = string(failure)
		c.RetryAt = time.Time{}
	} else {
		c.RetryAt = time.Now().UTC().Add(cfg.RetryDelay)
	}
	op, err := internalMutation(cursor, rev, c)
	if err != nil {
		return err
	}
	return moduleDataStoreError(s.repo(namespace).Batch(ctx, s.moduleID, []coredata.Mutation{op}, s.limits.MaxBatchOperations, s.limits.MaxBatchBytes, s.limits.MaxPayloadBytes, s.limits.MaxIndexBytes))
}

// ResumeEvent handles a trusted dependency recovery signal. Permanent
// failures require an explicit operator retry.
func (s *Store) ResumeEvent(ctx context.Context, namespace, orderingKey, subscriber string, operatorRetry bool) error {
	cfg, err := s.eventConfig(namespace)
	if err != nil || ctx == nil {
		return ErrModuleDataInvalid
	}
	_, _, cursor, err := s.eventKeys(namespace, orderingKey, subscriber)
	if err != nil {
		return err
	}
	var c eventCursor
	rev, err := s.internalRead(ctx, cursor, &c)
	if err != nil {
		return err
	}
	if rev == "" || c.Paused == "" {
		return ErrModuleDataConflict
	}
	if !operatorRetry && (c.Paused != string(EventTemporary) || c.RecoveryRounds >= cfg.MaxRecoveryRounds) {
		return ErrEventPaused
	}
	if operatorRetry {
		c.RecoveryRounds = 0
	} else {
		c.RecoveryRounds++
	}
	c.Attempts = 0
	c.Paused = ""
	c.RetryAt = time.Time{}
	op, err := internalMutation(cursor, rev, c)
	if err != nil {
		return err
	}
	return moduleDataStoreError(s.repo(namespace).Batch(ctx, s.moduleID, []coredata.Mutation{op}, s.limits.MaxBatchOperations, s.limits.MaxBatchBytes, s.limits.MaxPayloadBytes, s.limits.MaxIndexBytes))
}
