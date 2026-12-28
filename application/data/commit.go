package data

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	coredata "github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
)

// CommitConfig explicitly enables idempotent local commits for one namespace.
type CommitConfig struct {
	Operations map[string]time.Duration
	Events     *EventConfig
}

func (c CommitConfig) valid() bool {
	if len(c.Operations) == 0 || len(c.Operations) > 256 {
		return false
	}
	for op, ttl := range c.Operations {
		if !moduleNamePattern.MatchString(op) || ttl <= 0 || ttl > 365*24*time.Hour {
			return false
		}
	}
	return c.Events == nil || c.Events.valid()
}

// CommitToken includes its creation time in its identity. Reusing the same
// token after expiry is rejected even when its receipt has been removed.
type CommitToken struct {
	OperationID string
	Key         string
	IssuedAt    time.Time
}

type CommitRequest struct {
	Token     CommitToken
	Mutations []ModuleDataMutation
	Events    []EventRequest
	Result    json.RawMessage
}

type CommitResult struct {
	Result   json.RawMessage
	Replayed bool
}

type commitReceipt struct {
	Hash      string          `json:"hash"`
	Result    json.RawMessage `json:"result"`
	ExpiresAt time.Time       `json:"expires_at"`
}

func commitHash(v any) (string, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// Commit writes all mutations and the receipt in one partition transaction.
// A lost commit response must be resolved by submitting the identical token.
func (s *Store) Commit(ctx context.Context, request CommitRequest) (CommitResult, error) {
	if s == nil || ctx == nil || len(request.Mutations) == 0 || len(request.Mutations) >= s.limits.MaxBatchOperations ||
		!moduleNamePattern.MatchString(request.Token.OperationID) || !validModuleDataText(request.Token.Key, 256) ||
		request.Token.IssuedAt.IsZero() || len(request.Result) == 0 || !json.Valid(request.Result) || len(request.Result) > s.limits.MaxPayloadBytes {
		return CommitResult{}, ErrModuleDataInvalid
	}
	ns := request.Mutations[0].Key.Namespace
	cfg := s.namespaces[ns].commit
	if cfg == nil || validateModuleDataBatch(request.Mutations) != nil {
		return CommitResult{}, ErrModuleDataInvalid
	}
	policy := s.namespaces[ns].placement
	var part uint32
	ops := make([]coredata.Mutation, 0, len(request.Mutations)+1)
	total := 0
	for i, m := range request.Mutations {
		if !s.validateKey(m.Key) || !m.ExpectedRevision.Valid() {
			return CommitResult{}, ErrModuleDataInvalid
		}
		p, err := topology.PartitionFor(policy, m.Key)
		if err != nil || i > 0 && p != part {
			return CommitResult{}, ErrModuleDataInvalid
		}
		part = p
		var value *coredata.Value
		if m.Value != nil {
			v, n, err := s.validateValue(m.Key, *m.Value)
			if err != nil {
				return CommitResult{}, err
			}
			if n > s.limits.MaxBatchBytes-total {
				return CommitResult{}, ErrModuleDataLimitExceeded
			}
			total += n
			value = &v
		}
		ops = append(ops, coredata.Mutation{Key: m.Key, ExpectedRevision: m.ExpectedRevision, Value: value})
	}
	keys := make([]ModuleDataKey, len(request.Mutations))
	for i := range request.Mutations {
		keys[i] = request.Mutations[i].Key
	}
	release, err := s.admitKeys(ctx, keys...)
	if err != nil {
		return CommitResult{}, err
	}
	defer release()
	now := time.Now().UTC()
	issued := request.Token.IssuedAt.UTC()
	retention, registered := cfg.Operations[request.Token.OperationID]
	if !registered {
		return CommitResult{}, ErrModuleDataInvalid
	}
	expires := issued.Add(retention)
	if issued.After(now) || !now.Before(expires) {
		return CommitResult{}, ErrModuleDataInvalid
	}
	tokenID, err := commitHash(struct {
		Operation, Key string
		Issued         int64
	}{request.Token.OperationID, request.Token.Key, issued.UnixNano()})
	if err != nil {
		return CommitResult{}, ErrModuleDataInvalid
	}
	fingerprint, err := commitHash(request)
	if err != nil {
		return CommitResult{}, ErrModuleDataInvalid
	}
	key := coredata.Key{Namespace: ns, ScopeType: topology.InternalScope, ScopeID: strconv.FormatUint(uint64(part), 10), RecordKey: "receipt:" + tokenID}
	receipt, err := json.Marshal(commitReceipt{Hash: fingerprint, Result: request.Result, ExpiresAt: expires})
	if err != nil {
		return CommitResult{}, ErrModuleDataInvalid
	}
	if _, err = ValidateJSONBObject(receipt, s.limits.MaxPayloadBytes); err != nil {
		return CommitResult{}, err
	}
	if len(receipt)+2 > s.limits.MaxBatchBytes-total {
		return CommitResult{}, ErrModuleDataLimitExceeded
	}
	repo := s.repo(ns)
	read := func() (CommitResult, bool, error) {
		record, e := repo.Get(ctx, s.moduleID, key)
		if errors.Is(e, ErrModuleDataNotFound) {
			return CommitResult{}, false, nil
		}
		if e != nil {
			return CommitResult{}, false, moduleDataStoreError(e)
		}
		var old commitReceipt
		if json.Unmarshal(record.Payload, &old) != nil || old.Hash == "" || !old.ExpiresAt.Equal(expires) {
			return CommitResult{}, false, ErrModuleDataInvalid
		}
		if old.Hash != fingerprint {
			return CommitResult{}, false, ErrModuleDataConflict
		}
		return CommitResult{Result: append(json.RawMessage(nil), old.Result...), Replayed: true}, true, nil
	}
	if result, ok, e := read(); e != nil || ok {
		return result, e
	}
	if len(request.Events) > 0 {
		eventOps, err := s.prepareEvents(ctx, ns, part, tokenID, request.Events, cfg.Events)
		if err != nil {
			return CommitResult{}, err
		}
		ops = append(ops, eventOps...)
	}
	if len(ops) >= s.limits.MaxBatchOperations {
		return CommitResult{}, ErrModuleDataLimitExceeded
	}
	receiptValue := coredata.Value{Payload: receipt, PayloadVersion: 1}
	ops = append(ops, coredata.Mutation{Key: key, Value: &receiptValue})
	if err = ctx.Err(); err != nil {
		return CommitResult{}, err
	}
	err = repo.Batch(ctx, s.moduleID, ops, s.limits.MaxBatchOperations, s.limits.MaxBatchBytes, s.limits.MaxPayloadBytes, s.limits.MaxIndexBytes)
	if err == nil {
		s.notifyChanges(keys...)
		return CommitResult{Result: append(json.RawMessage(nil), request.Result...)}, nil
	}
	if !errors.Is(err, ErrModuleDataConflict) {
		return CommitResult{}, moduleDataStoreError(err)
	}
	if result, ok, e := read(); e != nil || ok {
		return result, e
	}
	return CommitResult{}, ErrModuleDataConflict
}

// PruneCommitReceipts removes expired receipts in bounded pages. The cursor is
// the last examined key, so live receipts do not prevent forward progress.
// Tokens are independently checked for expiry before any write.
func (s *Store) PruneCommitReceipts(ctx context.Context, namespace string, partition uint32, after string, limit int) (string, error) {
	if s == nil || ctx == nil || limit < 1 || limit > s.limits.MaxPageSize {
		return "", ErrModuleDataInvalid
	}
	ns, ok := s.namespaces[namespace]
	if !ok || ns.commit == nil || partition >= ns.placement.Partitions {
		return "", ErrModuleDataInvalid
	}
	scope := strconv.FormatUint(uint64(partition), 10)
	repo := s.repo(namespace)
	keys, records, next, err := repo.List(ctx, s.moduleID, namespace, topology.InternalScope, scope, after, nil, limit)
	if err != nil {
		return "", moduleDataStoreError(err)
	}
	now := time.Now().UTC()
	for i, k := range keys {
		if len(k.RecordKey) < len("receipt:") || k.RecordKey[:len("receipt:")] != "receipt:" {
			continue
		}
		var receipt commitReceipt
		if json.Unmarshal(records[i].Payload, &receipt) != nil || receipt.ExpiresAt.IsZero() {
			return "", ErrModuleDataInvalid
		}
		if !now.Before(receipt.ExpiresAt) {
			if err = repo.Delete(ctx, s.moduleID, k, records[i].Revision); err != nil && !errors.Is(err, ErrModuleDataConflict) && !errors.Is(err, ErrModuleDataNotFound) {
				return "", moduleDataStoreError(err)
			}
		}
	}
	return next, nil
}
