// Package ephemeral implements bounded, process-local Core record storage.
package ephemeral

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"sort"
	"strconv"
	"sync"
	"time"

	d "github.com/Zubrium/core/domain/data"
)

type memoryKey struct {
	owner string
	d.Key
}
type entry struct {
	record d.Record
	size   int64
}

// ModuleData is shared by all ephemeral namespaces in one Core runtime.
type ModuleData struct {
	mu             sync.Mutex
	generation     string
	counter        uint64
	maxRecords     int
	maxBytes, used int64
	records        map[memoryKey]entry
	now            func() time.Time
	closed         bool
}

func NewModuleData(maxRecords int, maxBytes int64) (*ModuleData, error) {
	if maxRecords <= 0 || maxRecords > 1000000 || maxBytes <= 0 || maxBytes > 1<<40 {
		return nil, d.ErrInvalid
	}
	var generation [16]byte
	if _, err := rand.Read(generation[:]); err != nil {
		return nil, err
	}
	return &ModuleData{generation: hex.EncodeToString(generation[:]), maxRecords: maxRecords, maxBytes: maxBytes, records: make(map[memoryKey]entry), now: time.Now}, nil
}

func (m *ModuleData) Close() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	m.records = nil
	m.used = 0
}
func (m *ModuleData) ready(ctx context.Context) error {
	if ctx == nil || m.closed {
		return d.ErrInvalid
	}
	return ctx.Err()
}
func expired(r d.Record, now time.Time) bool { return r.ExpiresAt != nil && !r.ExpiresAt.After(now) }
func clone(r d.Record) d.Record {
	r.Payload = bytes.Clone(r.Payload)
	r.IndexData = bytes.Clone(r.IndexData)
	if r.ExpiresAt != nil {
		v := *r.ExpiresAt
		r.ExpiresAt = &v
	}
	return r
}
func (m *ModuleData) Get(ctx context.Context, owner string, k d.Key) (d.Record, error) {
	return m.get(ctx, owner, k, false)
}
func (m *ModuleData) GetExpired(ctx context.Context, owner string, k d.Key) (d.Record, error) {
	return m.get(ctx, owner, k, true)
}
func (m *ModuleData) get(ctx context.Context, owner string, k d.Key, onlyExpired bool) (d.Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.ready(ctx); err != nil {
		return d.Record{}, err
	}
	e, ok := m.records[memoryKey{owner, k}]
	if !ok || expired(e.record, m.now()) != onlyExpired {
		return d.Record{}, d.ErrNotFound
	}
	return clone(e.record), nil
}
func (m *ModuleData) Put(ctx context.Context, owner string, k d.Key, v d.Value, expected d.Revision, _, _ int) (d.Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.ready(ctx); err != nil {
		return d.Record{}, err
	}
	rows, err := m.applyFor(owner, []d.Mutation{{Key: k, Value: &v, ExpectedRevision: expected}}, true)
	if err != nil {
		return d.Record{}, err
	}
	return clone(rows[memoryKey{owner, k}].record), nil
}
func (m *ModuleData) Delete(ctx context.Context, owner string, k d.Key, expected d.Revision) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.ready(ctx); err != nil {
		return err
	}
	if _, ok := m.records[memoryKey{owner, k}]; !ok {
		return d.ErrNotFound
	}
	_, err := m.applyFor(owner, []d.Mutation{{Key: k, ExpectedRevision: expected}}, false)
	return err
}
func (m *ModuleData) Batch(ctx context.Context, owner string, mutations []d.Mutation, _, _, _, _ int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.ready(ctx); err != nil {
		return err
	}
	_, err := m.applyFor(owner, mutations, false)
	return err
}
func recordSize(k memoryKey, r d.Record) int64 {
	return int64(256 + len(k.owner) + len(k.Namespace) + len(k.ScopeType) + len(k.ScopeID) + len(k.RecordKey) + len(r.Payload) + len(r.IndexData))
}
func (m *ModuleData) applyFor(owner string, mutations []d.Mutation, pruneOnFailure bool) (map[memoryKey]entry, error) {
	if len(mutations) == 0 {
		return nil, d.ErrInvalid
	}
	now := m.now()
	changes := make(map[memoryKey]*entry, len(mutations))
	count, used, counter := len(m.records), m.used, m.counter
	for _, mutation := range mutations {
		k := memoryKey{owner, mutation.Key}
		if _, duplicate := changes[k]; duplicate {
			return nil, d.ErrInvalid
		}
		if !mutation.ExpectedRevision.Valid() {
			return nil, d.ErrInvalid
		}
		old, exists := m.records[k]
		if exists && expired(old.record, now) && mutation.Value != nil {
			if mutation.ExpectedRevision != "" {
				return nil, d.ErrConflict
			}
			// Replace the expired entry as a new record.
		}
		if mutation.ExpectedRevision == "" {
			if mutation.Value == nil {
				return nil, d.ErrInvalid
			}
			if exists && !expired(old.record, now) {
				return nil, d.ErrConflict
			}
		} else {
			if !exists {
				return nil, d.ErrConflict
			}
			if old.record.Revision != mutation.ExpectedRevision {
				return nil, d.ErrConflict
			}
		}
		if exists {
			count--
			used -= old.size
		}
		if mutation.Value == nil {
			changes[k] = nil
			continue
		}
		v := *mutation.Value
		if v.TTL <= 0 {
			return nil, d.ErrInvalid
		}
		expires := now.Add(v.TTL)
		if !expires.After(now) || expires.Sub(now) != v.TTL {
			return nil, d.ErrInvalid
		}
		if counter == math.MaxUint64 {
			return nil, d.ErrLimit
		}
		counter++
		revision := d.Revision("e:" + m.generation + ":" + strconv.FormatUint(counter, 10))
		r := d.Record{Payload: bytes.Clone(v.Payload), PayloadVersion: v.PayloadVersion, IndexData: bytes.Clone(v.IndexData), Revision: revision, ExpiresAt: &expires, CreatedAt: now.Round(0).UTC(), UpdatedAt: now.Round(0).UTC()}
		if len(r.IndexData) == 0 {
			r.IndexData = json.RawMessage("{}")
		}
		if exists && !expired(old.record, now) {
			r.CreatedAt = old.record.CreatedAt
		}
		e := entry{record: r, size: recordSize(k, r)}
		changes[k] = &e
		count++
		used += e.size
	}
	if count > m.maxRecords || used > m.maxBytes {
		var prune []memoryKey
		for k, e := range m.records {
			if _, changed := changes[k]; !changed && expired(e.record, now) {
				prune = append(prune, k)
				count--
				used -= e.size
			}
		}
		if count > m.maxRecords || used > m.maxBytes {
			if pruneOnFailure {
				for _, k := range prune {
					m.used -= m.records[k].size
					delete(m.records, k)
				}
			}
			return nil, d.ErrLimit
		}
		for _, k := range prune {
			delete(m.records, k)
		}
	}
	result := make(map[memoryKey]entry, len(changes))
	for k, e := range changes {
		if e == nil {
			delete(m.records, k)
		} else {
			m.records[k] = *e
			result[k] = *e
		}
	}
	m.used, m.counter = used, counter
	return result, nil
}

func (m *ModuleData) List(ctx context.Context, owner, namespace, scopeType, scopeID, after string, selectors []d.ContainmentSelector, limit int) ([]d.Key, []d.Record, string, error) {
	return m.list(ctx, owner, namespace, scopeType, scopeID, after, selectors, limit, false)
}
func (m *ModuleData) ListExpired(ctx context.Context, owner, namespace, scopeType, scopeID, after string, limit int) ([]d.Key, []d.Record, string, error) {
	return m.list(ctx, owner, namespace, scopeType, scopeID, after, nil, limit, true)
}
func (m *ModuleData) list(ctx context.Context, owner, namespace, scopeType, scopeID, after string, selectors []d.ContainmentSelector, limit int, onlyExpired bool) ([]d.Key, []d.Record, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.ready(ctx); err != nil {
		return nil, nil, "", err
	}
	if limit < 1 || limit > 1000 {
		return nil, nil, "", d.ErrInvalid
	}
	compiled, err := compileSelectors(selectors)
	if err != nil {
		return nil, nil, "", err
	}
	now := m.now()
	keys := make([]d.Key, 0)
	for k, e := range m.records {
		if err := ctx.Err(); err != nil {
			return nil, nil, "", err
		}
		if k.owner != owner || k.Namespace != namespace || k.ScopeType != scopeType || k.ScopeID != scopeID || k.RecordKey <= after || expired(e.record, now) != onlyExpired {
			continue
		}
		match, err := matches(e.record.IndexData, compiled)
		if err != nil {
			return nil, nil, "", err
		}
		if match {
			keys = append(keys, k.Key)
		}
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].RecordKey < keys[j].RecordKey })
	next := ""
	if len(keys) > limit {
		keys = keys[:limit]
		next = keys[len(keys)-1].RecordKey
	}
	rows := make([]d.Record, len(keys))
	for i, k := range keys {
		rows[i] = clone(m.records[memoryKey{owner, k}].record)
	}
	return keys, rows, next, nil
}

func decode(b []byte) (map[string]any, error) {
	var v map[string]any
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	if err := dec.Decode(&v); err != nil || v == nil {
		return nil, d.ErrInvalid
	}
	return v, nil
}

type compiledSelectors [][]map[string]any

func compileSelectors(selectors []d.ContainmentSelector) (compiledSelectors, error) {
	var result compiledSelectors
	for _, selector := range selectors {
		if len(selector.Alternatives) == 0 {
			return nil, d.ErrInvalid
		}
		alternatives := make([]map[string]any, 0, len(selector.Alternatives))
		for _, raw := range selector.Alternatives {
			fragment, err := decode(raw)
			if err != nil {
				return nil, err
			}
			alternatives = append(alternatives, fragment)
		}
		result = append(result, alternatives)
	}
	return result, nil
}

func matches(index []byte, selectors compiledSelectors) (bool, error) {
	if len(selectors) == 0 {
		return true, nil
	}
	object, err := decode(index)
	if err != nil {
		return false, err
	}
	for _, alternatives := range selectors {
		found := false
		for _, fragment := range alternatives {
			ok := true
			for k, want := range fragment {
				actual, exists := object[k]
				if !exists || !contains(actual, want) {
					ok = false
					break
				}
			}
			if ok {
				found = true
				break
			}
		}
		if !found {
			return false, nil
		}
	}
	return true, nil
}
func contains(actual, want any) bool {
	switch w := want.(type) {
	case json.Number:
		a, ok := actual.(json.Number)
		if !ok {
			return false
		}
		x, xok := new(big.Rat).SetString(string(a))
		y, yok := new(big.Rat).SetString(string(w))
		return xok && yok && x.Cmp(y) == 0
	case []any:
		a, ok := actual.([]any)
		if !ok {
			return false
		}
		for _, item := range w {
			found := false
			for _, v := range a {
				if contains(v, item) {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		return true
	default:
		return fmt.Sprint(actual) == fmt.Sprint(want) && fmt.Sprintf("%T", actual) == fmt.Sprintf("%T", want)
	}
}

var _ d.Repository = (*ModuleData)(nil)
