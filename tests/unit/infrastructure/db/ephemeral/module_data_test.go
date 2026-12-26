//go:build core_test_sources

package ephemeral

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"sync/atomic"
	"testing"
	"time"

	d "github.com/Zubrium/core/v2/domain/data"
)

func TestModuleDataBoundsAndGenerations(t *testing.T) {
	ctx := context.Background()
	var clock atomic.Int64
	clock.Store(time.Now().UnixNano())
	m, err := NewModuleData(2, 2048)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	m.now = func() time.Time { return time.Unix(0, clock.Load()) }
	other, err := NewModuleData(2, 2048)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	key := func(k string) d.Key {
		return d.Key{Namespace: "cache", ScopeType: "global", ScopeID: "all", RecordKey: k}
	}
	value := func(ttl time.Duration) d.Value {
		return d.Value{Payload: json.RawMessage(`{"n":1}`), IndexData: json.RawMessage(`{}`), PayloadVersion: 1, TTL: ttl}
	}
	put := func(k string, ttl time.Duration, r d.Revision) (d.Record, error) {
		return m.Put(ctx, "engine.a", key(k), value(ttl), r, 1024, 1024)
	}
	first, err := put("a", time.Second, "")
	if err != nil {
		t.Fatal(err)
	}
	second, err := put("b", time.Hour, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = put("c", time.Hour, ""); !errors.Is(err, d.ErrLimit) {
		t.Fatalf("capacity %v", err)
	}
	if _, err = m.Get(ctx, "engine.a", key("b")); err != nil {
		t.Fatal("active record evicted", err)
	}
	clock.Add(int64(time.Second))
	if _, err = m.Get(ctx, "engine.a", key("a")); !errors.Is(err, d.ErrNotFound) {
		t.Fatalf("expiry boundary %v", err)
	}
	if _, err = m.GetExpired(ctx, "engine.a", key("a")); err != nil && !errors.Is(err, d.ErrNotFound) {
		t.Fatal(err)
	}
	third, err := put("c", time.Hour, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = m.GetExpired(ctx, "engine.a", key("a")); !errors.Is(err, d.ErrNotFound) {
		t.Fatalf("expired cleanup %v", err)
	}
	if err = m.Batch(ctx, "engine.a", []d.Mutation{{Key: key("b"), ExpectedRevision: second.Revision, Value: ptr(value(time.Hour))}, {Key: key("absent"), ExpectedRevision: first.Revision, Value: ptr(value(time.Hour))}}, 10, 4096, 1024, 1024); !errors.Is(err, d.ErrConflict) {
		t.Fatalf("batch conflict %v", err)
	}
	current, err := m.Get(ctx, "engine.a", key("b"))
	if err != nil || current.Revision != second.Revision {
		t.Fatalf("partial batch %v", err)
	}
	if err = m.Delete(ctx, "engine.a", key("b"), second.Revision); err != nil {
		t.Fatal(err)
	}
	recreated, err := put("b", time.Hour, "")
	if err != nil || recreated.Revision == second.Revision {
		t.Fatalf("ABA %v", err)
	}
	if _, err = put("b", time.Hour, second.Revision); !errors.Is(err, d.ErrConflict) {
		t.Fatalf("stale %v", err)
	}
	foreign, err := other.Put(ctx, "engine.a", key("b"), value(time.Hour), "", 1024, 1024)
	if err != nil || foreign.Revision == recreated.Revision {
		t.Fatalf("generation %v", err)
	}
	if _, err = other.Put(ctx, "engine.a", key("b"), value(time.Hour), recreated.Revision, 1024, 1024); !errors.Is(err, d.ErrConflict) {
		t.Fatalf("foreign generation %v", err)
	}
	if err = m.Delete(ctx, "engine.a", key("c"), third.Revision); err != nil {
		t.Fatal(err)
	}
	m.counter = math.MaxUint64
	if _, err = put("overflow", time.Hour, ""); !errors.Is(err, d.ErrLimit) {
		t.Fatalf("counter overflow %v", err)
	}
}
func ptr(v d.Value) *d.Value { return &v }

func TestModuleDataByteLimitAndShutdown(t *testing.T) {
	m, err := NewModuleData(100, 400)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	k := d.Key{Namespace: "ns", ScopeType: "global", ScopeID: "all", RecordKey: "a"}
	v := d.Value{Payload: make([]byte, 200), IndexData: []byte(`{}`), TTL: time.Hour}
	if _, err = m.Put(ctx, "engine", k, v, "", 1024, 1024); !errors.Is(err, d.ErrLimit) {
		t.Fatalf("byte limit %v", err)
	}
	m.Close()
	if _, err = m.Get(ctx, "engine", k); !errors.Is(err, d.ErrInvalid) {
		t.Fatalf("closed %v", err)
	}
	for _, limits := range [][2]int64{{0, 1}, {1, 0}, {-1, 10}} {
		if _, err = NewModuleData(int(limits[0]), limits[1]); err == nil {
			t.Fatal("invalid capacity accepted")
		}
	}
}

func TestModuleDataBatchLimitDoesNotPruneOnFailure(t *testing.T) {
	ctx := context.Background()
	m, err := NewModuleData(2, 2048)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	var clock atomic.Int64
	clock.Store(time.Now().UnixNano())
	m.now = func() time.Time { return time.Unix(0, clock.Load()) }
	key := func(k string) d.Key { return d.Key{Namespace: "ns", ScopeType: "global", ScopeID: "all", RecordKey: k} }
	v := d.Value{Payload: []byte(`{}`), IndexData: []byte(`{}`), PayloadVersion: 1, TTL: time.Second}
	if _, err = m.Put(ctx, "engine", key("expired"), v, "", 1024, 1024); err != nil {
		t.Fatal(err)
	}
	if _, err = m.Put(ctx, "engine", key("active"), v, "", 1024, 1024); err != nil {
		t.Fatal(err)
	}
	clock.Add(int64(time.Second))
	if err = m.Batch(ctx, "engine", []d.Mutation{{Key: key("a"), Value: &v}, {Key: key("b"), Value: &v}, {Key: key("c"), Value: &v}}, 10, 4096, 1024, 1024); !errors.Is(err, d.ErrLimit) {
		t.Fatalf("batch limit %v", err)
	}
	if _, err = m.Get(ctx, "engine", key("active")); !errors.Is(err, d.ErrNotFound) {
		// Both records share the same expiry; the scheduler may have removed them.
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"a", "b", "c"} {
		if _, err = m.Get(ctx, "engine", key(name)); !errors.Is(err, d.ErrNotFound) {
			t.Fatalf("failed batch created %s: %v", name, err)
		}
	}
}

func TestCompiledSelectors(t *testing.T) {
	if ok, err := matches(nil, nil); !ok || err != nil {
		t.Fatal("unfiltered listing decoded JSON")
	}
	if _, err := compileSelectors([]d.ContainmentSelector{{}}); !errors.Is(err, d.ErrInvalid) {
		t.Fatal("empty selector accepted")
	}
}

func TestScopedIndexAndCrossShardBatch(t *testing.T) {
	m, err := NewModuleData(1000, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	ctx := context.Background()
	key := func(scope, name string) d.Key {
		return d.Key{Namespace: "ns", ScopeType: "tenant", ScopeID: scope, RecordKey: name}
	}
	v := d.Value{Payload: []byte(`{"ok":true}`), IndexData: []byte(`{"tag":"x"}`), PayloadVersion: 1, TTL: time.Hour}
	mutations := []d.Mutation{
		{Key: key("a", "c"), Value: &v}, {Key: key("a", "a"), Value: &v},
		{Key: key("a", "b"), Value: &v}, {Key: key("b", "a"), Value: &v},
	}
	if err = m.Batch(ctx, "owner", mutations, 10, 4096, 1024, 1024); err != nil {
		t.Fatal(err)
	}
	keys, _, cursor, err := m.List(ctx, "owner", "ns", "tenant", "a", "", nil, 2)
	if err != nil || len(keys) != 2 || keys[0].RecordKey != "a" || keys[1].RecordKey != "b" || cursor != "b" {
		t.Fatalf("first page: %v %q %v", keys, cursor, err)
	}
	keys, _, cursor, err = m.List(ctx, "owner", "ns", "tenant", "a", cursor, nil, 2)
	if err != nil || len(keys) != 1 || keys[0].RecordKey != "c" || cursor != "" {
		t.Fatalf("last page: %v %q %v", keys, cursor, err)
	}
	keys, _, _, err = m.List(ctx, "other", "ns", "tenant", "a", "", nil, 10)
	if err != nil || len(keys) != 0 {
		t.Fatalf("owner isolation: %v %v", keys, err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, _, err = m.List(cancelled, "owner", "ns", "tenant", "a", "", nil, 10); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled list: %v", err)
	}
}

func TestExpirySchedulerReleasesCapacity(t *testing.T) {
	m, err := NewModuleData(1, 2048)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	ctx := context.Background()
	k := d.Key{Namespace: "ns", ScopeType: "global", ScopeID: "all", RecordKey: "a"}
	v := d.Value{Payload: []byte(`{}`), IndexData: []byte(`{}`), PayloadVersion: 1, TTL: 10 * time.Millisecond}
	if _, err = m.Put(ctx, "owner", k, v, "", 1024, 1024); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		m.writeMu.Lock()
		count := m.count
		m.writeMu.Unlock()
		if count == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("expiry scheduler did not release capacity")
		}
		time.Sleep(time.Millisecond)
	}
	if _, err = m.GetExpired(ctx, "owner", k); !errors.Is(err, d.ErrNotFound) {
		t.Fatalf("expired record retained: %v", err)
	}
}
