//go:build core_test_sources

package ephemeral

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"testing"
	"time"

	d "github.com/Zubrium/core/domain/data"
)

func TestModuleDataBoundsAndGenerations(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	m, err := NewModuleData(2, 2048)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	m.now = func() time.Time { return now }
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
	now = now.Add(time.Second)
	if _, err = m.Get(ctx, "engine.a", key("a")); !errors.Is(err, d.ErrNotFound) {
		t.Fatalf("expiry boundary %v", err)
	}
	if _, err = m.GetExpired(ctx, "engine.a", key("a")); err != nil {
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
	now := time.Now()
	m.now = func() time.Time { return now }
	key := func(k string) d.Key { return d.Key{Namespace: "ns", ScopeType: "global", ScopeID: "all", RecordKey: k} }
	v := d.Value{Payload: []byte(`{}`), IndexData: []byte(`{}`), PayloadVersion: 1, TTL: time.Second}
	if _, err = m.Put(ctx, "engine", key("expired"), v, "", 1024, 1024); err != nil {
		t.Fatal(err)
	}
	if _, err = m.Put(ctx, "engine", key("active"), v, "", 1024, 1024); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Second)
	if err = m.Batch(ctx, "engine", []d.Mutation{{Key: key("a"), Value: &v}, {Key: key("b"), Value: &v}, {Key: key("c"), Value: &v}}, 10, 4096, 1024, 1024); !errors.Is(err, d.ErrLimit) {
		t.Fatalf("batch limit %v", err)
	}
	if _, err = m.GetExpired(ctx, "engine", key("expired")); err != nil {
		t.Fatalf("failed batch changed expired records: %v", err)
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
