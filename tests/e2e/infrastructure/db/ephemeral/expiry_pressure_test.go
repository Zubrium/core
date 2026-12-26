//go:build core_test_sources

package ephemeral

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	d "github.com/Zubrium/core/v2/domain/data"
)

func TestEphemeralMassExpiryUnderCapacity(t *testing.T) {
	const expiredCount = 1000
	m, err := NewModuleData(expiredCount+1, 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	ctx := context.Background()
	key := func(scope, name string) d.Key {
		return d.Key{Namespace: "workload", ScopeType: "tenant", ScopeID: scope, RecordKey: name}
	}
	value := d.Value{Payload: []byte(`{"x":1}`), IndexData: []byte(`{}`), PayloadVersion: 1, TTL: time.Minute}
	active := key("active", "keep")
	if _, err := m.Put(ctx, "engine.benchmark", active, value, "", 1024, 1024); err != nil {
		t.Fatal(err)
	}
	value.TTL = 100 * time.Millisecond
	for i := 0; i < expiredCount; i++ {
		if _, err := m.Put(ctx, "engine.benchmark", key(fmt.Sprint(i%100), fmt.Sprint(i)), value, "", 1024, 1024); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(value.TTL)
	value.TTL = time.Minute
	// Capacity must become available without evicting the active record.
	if _, err := m.Put(ctx, "engine.benchmark", key("new", "one"), value, "", 1024, 1024); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Get(ctx, "engine.benchmark", active); err != nil {
		t.Fatalf("active record evicted: %v", err)
	}
	for i := 0; i < expiredCount; i++ {
		if _, err := m.Get(ctx, "engine.benchmark", key(fmt.Sprint(i%100), fmt.Sprint(i))); !errors.Is(err, d.ErrNotFound) {
			t.Fatalf("expired record %d: %v", i, err)
		}
	}
}
