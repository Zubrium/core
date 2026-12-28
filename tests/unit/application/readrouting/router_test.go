//go:build core_test_sources

package readrouting

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/resource"
	"github.com/Zubrium/core/v3/domain/data"
)

type replicaFunc func(context.Context, string, data.Key) (data.Record, Proof, error)

func (f replicaFunc) Read(ctx context.Context, m string, k data.Key) (data.Record, Proof, error) {
	return f(ctx, m, k)
}
func budget(t *testing.T) *resource.Manager {
	t.Helper()
	l := resource.Lane{MaxConcurrent: 1, Reserved: 1, Queue: 0, Wait: time.Millisecond}
	m, e := resource.New(resource.Config{Total: 3, Critical: l, Interactive: l, Background: l})
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(m.Close)
	return m
}
func TestReadRoutingPolicies(t *testing.T) {
	ctx := context.Background()
	calls := 0
	primary := func(context.Context, string, data.Key) (data.Record, error) {
		calls++
		return data.Record{Revision: "p:8"}, nil
	}
	reads := 0
	proof := time.Now().Add(-time.Second)
	replica := replicaFunc(func(context.Context, string, data.Key) (data.Record, Proof, error) {
		reads++
		return data.Record{Revision: "p:5"}, Proof{proof}, nil
	})
	r, err := New([]Replica{replica}, budget(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		p       Policy
		want    data.Revision
		primary bool
	}{
		{Policy{Mode: Strong}, "p:8", true},
		{Policy{Mode: ReadYourWrites, MinimumRevision: "p:5"}, "p:5", false},
		{Policy{Mode: ReadYourWrites, MinimumRevision: "p:6"}, "p:8", true},
		{Policy{Mode: BoundedStaleness, MaxStaleness: time.Minute}, "p:5", false},
		{Policy{Mode: BoundedStaleness, MaxStaleness: time.Millisecond}, "p:8", true},
	} {
		before := calls
		rec, e := r.Read(ctx, tc.p, "module", data.Key{}, primary)
		if e != nil || rec.Revision != tc.want || (calls > before) != tc.primary {
			t.Fatalf("%+v: %+v %v", tc, rec, e)
		}
	}
	if reads != 4 {
		t.Fatalf("replica reads %d", reads)
	}
	proof = time.Now().Add(time.Hour)
	rec, e := r.Read(ctx, Policy{Mode: BoundedStaleness, MaxStaleness: time.Hour}, "module", data.Key{}, primary)
	if e != nil || rec.Revision != "p:8" {
		t.Fatalf("future: %+v %v", rec, e)
	}
	if _, e = r.Read(ctx, Policy{Mode: ReadYourWrites}, "module", data.Key{}, primary); !errors.Is(e, ErrPolicy) {
		t.Fatal(e)
	}
}
func TestReadRoutingFallbackBudget(t *testing.T) {
	m := budget(t)
	r, e := New([]Replica{replicaFunc(func(context.Context, string, data.Key) (data.Record, Proof, error) {
		return data.Record{}, Proof{}, errors.New("offline")
	})}, m)
	if e != nil {
		t.Fatal(e)
	}
	release, e := m.Acquire(context.Background(), resource.Interactive)
	if e != nil {
		t.Fatal(e)
	}
	defer release()
	_, e = r.Read(context.Background(), Policy{Mode: BoundedStaleness, MaxStaleness: time.Second}, "module", data.Key{}, func(context.Context, string, data.Key) (data.Record, error) {
		t.Fatal("primary exceeded budget")
		return data.Record{}, nil
	})
	if !errors.Is(e, resource.ErrOverloaded) {
		t.Fatal(e)
	}
}
