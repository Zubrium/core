//go:build core_test_sources

package storage

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/domain/access"
	"github.com/Zubrium/core/v3/domain/files"
)

type revocableMetadata struct {
	files.MetadataReader
	denied atomic.Bool
}

func (m *revocableMetadata) Authorize(ctx context.Context, principal, id string, action access.Action) (int64, []string, error) {
	if m.denied.Load() {
		return 0, nil, ErrForbidden
	}
	return m.MetadataReader.Authorize(ctx, principal, id, action)
}

func TestActiveReadPoliciesBoundRevocationAndDrain(t *testing.T) {
	_, meta, body, _, _, _, _ := testService()
	revocable := &revocableMetadata{MetadataReader: meta}
	service := NewService(revocable, body, nil, nil, nil, 100, 128, 0)
	if _, err := service.WithReadPolicy(files.ReadPolicy{}); err == nil {
		t.Fatal("missing policy accepted")
	}
	revoke, err := service.WithReadPolicy(files.ReadPolicy{Mode: files.RevokeActive, MaxLifetime: time.Second, RecheckInterval: 5 * time.Millisecond, CheckTimeout: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	r, _, err := revoke.Read(context.Background(), meta.principal, meta.object.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	revocable.denied.Store(true)
	deadline := time.Now().Add(time.Second)
	for {
		_, err = r.Read(nil)
		if err != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("active read was not revoked")
		}
		time.Sleep(time.Millisecond)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("revoked: %v", err)
	}
	if _, _, err = revoke.ReadRange(context.Background(), meta.principal, meta.object.ID, 0, 1); !errors.Is(err, ErrForbidden) {
		t.Fatalf("new range: %v", err)
	}
	revocable.denied.Store(false)
	drain, err := service.WithReadPolicy(files.ReadPolicy{Mode: files.DrainActive, MaxLifetime: 40 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	d, _, err := drain.Read(context.Background(), meta.principal, meta.object.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	revocable.denied.Store(true)
	b := make([]byte, 1)
	if n, err := d.Read(b); n != 1 || err != nil || b[0] != 'a' {
		t.Fatalf("drain n=%d: %v", n, err)
	}
	time.Sleep(60 * time.Millisecond)
	if _, err = d.Read(b); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("drain deadline: %v", err)
	}
	if _, _, err = drain.Read(context.Background(), meta.principal, meta.object.ID); !errors.Is(err, ErrForbidden) {
		t.Fatalf("new read: %v", err)
	}
}

var _ io.ReadCloser = (*guardedRead)(nil)
