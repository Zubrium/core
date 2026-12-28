//go:build core_test_sources

package storage

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"testing"

	domain "github.com/Zubrium/core/v3/domain/storage"
)

type memoryReplica struct {
	domain.Store
	mu          sync.Mutex
	data        []byte
	unavailable bool
	lostAck     bool
	corrupt     bool
}

func (s *memoryReplica) Put(ctx context.Context, key string, r io.Reader, size int64, ct string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.unavailable {
		return domain.ErrUnavailable
	}
	if s.data != nil {
		return domain.ErrConflict
	}
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if int64(len(b)) != size {
		return domain.ErrSize
	}
	s.data = b
	if s.lostAck {
		return domain.ErrUnavailable
	}
	return nil
}
func (s *memoryReplica) Read(ctx context.Context, key string) (io.ReadCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.unavailable {
		return nil, domain.ErrUnavailable
	}
	if s.data == nil {
		return nil, domain.ErrNotFound
	}
	b := append([]byte(nil), s.data...)
	if s.corrupt && len(b) > 0 {
		b[0] ^= 1
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}

func TestReplicaWriterRequiresVerifiedIndependentCopies(t *testing.T) {
	a, b, c := &memoryReplica{}, &memoryReplica{lostAck: true}, &memoryReplica{unavailable: true}
	targets := []ReplicaTarget{{"a", "node-a", a}, {"b", "node-b", b}, {"c", "node-c", c}}
	w, err := NewReplicaWriter(targets, ReplicaPolicy{Copies: 3, Minimum: 2})
	if err != nil {
		t.Fatal(err)
	}
	key := "00000000-0000-0000-0000-000000000001"
	data := bytes.Repeat([]byte("test"), 40000)
	ids, err := w.Write(context.Background(), key, bytes.NewReader(data), int64(len(data)), "application/octet-stream")
	if err != nil || len(ids) != 2 || ids[0] != "a" || ids[1] != "b" {
		t.Fatalf("ids=%v err=%v", ids, err)
	}
	c.unavailable = false
	a.corrupt = true
	ids, err = w.Write(context.Background(), key, bytes.NewReader(data), int64(len(data)), "application/octet-stream")
	if err != nil || len(ids) != 2 || ids[0] != "b" || ids[1] != "c" {
		t.Fatalf("reconcile ids=%v err=%v", ids, err)
	}
	b.unavailable = true
	c.unavailable = true
	ids, err = w.Write(context.Background(), key, bytes.NewReader(data), int64(len(data)), "application/octet-stream")
	if !errors.Is(err, domain.ErrUnavailable) || len(ids) != 0 {
		t.Fatalf("threshold ids=%v err=%v", ids, err)
	}
	targets[1].FailureDomain = "node-a"
	if _, err = NewReplicaWriter(targets, ReplicaPolicy{Copies: 3, Minimum: 2}); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("shared domain accepted: %v", err)
	}
}

func TestReplicaWriterRejectsTruncatedAndCancelledInput(t *testing.T) {
	w, err := NewReplicaWriter([]ReplicaTarget{{"a", "a", &memoryReplica{}}}, ReplicaPolicy{1, 1})
	if err != nil {
		t.Fatal(err)
	}
	key := "00000000-0000-0000-0000-000000000001"
	if _, err = w.Write(context.Background(), key, bytes.NewReader([]byte("x")), 2, "text/plain"); err == nil {
		t.Fatal("short input accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = w.Write(ctx, key, bytes.NewReader(nil), 0, "text/plain"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
}
