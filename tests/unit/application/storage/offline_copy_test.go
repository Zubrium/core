//go:build core_test_sources

package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"testing"

	objects "github.com/Zubrium/core/v2/domain/storage"
)

type copyTestStore struct {
	data   map[string][]byte
	lost   bool
	writes int
}

func (s *copyTestStore) Put(_ context.Context, k string, r io.Reader, _ int64, _ string) error {
	if _, ok := s.data[k]; ok {
		return objects.ErrConflict
	}
	b, e := io.ReadAll(r)
	if e != nil {
		return e
	}
	s.data[k] = b
	s.writes++
	if s.lost {
		return objects.ErrUnavailable
	}
	return nil
}
func (s *copyTestStore) Read(_ context.Context, k string) (io.ReadCloser, error) {
	b, ok := s.data[k]
	if !ok {
		return nil, objects.ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}
func (*copyTestStore) ReadRange(context.Context, string, int64, int64) (io.ReadCloser, error) {
	return nil, objects.ErrRange
}
func (*copyTestStore) Delete(context.Context, string) error { return errors.New("unexpected delete") }
func (*copyTestStore) RequirePrivate(context.Context) error { return nil }
func (*copyTestStore) Close() error                         { return nil }

func TestOfflineCopyVerifiesAndReconciles(t *testing.T) {
	key := "00000000-0000-4000-8000-000000000001"
	body := []byte("hello")
	sum := sha256.Sum256(body)
	m := objects.ObjectMetadata{Key: key, Size: 5, SHA256: sum[:], ContentType: "text/plain"}
	inventory := func(_ context.Context, visit func(objects.ObjectMetadata) error) error { return visit(m) }
	src := &copyTestStore{data: map[string][]byte{key: body}}
	dst := &copyTestStore{data: map[string][]byte{}, lost: true}
	ctx := context.Background()
	r, err := CopyOfflineObjects(ctx, inventory, src, dst, true, true)
	if err != nil || r.Verified != 1 || dst.writes != 0 {
		t.Fatalf("plan: %+v %v", r, err)
	}
	r, err = CopyOfflineObjects(ctx, inventory, src, dst, false, true)
	if err != nil || r.Copied != 1 || dst.writes != 1 {
		t.Fatalf("copy: %+v %v", r, err)
	}
	r, err = CopyOfflineObjects(ctx, inventory, src, dst, false, true)
	if err != nil || r.AlreadyPresent != 1 || dst.writes != 1 {
		t.Fatalf("replay: %+v %v", r, err)
	}
	dst.data[key] = []byte("wrong")
	if _, err = CopyOfflineObjects(ctx, inventory, src, dst, false, true); err == nil || dst.writes != 1 {
		t.Fatal("overwrote conflict")
	}
	src.data[key] = []byte("wrong")
	if _, err = CopyOfflineObjects(ctx, inventory, src, dst, false, true); err == nil {
		t.Fatal("accepted bad source")
	}
	if _, err = CopyOfflineObjects(ctx, inventory, src, dst, false, false); err == nil {
		t.Fatal("accepted online copy")
	}
}
