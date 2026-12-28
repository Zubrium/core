//go:build core_test_sources

package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"testing"

	domain "github.com/Zubrium/core/v3/domain/storage"
)

type blockReplica struct {
	domain.Store
	data     []byte
	brokenAt int64
	corrupt  bool
	calls    []int64
}

func (s *blockReplica) ReadRange(ctx context.Context, key string, start, length int64) (io.ReadCloser, error) {
	s.calls = append(s.calls, start)
	if start == s.brokenAt && !s.corrupt {
		return nil, io.ErrUnexpectedEOF
	}
	b := append([]byte(nil), s.data[start:start+length]...)
	if start == s.brokenAt && s.corrupt {
		b[0] ^= 1
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}

func TestBlockReaderVerifiesBeforeServingAndFailsOver(t *testing.T) {
	data := []byte("abcdefghijk")
	h, err := domain.NewBlockHasher(4, 3)
	if err != nil {
		t.Fatal(err)
	}
	for _, part := range [][]byte{data[:2], data[2:8], data[8:]} {
		if _, err = h.Write(part); err != nil {
			t.Fatal(err)
		}
	}
	m, err := h.Finish()
	if err != nil || !m.Valid() || m.SHA256 != sha256.Sum256(data) || len(m.Blocks) != 3 {
		t.Fatalf("manifest=%+v err=%v", m, err)
	}
	if _, err = h.Write([]byte("x")); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("finished: %v", err)
	}
	a := &blockReplica{data: data, brokenAt: 4, corrupt: true}
	b := &blockReplica{data: data, brokenAt: -1}
	key := "00000000-0000-0000-0000-000000000001"
	reader, err := NewBlockReader(context.Background(), m, []Replica{{Store: a, Key: key}, {Store: b, Key: key}}, 2, 7)
	if err != nil {
		t.Fatal(err)
	}
	// The reader owns its manifest, including the block hash slice.
	m.Blocks[0][0] ^= 1
	got, err := io.ReadAll(reader)
	if err != nil || string(got) != "cdefghi" {
		t.Fatalf("range %q err=%v", got, err)
	}
	if len(b.calls) == 0 || b.calls[0] != 4 {
		t.Fatalf("fallback calls=%v", b.calls)
	}
	if err = reader.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = reader.Read(make([]byte, 1)); err == nil {
		t.Fatal("closed read succeeded")
	}
}

func TestBlockReaderRejectsCorruptAndCancelledStreams(t *testing.T) {
	h, _ := domain.NewBlockHasher(2, 2)
	_, _ = h.Write([]byte("abcd"))
	m, _ := h.Finish()
	bad := &blockReplica{data: []byte("abcd"), brokenAt: 0, corrupt: true}
	key := "00000000-0000-0000-0000-000000000001"
	r, err := NewBlockReader(context.Background(), m, []Replica{{Store: bad, Key: key}}, 0, 4)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4)
	if n, err := r.Read(buf); n != 0 || !errors.Is(err, domain.ErrIntegrity) {
		t.Fatalf("leaked corrupt bytes n=%d err=%v", n, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r, err = NewBlockReader(ctx, m, []Replica{{Store: bad, Key: key}}, 0, 4)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = r.Read(buf); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
}
