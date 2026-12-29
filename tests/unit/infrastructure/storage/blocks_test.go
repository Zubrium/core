//go:build core_test_sources

package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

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

type stalledReplica struct {
	domain.Store
	entered chan struct{}
	release chan struct{}
	opening bool
	closes  atomic.Int32
	data    *bytes.Reader
}

func (s *stalledReplica) ReadRange(ctx context.Context, _ string, _, _ int64) (io.ReadCloser, error) {
	if s.opening {
		close(s.entered)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.release:
			return nil, io.ErrUnexpectedEOF
		}
	}
	return &stalledBody{s}, nil
}

type stalledBody struct{ *stalledReplica }

func (s *stalledBody) Read(buf []byte) (int, error) {
	if s.data.Len() > 0 {
		close(s.entered)
		<-s.release
	}
	// A completed network read may still deliver valid bytes after close.
	return s.data.Read(buf)
}

func (s *stalledReplica) Close() error {
	if s.closes.Add(1) == 1 {
		close(s.release)
	}
	return nil
}

func TestBlockReaderCloseInterruptsInFlightRead(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		opening, parentCancel bool
	}{
		{"opening range", true, false},
		{"reading range", false, false},
		{"parent revoked", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			h, err := domain.NewBlockHasher(4, 1)
			if err != nil {
				t.Fatal(err)
			}
			data := []byte("abcd")
			if _, err := h.Write(data); err != nil {
				t.Fatal(err)
			}
			m, err := h.Finish()
			if err != nil {
				t.Fatal(err)
			}
			s := &stalledReplica{entered: make(chan struct{}), release: make(chan struct{}), opening: tc.opening, data: bytes.NewReader(data)}
			r, err := NewBlockReader(ctx, m, []Replica{{Store: s, Key: "00000000-0000-0000-0000-000000000001"}}, 0, m.Size)
			if err != nil {
				t.Fatal(err)
			}
			expiry, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			buf := make([]byte, len(data))
			type result struct {
				n   int
				err error
			}
			done := make(chan result, 1)
			go func() { n, err := r.Read(buf); done <- result{n, err} }()
			select {
			case <-s.entered:
			case <-expiry.Done():
				_ = s.Close()
				t.Fatal("read did not reach replica")
			}
			closed := make(chan error, 1)
			if tc.parentCancel {
				cancel()
			} else {
				go func() { closed <- r.Close() }()
			}
			select {
			case got := <-done:
				if got.n != 0 || !errors.Is(got.err, context.Canceled) || !bytes.Equal(buf, make([]byte, len(data))) {
					t.Fatalf("cancelled read returned %d bytes, buffer %q, err %v", got.n, buf, got.err)
				}
			case <-expiry.Done():
				_ = s.Close()
				t.Fatal("cancelled read remained blocked")
			}
			if !tc.parentCancel {
				select {
				case err := <-closed:
					if err != nil {
						t.Fatal(err)
					}
				case <-expiry.Done():
					t.Fatal("Close did not return")
				}
			}
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
			want := int32(1)
			if tc.opening {
				want = 0
			}
			if n := s.closes.Load(); n != want {
				t.Fatalf("range Close called %d times, want %d", n, want)
			}
			if !tc.parentCancel && ctx.Err() != nil {
				t.Fatal("reader closed its caller's context")
			}
		})
	}
}
