//go:build core_test_sources

package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"os"
	"path/filepath"
	"testing"

	domain "github.com/Zubrium/core/v3/domain/storage"
	"github.com/Zubrium/core/v3/infrastructure/storage/fs"
)

func TestPrepareLegacyObjectFS(t *testing.T) {
	ctx := context.Background()
	makeStore := func(name string) *fs.FS {
		dir := filepath.Join(t.TempDir(), name)
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
		s, err := fs.NewFS(dir)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	src, dst := makeStore("source"), makeStore("destination")
	body := []byte("abcdefghi")
	key := "10000000-0000-4000-8000-000000000001"
	if err := src.Put(ctx, key, bytes.NewReader(body), int64(len(body)), "text/plain"); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(body)
	meta := domain.ObjectMetadata{Key: key, Size: int64(len(body)), SHA256: sum[:], ContentType: "text/plain"}
	cfg := domain.BlockConfig{BlockBytes: 4, MaxBlocks: 10}
	m, err := PrepareLegacyObject(ctx, meta, src, dst, cfg, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Blocks) != 3 || m.SHA256 != sum {
		t.Fatal("invalid manifest")
	}
	if _, err = dst.Read(ctx, key); err == nil {
		t.Fatal("plan wrote destination")
	}
	if _, err = PrepareLegacyObject(ctx, meta, src, dst, cfg, false); err != nil {
		t.Fatal(err)
	}
	if _, err = PrepareLegacyObject(ctx, meta, src, dst, cfg, false); err != nil {
		t.Fatal(err)
	}
	meta.SHA256 = make([]byte, 32)
	if _, err = PrepareLegacyObject(ctx, meta, src, dst, cfg, false); err == nil {
		t.Fatal("corrupt source accepted")
	}
}
