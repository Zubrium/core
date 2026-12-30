//go:build core_test_sources

package storage_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"testing"

	domain "github.com/Zubrium/core/v3/domain/storage"
	storage "github.com/Zubrium/core/v3/infrastructure/storage"
	"github.com/Zubrium/core/v3/infrastructure/storage/fs"
)

// TestPhysicalFilesystemReplicaSmoke is opt-in. The caller supplies two
// distinct, nonexistent run directories on the intended filesystems.
func TestPhysicalFilesystemReplicaSmoke(t *testing.T) {
	id := os.Getenv("CORE_QA_RUN_ID")
	if id == "" {
		t.Skip("physical filesystem QA requires an explicit run ID and paths")
	}
	if !regexp.MustCompile(`^[a-f0-9]{32}$`).MatchString(id) {
		t.Fatal("invalid run ID")
	}
	paths := []string{os.Getenv("CORE_QA_DISK_A"), os.Getenv("CORE_QA_DISK_B")}
	for i, path := range paths {
		suffix := []string{"-a", "-b"}[i]
		if !filepath.IsAbs(path) || filepath.Clean(path) != path || filepath.Base(path) != "core-physical-qa-"+id+suffix {
			t.Fatal("invalid run directory")
		}
	}
	ctx := context.Background()
	const key = "00000000-0000-0000-0000-000000000001"
	stores := make([]*fs.FS, 0, 2)
	devices := make([]uint64, 0, 2)
	for _, path := range paths {
		// Mkdir is exclusive. Never open or remove an existing directory.
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
		path := path
		t.Cleanup(func() {
			if err := os.Remove(path); err != nil {
				t.Errorf("remove own empty directory: %v", err)
			}
		})
		device, err := fs.FilesystemDevice(path)
		if err != nil {
			t.Fatal(err)
		}
		devices = append(devices, device)
		store, err := fs.NewFS(path)
		if err != nil {
			t.Fatal(err)
		}
		stores = append(stores, store)
		t.Cleanup(func() {
			if err := store.Delete(ctx, key); err != nil && !errors.Is(err, domain.ErrNotFound) {
				t.Errorf("delete own object: %v", err)
			}
			if err := store.Close(); err != nil {
				t.Errorf("close store: %v", err)
			}
		})
	}
	if devices[0] == devices[1] {
		t.Fatal("both paths resolve to the same filesystem device")
	}
	t.Logf("filesystem device IDs: %d and %d", devices[0], devices[1])
	writer, err := storage.NewReplicaWriter([]storage.ReplicaTarget{
		{ID: "a", FailureDomain: "a", Store: stores[0]},
		{ID: "b", FailureDomain: "b", Store: stores[1]},
	}, storage.ReplicaPolicy{Copies: 2, Minimum: 2})
	if err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte("core-physical-qa"), 8192)
	hasher, err := domain.NewBlockHasher(4096, 64)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = hasher.Write(data); err != nil {
		t.Fatal(err)
	}
	manifest, err := hasher.Finish()
	if err != nil {
		t.Fatal(err)
	}
	ids, err := writer.Write(ctx, key, bytes.NewReader(data), int64(len(data)), "application/octet-stream")
	if err != nil || len(ids) != 2 {
		t.Fatalf("write: %v %v", ids, err)
	}
	// Remove only this test's object from one replica, then verify failover.
	if err = stores[0].Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	reader, err := writer.ReadReplicated(ctx, key, manifest, ids, 0, int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	got, readErr := io.ReadAll(reader)
	closeErr := reader.Close()
	if readErr != nil || closeErr != nil || !bytes.Equal(got, data) {
		t.Fatalf("verified failover: read=%v close=%v equal=%v", readErr, closeErr, bytes.Equal(got, data))
	}
	repaired, err := writer.Repair(ctx, key, manifest, ids, []string{"a"}, "application/octet-stream")
	if err != nil || len(repaired) != 1 || repaired[0] != "a" {
		t.Fatalf("repair: %v %v", repaired, err)
	}
	for _, store := range stores {
		stream, err := store.Read(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		got, readErr := io.ReadAll(stream)
		closeErr := stream.Close()
		if readErr != nil || closeErr != nil || !bytes.Equal(got, data) {
			t.Fatalf("repaired copy: read=%v close=%v equal=%v", readErr, closeErr, bytes.Equal(got, data))
		}
	}
}
