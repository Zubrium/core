//go:build core_test_sources

package storage_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sync"
	"testing"
	"time"

	domain "github.com/Zubrium/core/v3/domain/storage"
	storage "github.com/Zubrium/core/v3/infrastructure/storage"
	"github.com/Zubrium/core/v3/infrastructure/storage/fs"
	"github.com/google/uuid"
)

// physicalReplicaFixture opens only exclusively created, run-owned directories.
func physicalReplicaFixture(t *testing.T) (*storage.ReplicaWriter, []*fs.FS) {
	t.Helper()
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
	stores := make([]*fs.FS, 0, 2)
	devices := make([]uint64, 0, 2)
	for _, path := range paths {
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
	return writer, stores
}

// TestPhysicalFilesystemReplicaSmoke checks real replica loss and repair.
func TestPhysicalFilesystemReplicaSmoke(t *testing.T) {
	writer, stores := physicalReplicaFixture(t)
	ctx := context.Background()
	const key = "00000000-0000-0000-0000-000000000001"
	for _, store := range stores {
		store := store
		t.Cleanup(func() {
			if err := store.Delete(ctx, key); err != nil && !errors.Is(err, domain.ErrNotFound) {
				t.Errorf("delete own object: %v", err)
			}
		})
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

// TestPhysicalFilesystemReplicaLoadRecovery exercises independent filesystem
// replicas under concurrent writes, loss, verified reads and repair.
func TestPhysicalFilesystemReplicaLoadRecovery(t *testing.T) {
	writer, stores := physicalReplicaFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	const objects, workers = 256, 8
	payload := bytes.Repeat([]byte("disposable-replica-load-"), 3072)
	hasher, err := domain.NewBlockHasher(4096, 64)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = hasher.Write(payload); err != nil {
		t.Fatal(err)
	}
	manifest, err := hasher.Finish()
	if err != nil {
		t.Fatal(err)
	}
	runOne := func(i int) (err error) {
		key := uuid.NewSHA1(uuid.NameSpaceOID, []byte(os.Getenv("CORE_QA_RUN_ID")+fmt.Sprint(i))).String()
		defer func() {
			for _, store := range stores {
				if e := store.Delete(context.Background(), key); e != nil && !errors.Is(e, domain.ErrNotFound) {
					err = errors.Join(err, e)
				}
			}
		}()
		ids, err := writer.Write(ctx, key, bytes.NewReader(payload), int64(len(payload)), "application/octet-stream")
		if err != nil || len(ids) != 2 {
			return fmt.Errorf("write %d: copies=%v error=%v", i, ids, err)
		}
		if i%4 == 0 {
			if err := stores[0].Delete(ctx, key); err != nil {
				return fmt.Errorf("lose copy %d: %w", i, err)
			}
		}
		reader, err := writer.ReadReplicated(ctx, key, manifest, ids, 0, int64(len(payload)))
		if err != nil {
			return fmt.Errorf("read %d: %w", i, err)
		}
		data, readErr := io.ReadAll(reader)
		closeErr := reader.Close()
		if readErr != nil || closeErr != nil || !bytes.Equal(data, payload) {
			return fmt.Errorf("verify %d: read=%v close=%v equal=%t", i, readErr, closeErr, bytes.Equal(data, payload))
		}
		if i%4 == 0 {
			repaired, err := writer.Repair(ctx, key, manifest, ids, []string{"a"}, "application/octet-stream")
			if err != nil || len(repaired) != 1 || repaired[0] != "a" {
				return fmt.Errorf("repair %d: copies=%v error=%v", i, repaired, err)
			}
			copyReader, err := stores[0].Read(ctx, key)
			if err != nil {
				return fmt.Errorf("read repaired copy %d: %w", i, err)
			}
			copyData, readErr := io.ReadAll(copyReader)
			closeErr := copyReader.Close()
			if readErr != nil || closeErr != nil || !bytes.Equal(copyData, payload) {
				return fmt.Errorf("verify repaired copy %d: read=%v close=%v equal=%t", i, readErr, closeErr, bytes.Equal(copyData, payload))
			}
		}
		return nil
	}
	jobs := make(chan int)
	elapsed := make(chan time.Duration, objects)
	failures := make(chan error, objects)
	var group sync.WaitGroup
	start := time.Now()
	for w := 0; w < workers; w++ {
		group.Add(1)
		go func() {
			defer group.Done()
			for i := range jobs {
				began := time.Now()
				if err := runOne(i); err != nil {
					failures <- err
				}
				elapsed <- time.Since(began)
			}
		}()
	}
	for i := 0; i < objects; i++ {
		jobs <- i
	}
	close(jobs)
	group.Wait()
	duration := time.Since(start)
	close(elapsed)
	close(failures)
	for err := range failures {
		t.Error(err)
	}
	times := make([]time.Duration, 0, objects)
	for d := range elapsed {
		times = append(times, d)
	}
	slices.Sort(times)
	t.Logf("objects=%d workers=%d repaired=%d elapsed=%s objects/s=%.2f p50=%s p95=%s p99=%s",
		objects, workers, objects/4, duration, float64(objects)/duration.Seconds(),
		times[objects*50/100-1], times[objects*95/100-1], times[objects*99/100-1])
}
