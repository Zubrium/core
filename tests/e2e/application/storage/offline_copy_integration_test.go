//go:build core_test_sources

package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	localfs "github.com/Zubrium/core/v2/infrastructure/storage/fs"
	s3store "github.com/Zubrium/core/v2/infrastructure/storage/s3"

	objects "github.com/Zubrium/core/v2/domain/storage"
	"github.com/google/uuid"
)

// TestOfflineObjectTransferRealS3 verifies both directions against an
// explicitly provisioned disposable MinIO bucket.
func TestOfflineObjectTransferRealS3(t *testing.T) {
	endpoint, bucket := os.Getenv("TEST_CORE_S3_ENDPOINT"), os.Getenv("TEST_CORE_S3_BUCKET")
	access, secret := os.Getenv("TEST_CORE_S3_ACCESS_KEY"), os.Getenv("TEST_CORE_S3_SECRET_KEY")
	if endpoint == "" && os.Getenv("TEST_CORE_TRANSFER_REQUIRED") != "1" {
		t.Skip("disposable MinIO not configured")
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "http" || (u.Hostname() != "127.0.0.1" && u.Hostname() != "localhost") ||
		!strings.HasPrefix(bucket, "zubrium-core-qa-") || access == "" || secret == "" {
		t.Fatal("explicit local disposable MinIO required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	remote, err := s3store.NewS3(ctx, s3store.S3Config{Endpoint: endpoint, Region: "us-east-1", Bucket: bucket, AccessKey: access, SecretKey: secret, PathStyle: true, AllowInsecureHTTP: true, PrivacyPolicy: "policy-and-acl", MultipartPartBytes: 5 << 20, MultipartAbortTimeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = remote.Close() })
	if err = remote.RequirePrivate(ctx); err != nil {
		t.Fatal(err)
	}
	makeFS := func() objects.Store {
		dir := t.TempDir()
		if err := os.Chmod(dir, 0700); err != nil {
			t.Fatal(err)
		}
		s, err := localfs.NewFS(dir)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	source, destination := makeFS(), makeFS()
	key := uuid.NewString()
	if _, err := remote.Read(ctx, key); !errors.Is(err, objects.ErrNotFound) {
		t.Fatal("new key already exists")
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if err := remote.Delete(cleanup, key); err != nil {
			t.Error(err)
		}
	})
	body := bytes.Repeat([]byte("synthetic-content-"), 1000)
	sum := sha256.Sum256(body)
	meta := objects.ObjectMetadata{Key: key, Size: int64(len(body)), SHA256: sum[:], ContentType: "application/octet-stream"}
	if err = source.Put(ctx, key, bytes.NewReader(body), meta.Size, meta.ContentType); err != nil {
		t.Fatal(err)
	}
	inventory := func(ctx context.Context, visit func(objects.ObjectMetadata) error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return visit(meta)
	}
	check := func(s objects.Store) {
		t.Helper()
		reader, err := s.Read(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(reader)
		closeErr := reader.Close()
		if err != nil || closeErr != nil || !bytes.Equal(data, body) {
			t.Fatal("object differs")
		}
	}
	for _, pair := range []struct {
		name     string
		from, to objects.Store
	}{{"fs-to-minio", source, remote}, {"minio-to-fs", remote, destination}} {
		t.Run(pair.name, func(t *testing.T) {
			plan, err := CopyOfflineObjects(ctx, inventory, pair.from, pair.to, true, true)
			if err != nil || plan.Verified != 1 || plan.Copied != 0 {
				t.Fatalf("plan: %+v %v", plan, err)
			}
			copied, err := CopyOfflineObjects(ctx, inventory, pair.from, pair.to, false, true)
			if err != nil || copied.Copied != 1 || copied.Bytes != meta.Size {
				t.Fatalf("copy: %+v %v", copied, err)
			}
			replay, err := CopyOfflineObjects(ctx, inventory, pair.from, pair.to, false, true)
			if err != nil || replay.AlreadyPresent != 1 || replay.Copied != 0 {
				t.Fatalf("retry: %+v %v", replay, err)
			}
			check(pair.from)
			check(pair.to)
		})
	}
	bad := meta
	bad.SHA256 = make([]byte, sha256.Size)
	badInventory := func(ctx context.Context, visit func(objects.ObjectMetadata) error) error { return visit(bad) }
	if _, err = CopyOfflineObjects(ctx, badInventory, source, makeFS(), false, true); err == nil {
		t.Fatal("incorrect source digest accepted")
	}
	check(source)
	check(remote)
}
