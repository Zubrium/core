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
	"time"

	domain "github.com/Zubrium/core/v3/domain/storage"
	storage "github.com/Zubrium/core/v3/infrastructure/storage"
	"github.com/Zubrium/core/v3/infrastructure/storage/fs"
	cores3 "github.com/Zubrium/core/v3/infrastructure/storage/s3"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
)

// TestCrossNodeObjectReplicaSmoke requires an isolated, newly created MinIO
// instance reached through a loopback SSH tunnel. It never uses an existing bucket.
func TestCrossNodeObjectReplicaSmoke(t *testing.T) {
	id := os.Getenv("CORE_QA_CROSS_RUN_ID")
	if id == "" {
		t.Skip("cross-node QA requires an explicit run ID")
	}
	if !regexp.MustCompile(`^[a-f0-9]{32}$`).MatchString(id) {
		t.Fatal("invalid run ID")
	}
	dir := os.Getenv("CORE_QA_CROSS_FS")
	endpoint := os.Getenv("CORE_QA_CROSS_ENDPOINT")
	access, secret := os.Getenv("CORE_QA_CROSS_ACCESS"), os.Getenv("CORE_QA_CROSS_SECRET")
	if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir || filepath.Base(dir) != "core-cross-node-"+id+"-fs" ||
		endpoint != "http://127.0.0.1:49388" || access == "" || secret == "" {
		t.Fatal("invalid isolated QA configuration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	cleanup := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.Background(), 15*time.Second)
	}
	bucket := "zubrium-core-qa-" + id
	client := awss3.New(awss3.Options{Region: "us-east-1", BaseEndpoint: aws.String(endpoint), UsePathStyle: true,
		Credentials: aws.NewCredentialsCache(credentials.NewStaticCredentialsProvider(access, secret, ""))})
	if _, err := client.HeadBucket(ctx, &awss3.HeadBucketInput{Bucket: aws.String(bucket)}); err == nil {
		t.Fatal("disposable bucket already exists")
	}
	if _, err := client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatalf("create disposable bucket: %v", err)
	}
	t.Cleanup(func() {
		c, stop := cleanup()
		defer stop()
		if _, err := client.DeleteBucket(c, &awss3.DeleteBucketInput{Bucket: aws.String(bucket)}); err != nil {
			t.Errorf("delete disposable bucket: %v", err)
		}
	})
	remote, err := cores3.NewS3(ctx, cores3.S3Config{Endpoint: endpoint, Region: "us-east-1", Bucket: bucket,
		AccessKey: access, SecretKey: secret, PathStyle: true, AllowInsecureHTTP: true,
		PrivacyPolicy: "policy-and-acl", MultipartPartBytes: 5 << 20, MultipartAbortTimeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = remote.Close() })
	if err := remote.RequirePrivate(ctx); err != nil {
		t.Fatalf("private S3: %v", err)
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Remove(dir); err != nil {
			t.Errorf("remove own empty directory: %v", err)
		}
	})
	local, err := fs.NewFS(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = local.Close() })
	const key = "00000000-0000-0000-0000-000000000001"
	for _, store := range []domain.Store{local, remote} {
		store := store
		t.Cleanup(func() {
			c, stop := cleanup()
			defer stop()
			if err := store.Delete(c, key); err != nil && !errors.Is(err, domain.ErrNotFound) {
				t.Errorf("delete own object: %v", err)
			}
		})
	}
	writer, err := storage.NewReplicaWriter([]storage.ReplicaTarget{
		{ID: "local", FailureDomain: "local", Store: local},
		{ID: "remote", FailureDomain: "remote", Store: remote},
	}, storage.ReplicaPolicy{Copies: 2, Minimum: 2})
	if err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte("core-cross-node"), 4096)
	hasher, err := domain.NewBlockHasher(4096, 32)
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
	for i, store := range []domain.Store{local, remote} {
		if err := store.Delete(ctx, key); err != nil {
			t.Fatal(err)
		}
		reader, err := writer.ReadReplicated(ctx, key, manifest, ids, 0, int64(len(data)))
		if err != nil {
			t.Fatal(err)
		}
		got, readErr := io.ReadAll(reader)
		closeErr := reader.Close()
		if readErr != nil || closeErr != nil || !bytes.Equal(got, data) {
			t.Fatalf("failover: read=%v close=%v equal=%v", readErr, closeErr, bytes.Equal(got, data))
		}
		repaired, err := writer.Repair(ctx, key, manifest, ids, []string{ids[i]}, "application/octet-stream")
		if err != nil || len(repaired) != 1 || repaired[0] != ids[i] {
			t.Fatalf("repair: %v %v", repaired, err)
		}
	}
}
