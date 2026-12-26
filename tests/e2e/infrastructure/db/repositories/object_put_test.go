//go:build core_test_sources

package repositories

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	objects "github.com/Zubrium/core/v2/domain/storage"
	localfs "github.com/Zubrium/core/v2/infrastructure/storage/fs"
	s3store "github.com/Zubrium/core/v2/infrastructure/storage/s3"
	"github.com/google/uuid"
)

type losePutResponse struct {
	ObjectWriter
}

func (s losePutResponse) Put(ctx context.Context, key string, body io.Reader, size int64, contentType string) error {
	if err := s.ObjectWriter.Put(ctx, key, body, size, contentType); err != nil {
		return err
	}
	return objects.ErrUnavailable
}

func TestObjectPutReconcilesLostResponse(t *testing.T) {
	for _, backend := range []string{"fs", "s3"} {
		t.Run(backend, func(t *testing.T) {
			var store objects.Store
			var err error
			if backend == "fs" {
				dir := t.TempDir()
				if err := os.Chmod(dir, 0700); err != nil {
					t.Fatal(err)
				}
				store, err = localfs.NewFS(dir)
			} else {
				endpoint, bucket := os.Getenv("TEST_CORE_S3_ENDPOINT"), os.Getenv("TEST_CORE_S3_BUCKET")
				access, secret := os.Getenv("TEST_CORE_S3_ACCESS_KEY"), os.Getenv("TEST_CORE_S3_SECRET_KEY")
				if endpoint == "" && bucket == "" && access == "" && secret == "" {
					t.Skip("disposable S3 service not configured")
				}
				if !strings.HasPrefix(bucket, "zubrium-core-qa-") || !strings.HasPrefix(endpoint, "http://127.0.0.1:") {
					t.Fatal("local disposable S3 service required")
				}
				store, err = s3store.NewS3(context.Background(), s3store.S3Config{
					Endpoint: endpoint, Region: "us-east-1", Bucket: bucket, AccessKey: access, SecretKey: secret,
					PathStyle: true, AllowInsecureHTTP: true, PrivacyPolicy: "policy-and-acl",
					MultipartPartBytes: 5 << 20, MultipartAbortTimeout: 10 * time.Second,
				})
			}
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := store.RequirePrivate(ctx); err != nil {
				t.Fatal(err)
			}
			key := uuid.NewString()
			defer store.Delete(context.Background(), key)
			absent, err := putObject(ctx, losePutResponse{store}, key, strings.NewReader("verified"), 8, "text/plain")
			if err != nil || absent {
				t.Fatalf("reconcile: absent=%v err=%v", absent, err)
			}
			body, err := store.Read(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			defer body.Close()
			data, err := io.ReadAll(body)
			if err != nil || string(data) != "verified" {
				t.Fatalf("stored bytes: %q %v", data, err)
			}
			_, err = putObject(ctx, store, key, strings.NewReader("verified"), 8, "text/plain")
			if !errors.Is(err, objects.ErrConflict) {
				t.Fatalf("conflict must remain a conflict: %v", err)
			}
		})
	}
}
