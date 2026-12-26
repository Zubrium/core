//go:build core_test_sources

package s3

import (
	"context"
	"errors"
	"io"
	"math"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	objectdomain "github.com/Zubrium/core/v2/domain/storage"
	localfs "github.com/Zubrium/core/v2/infrastructure/storage/fs"
	"github.com/google/uuid"
)

type cancellingObjectReader struct {
	reader io.Reader
	cancel context.CancelFunc
	left   int64
}

func (r *cancellingObjectReader) Read(p []byte) (int, error) {
	if int64(len(p)) > r.left {
		p = p[:r.left]
	}
	n, err := r.reader.Read(p)
	r.left -= int64(n)
	if r.left == 0 {
		r.cancel()
	}
	return n, err
}

func TestObjectStoreContract(t *testing.T) {
	for _, backend := range []string{"fs", "s3"} {
		t.Run(backend, func(t *testing.T) {
			var store objectdomain.Store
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
				if !strings.HasPrefix(bucket, "zubrium-core-qa-") {
					t.Fatal("disposable S3 bucket required")
				}
				assertIsolatedEndpoint(t, endpoint)
				store, err = NewS3(context.Background(), S3Config{Endpoint: endpoint, Region: "us-east-1", Bucket: bucket,
					AccessKey: access, SecretKey: secret, PathStyle: true, AllowInsecureHTTP: true,
					PrivacyPolicy: "policy-and-acl", MultipartPartBytes: 5 << 20, MultipartAbortTimeout: 10 * time.Second})
			}
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
			defer cancel()
			if err := store.RequirePrivate(ctx); err != nil {
				t.Fatal(err)
			}
			key := func() string {
				id := uuid.NewString()
				if _, err := store.Read(ctx, id); !errors.Is(err, objectdomain.ErrNotFound) {
					t.Fatalf("new key: %v", err)
				}
				t.Cleanup(func() {
					cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
					defer stop()
					if err := store.Delete(cleanup, id); err != nil {
						t.Error(err)
					}
				})
				return id
			}
			read := func(id string) string {
				body, err := store.Read(ctx, id)
				if err != nil {
					t.Fatal(err)
				}
				defer body.Close()
				data, err := io.ReadAll(body)
				if err != nil {
					t.Fatal(err)
				}
				return string(data)
			}
			t.Run("length-and-empty", func(t *testing.T) {
				for _, tc := range []struct {
					body string
					size int64
				}{{"a", 2}, {"abc", 2}} {
					id := key()
					if err := store.Put(ctx, id, strings.NewReader(tc.body), tc.size, "text/plain"); !errors.Is(err, objectdomain.ErrSize) {
						t.Fatalf("size: %v", err)
					}
					if _, err := store.Read(ctx, id); !errors.Is(err, objectdomain.ErrNotFound) {
						t.Fatalf("partial object: %v", err)
					}
				}
				id := key()
				if err := store.Put(ctx, id, strings.NewReader(""), 0, "text/plain"); err != nil {
					t.Fatal(err)
				}
				if got := read(id); got != "" {
					t.Fatalf("empty: %q", got)
				}
			})
			t.Run("concurrent-create", func(t *testing.T) {
				id := key()
				var wg sync.WaitGroup
				results := make(chan error, 2)
				for _, value := range []string{"first", "other"} {
					wg.Add(1)
					go func(value string) {
						defer wg.Done()
						results <- store.Put(ctx, id, strings.NewReader(value), int64(len(value)), "text/plain")
					}(value)
				}
				wg.Wait()
				close(results)
				successes, conflicts := 0, 0
				for err := range results {
					if err == nil {
						successes++
					} else if errors.Is(err, objectdomain.ErrConflict) {
						conflicts++
					} else {
						t.Fatal(err)
					}
				}
				if successes != 1 || conflicts != 1 {
					t.Fatalf("successes=%d conflicts=%d", successes, conflicts)
				}
			})
			t.Run("ranges", func(t *testing.T) {
				id := key()
				if err := store.Put(ctx, id, strings.NewReader("abcdef"), 6, "text/plain"); err != nil {
					t.Fatal(err)
				}
				body, err := store.ReadRange(ctx, id, 3, 10)
				if err != nil {
					t.Fatal(err)
				}
				data, err := io.ReadAll(body)
				_ = body.Close()
				if err != nil || string(data) != "def" {
					t.Fatalf("range %q %v", data, err)
				}
				for _, r := range [][2]int64{{-1, 1}, {0, 0}, {math.MaxInt64, 2}, {6, 1}} {
					if body, err := store.ReadRange(ctx, id, r[0], r[1]); !errors.Is(err, objectdomain.ErrRange) {
						if body != nil {
							_ = body.Close()
						}
						t.Fatalf("range %v: %v", r, err)
					}
				}
			})
			t.Run("cancel-and-delete", func(t *testing.T) {
				id := key()
				cancelled, stop := context.WithCancel(ctx)
				stop()
				if err := store.Put(cancelled, id, strings.NewReader("x"), 1, "text/plain"); !errors.Is(err, context.Canceled) {
					t.Fatalf("cancel: %v", err)
				}
				if err := store.Delete(ctx, id); err != nil {
					t.Fatal(err)
				}
			})
			t.Run("cancel-during-multipart", func(t *testing.T) {
				id := key()
				cancelled, stop := context.WithCancel(ctx)
				defer stop()
				value := strings.Repeat("x", (5<<20)+2)
				reader := &cancellingObjectReader{reader: strings.NewReader(value), cancel: stop, left: (5 << 20) + 1}
				if err := store.Put(cancelled, id, reader, int64(len(value)), "text/plain"); !errors.Is(err, context.Canceled) {
					t.Fatalf("cancel during upload: %v", err)
				}
				if body, err := store.Read(ctx, id); !errors.Is(err, objectdomain.ErrNotFound) {
					if body != nil {
						_ = body.Close()
					}
					t.Fatalf("cancelled object visible: %v", err)
				}
			})
			t.Run("multipart-immutable", func(t *testing.T) {
				id := key()
				value := strings.Repeat("x", 5<<20+1)
				if err := store.Put(ctx, id, strings.NewReader(value), int64(len(value)), "text/plain"); err != nil {
					t.Fatal(err)
				}
				if err := store.Put(ctx, id, strings.NewReader(value), int64(len(value)), "text/plain"); !errors.Is(err, objectdomain.ErrConflict) {
					t.Fatalf("multipart conflict: %v", err)
				}
				if got := read(id); got != value {
					t.Fatal("multipart object changed")
				}
				bad := key()
				if err := store.Put(ctx, bad, strings.NewReader(value+"!"), int64(len(value)), "text/plain"); !errors.Is(err, objectdomain.ErrSize) {
					t.Fatalf("multipart size: %v", err)
				}
				if _, err := store.Read(ctx, bad); !errors.Is(err, objectdomain.ErrNotFound) {
					t.Fatalf("partial multipart: %v", err)
				}
			})
		})
	}
}
