//go:build core_test_sources

package s3

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	localfs "github.com/Zubrium/core/v2/infrastructure/storage/fs"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

func TestObjectStoreRejectsUnsafePrivacy(t *testing.T) {
	t.Run("fs", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.Chmod(dir, 0700); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(t.TempDir(), "link")
		if err := os.Symlink(dir, link); err != nil {
			t.Fatal(err)
		}
		if store, err := localfs.NewFS(link); err == nil {
			_ = store.Close()
			t.Fatal("symlink accepted")
		}
		store, err := localfs.NewFS(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		if err := os.Chmod(dir, 0755); err != nil {
			t.Fatal(err)
		}
		defer os.Chmod(dir, 0700)
		if err := store.RequirePrivate(context.Background()); err == nil {
			t.Fatal("public directory accepted")
		}
		if other, err := localfs.NewFS(dir); err == nil {
			_ = other.Close()
			t.Fatal("public directory opened")
		}
	})
	t.Run("s3", func(t *testing.T) {
		endpoint, access, secret := os.Getenv("TEST_CORE_S3_ENDPOINT"), os.Getenv("TEST_CORE_S3_ACCESS_KEY"), os.Getenv("TEST_CORE_S3_SECRET_KEY")
		bucket := os.Getenv("TEST_CORE_PRIVACY_BUCKET")
		if endpoint == "" && access == "" && secret == "" && bucket == "" {
			t.Skip("disposable S3 privacy bucket not configured")
		}
		if endpoint == "" || access == "" || secret == "" || !strings.HasPrefix(bucket, "zubrium-core-qa-") || !strings.HasSuffix(bucket, "-privacy") {
			t.Fatal("explicit disposable privacy bucket and credentials required")
		}
		assertIsolatedEndpoint(t, endpoint)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		store, err := NewS3(ctx, S3Config{Endpoint: endpoint, Region: "us-east-1", Bucket: bucket, AccessKey: access, SecretKey: secret, PathStyle: true, AllowInsecureHTTP: true, PrivacyPolicy: "policy-and-acl", MultipartPartBytes: 5 << 20, MultipartAbortTimeout: 10 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		// Never claim an existing bucket, including on servers where CreateBucket is idempotent.
		_, err = store.client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(bucket)})
		var response *smithyhttp.ResponseError
		if err == nil || !errors.As(err, &response) || response.HTTPStatusCode() != http.StatusNotFound {
			t.Fatalf("disposable bucket must be absent before creation: %v", err)
		}
		if _, err := store.client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
			t.Fatalf("create disposable bucket: %v", err)
		}
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
			defer stop()
			_, _ = store.client.DeleteBucketPolicy(cleanup, &s3.DeleteBucketPolicyInput{Bucket: aws.String(bucket)})
			_, _ = store.client.DeleteObject(cleanup, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String("privacy-probe")})
			if _, err := store.client.DeleteBucket(cleanup, &s3.DeleteBucketInput{Bucket: aws.String(bucket)}); err != nil {
				t.Errorf("delete disposable bucket: %v", err)
			}
		})
		if err := store.CheckPrivacy(ctx); err != nil {
			t.Fatalf("private bucket: %v", err)
		}
		if _, err := store.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String("privacy-probe"), Body: strings.NewReader("probe")}); err != nil {
			t.Fatalf("create disposable probe: %v", err)
		}
		policy := fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::%s/*"}]}`, bucket)
		if _, err := store.client.PutBucketPolicy(ctx, &s3.PutBucketPolicyInput{Bucket: aws.String(bucket), Policy: aws.String(policy)}); err != nil {
			t.Fatalf("set disposable public policy: %v", err)
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/"+bucket+"/privacy-probe", nil)
		if err != nil {
			t.Fatal(err)
		}
		public, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		public.Body.Close()
		if public.StatusCode != http.StatusOK {
			t.Fatalf("anonymous probe status = %d, want 200", public.StatusCode)
		}
		if err := store.CheckPrivacy(ctx); err == nil {
			t.Fatal("public bucket accepted")
		}
	})
}
