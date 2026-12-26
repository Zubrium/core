// Package storage implements the Core object storage boundary.
package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"regexp"
	"strings"
	"time"

	objectdomain "github.com/Zubrium/core/v2/domain/storage"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"
	"github.com/google/uuid"
)

type S3Config struct {
	Endpoint, Region, Bucket, AccessKey, SecretKey string
	PathStyle                                      bool
	AllowInsecureHTTP                              bool
	// InsecureAllowedHosts contains exact hostnames explicitly trusted by the
	// operator for a plaintext endpoint (for example an isolated compose S3).
	InsecureAllowedHosts  []string
	MultipartPartBytes    int64
	MultipartAbortTimeout time.Duration
	PrivacyPolicy         string
}
type S3 struct {
	client        *s3.Client
	bucket        string
	partBytes     int64
	abortTimeout  time.Duration
	privacyPolicy string
}

func (*S3) Close() error { return nil }

// MaxPutObjectBytes follows the S3 single-PUT ceiling in decimal bytes.
const MaxPutObjectBytes int64 = 5_000_000_000

func NewS3(ctx context.Context, cfg S3Config) (*S3, error) {
	endpoint, err := url.Parse(cfg.Endpoint)
	if ctx == nil || err != nil || (endpoint.Scheme != "http" && endpoint.Scheme != "https") || endpoint.Host == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" || cfg.Region == "" || cfg.Bucket == "" || cfg.AccessKey == "" || cfg.SecretKey == "" || cfg.MultipartPartBytes < 5<<20 || cfg.MultipartPartBytes > MaxPutObjectBytes || cfg.MultipartAbortTimeout <= 0 || (cfg.PrivacyPolicy != "public-access-block" && cfg.PrivacyPolicy != "policy-and-acl") {
		return nil, errors.New("invalid S3 configuration")
	}
	if endpoint.Scheme == "http" && (!cfg.AllowInsecureHTTP || (!loopbackEndpoint(endpoint.Hostname()) && !insecureHostAllowed(cfg.InsecureAllowedHosts, endpoint.Hostname()))) {
		return nil, errors.New("unencrypted S3 endpoints must use loopback or an explicitly allowed host")
	}
	provider := credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, "")
	clientConfig, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(cfg.Region), awsconfig.WithCredentialsProvider(aws.NewCredentialsCache(provider)))
	if err != nil {
		return nil, fmt.Errorf("S3 configuration: %w", err)
	}
	client := s3.NewFromConfig(clientConfig, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(cfg.Endpoint)
		o.UsePathStyle = cfg.PathStyle
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})
	return &S3{client: client, bucket: cfg.Bucket, partBytes: cfg.MultipartPartBytes, abortTimeout: cfg.MultipartAbortTimeout, privacyPolicy: cfg.PrivacyPolicy}, nil
}

func (s *S3) Put(ctx context.Context, key string, body io.Reader, size int64, contentType string) error {
	if ctx == nil || s == nil || s.client == nil || !objectdomain.ValidKey(key) || body == nil || size < 0 || size > MaxPutObjectBytes || !objectdomain.ValidContentType(contentType) {
		return objectdomain.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	reader := contextReader{ctx: ctx, reader: body}
	if size > s.partBytes {
		return s.putMultipart(ctx, key, reader, size, contentType)
	}
	data := make([]byte, int(size))
	if _, err := io.ReadFull(reader, data); err != nil {
		return objectSizeError(ctx, err)
	}
	if err := requireObjectEOF(ctx, reader); err != nil {
		return err
	}
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key), Body: bytes.NewReader(data), ContentLength: aws.Int64(size), ContentType: aws.String(contentType), IfNoneMatch: aws.String("*")}, func(o *s3.Options) {
		o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
			return v4.SwapComputePayloadSHA256ForUnsignedPayloadMiddleware(stack)
		})
	})
	return mapS3Error(ctx, err)
}

func objectSizeError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return objectdomain.ErrSize
	}
	return err
}

func requireObjectEOF(ctx context.Context, reader io.Reader) error {
	var extra [1]byte
	n, err := io.ReadFull(reader, extra[:])
	if n != 0 {
		return objectdomain.ErrSize
	}
	if errors.Is(err, io.EOF) {
		return nil
	}
	return objectSizeError(ctx, err)
}

func (s *S3) putMultipart(ctx context.Context, key string, reader io.Reader, size int64, contentType string) error {
	created, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(s.bucket), Key: aws.String(key), ContentType: aws.String(contentType)})
	if err != nil {
		return mapS3Error(ctx, err)
	}
	if created.UploadId == nil || *created.UploadId == "" {
		return objectdomain.ErrUnavailable
	}
	completed := false
	defer func() {
		if !completed {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.abortTimeout)
			defer cancel()
			_, _ = s.client.AbortMultipartUpload(cleanup, &s3.AbortMultipartUploadInput{Bucket: aws.String(s.bucket), Key: aws.String(key), UploadId: created.UploadId})
		}
	}()
	buffer := make([]byte, int(s.partBytes))
	parts := make([]types.CompletedPart, 0, (size+s.partBytes-1)/s.partBytes)
	for remaining, number := size, int32(1); remaining > 0; number++ {
		length := int64(len(buffer))
		if remaining < length {
			length = remaining
		}
		if _, err := io.ReadFull(reader, buffer[:length]); err != nil {
			return objectSizeError(ctx, err)
		}
		part, err := s.client.UploadPart(ctx, &s3.UploadPartInput{Bucket: aws.String(s.bucket), Key: aws.String(key), UploadId: created.UploadId, PartNumber: aws.Int32(number), Body: bytes.NewReader(buffer[:length]), ContentLength: aws.Int64(length)})
		if err != nil {
			return mapS3Error(ctx, err)
		}
		if part.ETag == nil || *part.ETag == "" {
			return objectdomain.ErrUnavailable
		}
		parts = append(parts, types.CompletedPart{ETag: part.ETag, PartNumber: aws.Int32(number)})
		remaining -= length
	}
	if err := requireObjectEOF(ctx, reader); err != nil {
		return err
	}
	_, err = s.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: aws.String(s.bucket), Key: aws.String(key), UploadId: created.UploadId, IfNoneMatch: aws.String("*"), MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}})
	if err != nil {
		return mapS3Error(ctx, err)
	}
	completed = true
	return nil
}

func mapS3Error(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "PreconditionFailed", "ConditionalRequestConflict":
			return objectdomain.ErrConflict
		case "NoSuchKey", "NotFound":
			return objectdomain.ErrNotFound
		case "InvalidRange", "RequestedRangeNotSatisfiable":
			return objectdomain.ErrRange
		}
	}
	return objectdomain.ErrUnavailable
}

func (s *S3) Read(ctx context.Context, key string) (io.ReadCloser, error) {
	if ctx == nil || s == nil || s.client == nil || !objectdomain.ValidKey(key) {
		return nil, objectdomain.ErrInvalid
	}
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key)})
	if err != nil {
		return nil, mapS3Error(ctx, err)
	}
	return out.Body, nil
}

func (s *S3) ReadRange(ctx context.Context, key string, start, length int64) (io.ReadCloser, error) {
	if ctx == nil || s == nil || s.client == nil || !objectdomain.ValidKey(key) || !validRange(start, length) {
		return nil, objectdomain.ErrRange
	}
	end := start + (length - 1)
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key), Range: aws.String(fmt.Sprintf("bytes=%d-%d", start, end))})
	if err != nil {
		return nil, mapS3Error(ctx, err)
	}
	return out.Body, nil
}

func (s *S3) Delete(ctx context.Context, key string) error {
	if ctx == nil || s == nil || s.client == nil || !objectdomain.ValidKey(key) {
		return objectdomain.ErrInvalid
	}
	_, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key)})
	if err != nil {
		return mapS3Error(ctx, err)
	}
	return nil
}

// insecureHostAllowed accepts only exact hostnames explicitly listed by the
// operator. Wildcards and IP ranges are deliberately not supported.
func insecureHostAllowed(hosts []string, host string) bool {
	want := strings.ToLower(strings.TrimSpace(host))
	for _, item := range hosts {
		candidate := strings.ToLower(strings.TrimSpace(item))
		if candidate != "" && candidate == want {
			return true
		}
	}
	return false
}

func loopbackEndpoint(host string) bool {
	if strings.EqualFold(strings.TrimSuffix(host, "."), "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// RequirePrivate rejects an anonymously readable bucket. Core controls public
// access itself; a public bucket would bypass its authorization checks.
func (s *S3) RequirePrivate(ctx context.Context) error {
	if err := s.CheckPrivacy(ctx); err != nil {
		return err
	}
	return s.requireConditionalWrites(ctx)
}

// CheckPrivacy verifies bucket policy without writing to the bucket. Offline
// copy uses it for the read-only source.
func (s *S3) CheckPrivacy(ctx context.Context) error {
	if ctx == nil || s == nil || s.client == nil {
		return objectdomain.ErrInvalid
	}
	if s.privacyPolicy == "public-access-block" {
		block, err := s.client.GetPublicAccessBlock(ctx, &s3.GetPublicAccessBlockInput{Bucket: aws.String(s.bucket)})
		if err != nil {
			return errors.New("check bucket public access block failed")
		}
		if block.PublicAccessBlockConfiguration == nil ||
			!aws.ToBool(block.PublicAccessBlockConfiguration.BlockPublicAcls) ||
			!aws.ToBool(block.PublicAccessBlockConfiguration.IgnorePublicAcls) ||
			!aws.ToBool(block.PublicAccessBlockConfiguration.BlockPublicPolicy) ||
			!aws.ToBool(block.PublicAccessBlockConfiguration.RestrictPublicBuckets) {
			return errors.New("all bucket public access block settings must be enabled")
		}
	} else if s.privacyPolicy != "policy-and-acl" {
		return objectdomain.ErrInvalid
	}
	versioning, err := s.client.GetBucketVersioning(ctx, &s3.GetBucketVersioningInput{Bucket: aws.String(s.bucket)})
	if err != nil {
		return errors.New("check bucket versioning failed")
	}
	if versioning.Status != "" {
		return errors.New("bucket versioning must be disabled for permanent file deletion")
	}
	acl, err := s.client.GetBucketAcl(ctx, &s3.GetBucketAclInput{Bucket: aws.String(s.bucket)})
	if err != nil {
		return errors.New("check bucket ACL failed")
	}
	for _, grant := range acl.Grants {
		if grant.Grantee != nil && grant.Grantee.URI != nil && (strings.HasSuffix(*grant.Grantee.URI, "/AllUsers") || strings.HasSuffix(*grant.Grantee.URI, "/AuthenticatedUsers")) {
			return errors.New("bucket ACL permits public access")
		}
	}
	policy, err := s.client.GetBucketPolicyStatus(ctx, &s3.GetBucketPolicyStatusInput{Bucket: aws.String(s.bucket)})
	if err != nil {
		var apiErr smithy.APIError
		if !errors.As(err, &apiErr) || (apiErr.ErrorCode() != "NoSuchBucketPolicy" && apiErr.ErrorCode() != "NoSuchPolicy") {
			return errors.New("check bucket policy status failed")
		}
	} else if policy.PolicyStatus == nil || policy.PolicyStatus.IsPublic == nil || aws.ToBool(policy.PolicyStatus.IsPublic) {
		return errors.New("bucket policy is public or cannot be verified")
	}
	// Some S3-compatible servers report IsPublic=false for an anonymous Allow.
	// Inspect the policy itself as well, accepting only explicit AWS identities.
	document, err := s.client.GetBucketPolicy(ctx, &s3.GetBucketPolicyInput{Bucket: aws.String(s.bucket)})
	if err != nil {
		var apiErr smithy.APIError
		if errors.As(err, &apiErr) && (apiErr.ErrorCode() == "NoSuchBucketPolicy" || apiErr.ErrorCode() == "NoSuchPolicy") {
			return nil
		}
		return errors.New("read bucket policy failed")
	}
	if document.Policy == nil || !privateBucketPolicy(*document.Policy) {
		return errors.New("bucket policy permits public access or cannot be verified")
	}
	return nil
}

var privateAWSPrincipal = regexp.MustCompile(`^([0-9]{12}|arn:[a-z0-9-]+:iam::[0-9]{12}:(root|(user|role)/[A-Za-z0-9+=,.@_/-]+))$`)

// Accept explicit AWS identities only. Conditions and NotPrincipal do not
// establish privacy for a wildcard Allow on arbitrary S3-compatible servers.
func privateBucketPolicy(policy string) bool {
	if len(policy) == 0 || len(policy) > 65536 || !uniquePolicyJSON(policy) {
		return false
	}
	var document map[string]json.RawMessage
	if json.Unmarshal([]byte(policy), &document) != nil {
		return false
	}
	raw := document["Statement"]
	var statements []map[string]json.RawMessage
	if len(raw) > 0 && raw[0] == '{' {
		var statement map[string]json.RawMessage
		if json.Unmarshal(raw, &statement) != nil {
			return false
		}
		statements = append(statements, statement)
	} else if json.Unmarshal(raw, &statements) != nil || len(statements) == 0 {
		return false
	}
	for _, statement := range statements {
		var effect string
		if json.Unmarshal(statement["Effect"], &effect) != nil {
			return false
		}
		if effect == "Deny" {
			continue
		}
		if effect != "Allow" || statement["NotPrincipal"] != nil {
			return false
		}
		rawPrincipal := statement["Principal"]
		var principal string
		if json.Unmarshal(rawPrincipal, &principal) == nil {
			if !privateAWSPrincipal.MatchString(principal) {
				return false
			}
			continue
		}
		var identities map[string]json.RawMessage
		if json.Unmarshal(rawPrincipal, &identities) != nil || len(identities) != 1 {
			return false
		}
		value, ok := identities["AWS"]
		if !ok {
			return false
		}
		var values []string
		if json.Unmarshal(value, &principal) == nil {
			values = []string{principal}
		} else if json.Unmarshal(value, &values) != nil {
			return false
		}
		if len(values) == 0 {
			return false
		}
		for _, identity := range values {
			if !privateAWSPrincipal.MatchString(identity) {
				return false
			}
		}
	}
	return true
}

// Duplicate JSON keys are ambiguous across policy parsers and must fail closed.
func uniquePolicyJSON(policy string) bool {
	decoder := json.NewDecoder(strings.NewReader(policy))
	var value func(int) bool
	value = func(depth int) bool {
		if depth > 32 {
			return false
		}
		token, err := decoder.Token()
		if err != nil {
			return false
		}
		delim, compound := token.(json.Delim)
		if !compound {
			return true
		}
		switch delim {
		case '{':
			seen := make(map[string]bool)
			for decoder.More() {
				key, err := decoder.Token()
				name, ok := key.(string)
				if err != nil || !ok || seen[name] {
					return false
				}
				seen[name] = true
				if !value(depth + 1) {
					return false
				}
			}
		case '[':
			for decoder.More() {
				if !value(depth + 1) {
					return false
				}
			}
		default:
			return false
		}
		_, err = decoder.Token()
		return err == nil
	}
	if !value(0) {
		return false
	}
	_, err := decoder.Token()
	return errors.Is(err, io.EOF)
}

// Probe the actual endpoint with a fresh, private key. Conditional completion
// is essential because some S3-compatible servers ignore If-None-Match.
func (s *S3) requireConditionalWrites(ctx context.Context) (result error) {
	id, err := uuid.NewRandom()
	if err != nil {
		return objectdomain.ErrUnavailable
	}
	key := id.String()
	nonce := []byte("core-storage-probe:" + key)
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.abortTimeout)
		defer cancel()
		obj, err := s.client.GetObject(cleanup, &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key)})
		if err != nil {
			if !errors.Is(mapS3Error(cleanup, err), objectdomain.ErrNotFound) {
				result = errors.Join(result, errors.New("S3 probe cleanup could not verify object"))
			}
			return
		}
		data, readErr := io.ReadAll(io.LimitReader(obj.Body, int64(len(nonce)+1)))
		closeErr := obj.Body.Close()
		if readErr != nil || closeErr != nil || !bytes.Equal(data, nonce) {
			result = errors.Join(result, errors.New("S3 probe cleanup refused an unverified object"))
			return
		}
		if _, err := s.client.DeleteObject(cleanup, &s3.DeleteObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key)}); err != nil {
			result = errors.Join(result, errors.New("S3 probe cleanup failed"))
		}
	}()
	put := func() error {
		return s.Put(ctx, key, bytes.NewReader(nonce), int64(len(nonce)), "application/octet-stream")
	}
	if err := put(); err != nil {
		return errors.New("S3 conditional creation probe failed")
	}
	if err := put(); !errors.Is(err, objectdomain.ErrConflict) {
		return errors.New("S3 conditional creation is not enforced")
	}
	upload, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(s.bucket), Key: aws.String(key)})
	if err != nil || upload.UploadId == nil || *upload.UploadId == "" {
		return errors.New("S3 multipart capability probe failed")
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.abortTimeout)
		defer cancel()
		_, err := s.client.AbortMultipartUpload(cleanup, &s3.AbortMultipartUploadInput{Bucket: aws.String(s.bucket), Key: aws.String(key), UploadId: upload.UploadId})
		if err != nil {
			var apiErr smithy.APIError
			if !errors.As(err, &apiErr) || apiErr.ErrorCode() != "NoSuchUpload" {
				result = errors.Join(result, errors.New("S3 multipart probe cleanup failed"))
			}
		}
	}()
	part, err := s.client.UploadPart(ctx, &s3.UploadPartInput{Bucket: aws.String(s.bucket), Key: aws.String(key), UploadId: upload.UploadId, PartNumber: aws.Int32(1), Body: bytes.NewReader(nonce), ContentLength: aws.Int64(int64(len(nonce)))})
	if err != nil || part.ETag == nil {
		return errors.New("S3 multipart part probe failed")
	}
	_, err = s.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: aws.String(s.bucket), Key: aws.String(key), UploadId: upload.UploadId, IfNoneMatch: aws.String("*"), MultipartUpload: &types.CompletedMultipartUpload{Parts: []types.CompletedPart{{ETag: part.ETag, PartNumber: aws.Int32(1)}}}})
	if !errors.Is(mapS3Error(ctx, err), objectdomain.ErrConflict) {
		return errors.New("S3 conditional multipart completion is not enforced")
	}
	return nil
}
