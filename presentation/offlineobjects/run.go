// Command core-object-copy copies verified ready objects between explicit stores.
package offlineobjects

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	appstorage "github.com/Zubrium/core/v2/application/storage"
	"github.com/Zubrium/core/v2/domain/storage"
	"github.com/Zubrium/core/v2/infrastructure/db"
	store "github.com/Zubrium/core/v2/infrastructure/storage"
	"github.com/Zubrium/core/v2/infrastructure/storage/lock"
)

type endpoint struct {
	Type      string    `json:"type"`
	Directory string    `json:"directory"`
	S3        *s3Config `json:"s3"`
}
type s3Config struct {
	Endpoint             string   `json:"endpoint"`
	Region               string   `json:"region"`
	Bucket               string   `json:"bucket"`
	AccessKey            string   `json:"access_key"`
	SecretKey            string   `json:"secret_key"`
	PathStyle            bool     `json:"path_style"`
	AllowInsecureHTTP    bool     `json:"allow_insecure_http"`
	InsecureAllowedHosts []string `json:"insecure_allowed_hosts"`
	PartBytes            int64    `json:"multipart_part_bytes"`
	AbortTimeout         string   `json:"multipart_abort_timeout"`
	PrivacyPolicy        string   `json:"privacy_policy"`
}

func readEnv(name string, target any) error {
	if name == "" || os.Getenv(name) == "" {
		return errors.New("required configuration environment variable is empty")
	}
	d := json.NewDecoder(strings.NewReader(os.Getenv(name)))
	d.DisallowUnknownFields()
	if err := d.Decode(target); err != nil {
		return errors.New("invalid configuration")
	}
	var extra any
	if err := d.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("invalid configuration")
	}
	return nil
}

func sameStore(a, b endpoint) bool {
	if a.Type != b.Type {
		return false
	}
	if a.Type == "fs" {
		x, e1 := os.Stat(a.Directory)
		y, e2 := os.Stat(b.Directory)
		return e1 == nil && e2 == nil && os.SameFile(x, y)
	}
	if a.Type == "s3" && a.S3 != nil && b.S3 != nil {
		x, e1 := url.Parse(a.S3.Endpoint)
		y, e2 := url.Parse(b.S3.Endpoint)
		return e1 == nil && e2 == nil && strings.EqualFold(x.Host, y.Host) && x.Scheme == y.Scheme && a.S3.Bucket == b.S3.Bucket
	}
	return false
}
func open(ctx context.Context, e endpoint, writable bool) (storage.Store, func(), error) {
	if e.Type == "fs" && e.S3 == nil && filepath.IsAbs(e.Directory) && filepath.Clean(e.Directory) == e.Directory {
		s, err := store.NewFS(e.Directory)
		if err != nil {
			return nil, nil, errors.New("invalid filesystem store")
		}
		lock, err := lock.Acquire(filepath.Join(e.Directory, ".website-engine.lock"))
		if err != nil {
			_ = s.Close()
			return nil, nil, errors.New("filesystem store is unavailable or in use")
		}
		if err = s.RequirePrivate(ctx); err != nil {
			_ = s.Close()
			_ = lock.Close()
			return nil, nil, err
		}
		return s, func() { _ = s.Close(); _ = lock.Close() }, nil
	}
	if e.Type != "s3" || e.Directory != "" || e.S3 == nil {
		return nil, nil, errors.New("invalid object endpoint")
	}
	c := e.S3
	timeout, err := time.ParseDuration(c.AbortTimeout)
	if err != nil {
		return nil, nil, errors.New("invalid multipart timeout")
	}
	s, err := store.NewS3(ctx, store.S3Config{Endpoint: c.Endpoint, Region: c.Region, Bucket: c.Bucket, AccessKey: c.AccessKey, SecretKey: c.SecretKey, PathStyle: c.PathStyle, AllowInsecureHTTP: c.AllowInsecureHTTP, InsecureAllowedHosts: c.InsecureAllowedHosts, MultipartPartBytes: c.PartBytes, MultipartAbortTimeout: timeout, PrivacyPolicy: c.PrivacyPolicy})
	if err != nil {
		return nil, nil, errors.New("invalid S3 endpoint")
	}
	if writable {
		err = s.RequirePrivate(ctx)
	} else {
		err = s.CheckPrivacy(ctx)
	}
	if err != nil {
		_ = s.Close()
		return nil, nil, err
	}
	return s, func() { _ = s.Close() }, nil
}

func Run() {
	database := flag.String("database-env", "", "authoritative database endpoint JSON environment variable")
	source := flag.String("source-env", "", "source store JSON environment variable")
	destination := flag.String("destination-env", "", "destination store JSON environment variable")
	schema := flag.String("schema", "", "v1.3.1 or current")
	mode := flag.String("mode", "", "plan or copy")
	offline := flag.Bool("confirm-offline", false, "confirm writers are stopped and destination isolated")
	timeout := flag.Duration("timeout", 0, "explicit operation timeout")
	flag.Parse()
	if flag.NArg() != 0 || (*mode != "plan" && *mode != "copy") || !*offline || *timeout <= 0 || (*schema != "v1.3.1" && *schema != "current") {
		fail(errors.New("explicit schema, mode, offline confirmation and timeout are required"))
	}
	var d db.OfflineEndpoint
	var a, b endpoint
	for _, item := range []struct {
		name  string
		value any
	}{{*database, &d}, {*source, &a}, {*destination, &b}} {
		if err := readEnv(item.name, item.value); err != nil {
			fail(err)
		}
	}
	if sameStore(a, b) {
		fail(errors.New("source and destination stores must differ"))
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	src, closeSrc, err := open(ctx, a, false)
	if err != nil {
		fail(err)
	}
	defer closeSrc()
	dst, closeDst, err := open(ctx, b, *mode == "copy")
	if err != nil {
		fail(err)
	}
	defer closeDst()
	walk := func(ctx context.Context, visit func(storage.ObjectMetadata) error) error {
		return db.WalkOfflineObjects(ctx, d, *schema, *offline, visit)
	}
	report, err := appstorage.CopyOfflineObjects(ctx, walk, src, dst, *mode == "plan", *offline)
	if err != nil {
		fail(err)
	}
	if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
		fail(errors.New("write report failed"))
	}
}
func fail(err error) { fmt.Fprintln(os.Stderr, err); os.Exit(1) }
