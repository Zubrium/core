//go:build core_test_sources

package storage

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	appcache "github.com/Zubrium/core/v2/application/cache"
	"github.com/Zubrium/core/v2/domain/access"
	corecache "github.com/Zubrium/core/v2/infrastructure/cache"
)

type readCacheEpoch struct {
	err      error
	revision int64
}

func (e *readCacheEpoch) AccessState(context.Context, string, string) (int64, int64, error) {
	return 1, e.revision, e.err
}
func (e *readCacheEpoch) Revision(context.Context, string) (int64, error) { return e.revision, e.err }

type readCacheAuthorizer struct{ metadata *fakeMetadata }

func (a readCacheAuthorizer) Authorize(ctx context.Context, principal, file, action string) (appcache.Authorization, error) {
	revision, groups, err := a.metadata.Authorize(ctx, principal, file, access.Action(action))
	return appcache.Authorization{PrincipalID: principal, FileID: file, Action: action, Revision: revision, AccessEpoch: 1, Groups: groups}, err
}

type invalidatingReadBytes struct {
	*fakeBytes
	afterRead func()
}

type invalidatingReadCloser struct {
	io.ReadCloser
	afterRead func()
}

func (r invalidatingReadCloser) Close() error {
	err := r.ReadCloser.Close()
	r.afterRead()
	return err
}

func (b invalidatingReadBytes) Read(ctx context.Context, key string) (io.ReadCloser, error) {
	reader, err := b.fakeBytes.Read(ctx, key)
	if err != nil {
		return nil, err
	}
	return invalidatingReadCloser{ReadCloser: reader, afterRead: b.afterRead}, nil
}

// A cache clear can occur after an authorized read and before byte-cache
// insertion. It must not turn a valid file read into a service outage.
func TestReadDuringCacheInvalidation(t *testing.T) {
	for _, scenario := range []string{"clear", "revoked", "database unavailable", "changed revision"} {
		t.Run(scenario, func(t *testing.T) {
			service, metadata, source, _, _, _, _ := testService()
			epoch := &readCacheEpoch{revision: 3}
			store, err := appcache.NewStore(appcache.StoreConfig{
				BytesMaxBytes: 1024, MetadataMaxBytes: 4096, MaxObjectBytes: 100,
				BytesTTL: time.Minute, MetadataTTL: time.Minute, Shards: 1, PromotionInterval: 1,
				CoalesceEnabled: true, CoalesceMaxWaiters: 8, CoalesceTimeout: time.Second,
				AccessMaxEntries: 64, AccessMaxBytes: 4096, AccessTTL: time.Minute,
				InvalidationBatchSize: 64, InvalidationBatchWindow: time.Millisecond,
				Epoch: epoch, Observer: noopCacheObserver{}, CacheFactory: corecache.Factory{},
			})
			if err != nil {
				t.Fatal(err)
			}
			service.bytes = invalidatingReadBytes{fakeBytes: source, afterRead: func() {
				store.OnReconnect()
				if scenario == "revoked" {
					metadata.authorizeErr = ErrForbidden
				}
				if scenario == "database unavailable" {
					epoch.err = errors.New("database unavailable")
				}
				if scenario == "changed revision" {
					epoch.revision = 4
					metadata.object.Revision = 4
				}
			}}
			service = service.WithAuthorizationCache(store, readCacheAuthorizer{metadata})
			body, _, err := service.Read(context.Background(), metadata.principal, metadata.object.ID)
			if scenario != "clear" {
				if err == nil || body != nil {
					t.Fatalf("read after %s must fail closed", scenario)
				}
				return
			}
			if err != nil {
				t.Fatalf("read after cache clear: %v", err)
			}
			defer body.Close()
			data, err := io.ReadAll(body)
			if err != nil || string(data) != source.data {
				t.Fatalf("read bytes: %q, %v", data, err)
			}
		})
	}
}

type noopCacheObserver struct{}

func (noopCacheObserver) IncCounter(context.Context, string, float64, ...appcache.Label)       {}
func (noopCacheObserver) SetGauge(context.Context, string, float64, ...appcache.Label)         {}
func (noopCacheObserver) ObserveHistogram(context.Context, string, float64, ...appcache.Label) {}
