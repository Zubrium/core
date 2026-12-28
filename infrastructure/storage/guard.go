package storage

import (
	"context"
	"io"

	domain "github.com/Zubrium/core/v3/domain/storage"
)

// WriteGuard verifies the placement guarantees for the backing file resource.
type WriteGuard interface{ Check(context.Context) error }

type GuardedStore struct {
	domain.Store
	Guard WriteGuard
}

func (s GuardedStore) Put(ctx context.Context, key string, r io.Reader, size int64, contentType string) error {
	if err := s.Guard.Check(ctx); err != nil {
		return err
	}
	return s.Store.Put(ctx, key, r, size, contentType)
}
func (s GuardedStore) Delete(ctx context.Context, key string) error {
	if err := s.Guard.Check(ctx); err != nil {
		return err
	}
	return s.Store.Delete(ctx, key)
}
