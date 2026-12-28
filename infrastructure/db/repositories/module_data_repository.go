package repositories

import (
	"context"
	"github.com/Zubrium/core/v3/application/readrouting"

	"github.com/Zubrium/core/v3/domain/data"
	sqldb "github.com/Zubrium/core/v3/infrastructure/db"
)

// ModuleDataRepository implements the shared scoped JSON record port over
// data.records. The caller must obtain a per-owner application
// capability before any operation reaches this adapter.
type ModuleDataRepository struct {
	Pool  sqldb.Pool
	Reads *readrouting.Router
}

func (r ModuleDataRepository) Get(ctx context.Context, engineID string, key data.Key) (data.Record, error) {
	return GetModuleData(ctx, r.Pool, engineID, key)
}

// GetWithPolicy is only used for explicitly opted-in application reads.
func (r ModuleDataRepository) GetWithPolicy(ctx context.Context, engineID string, key data.Key, policy data.ReadPolicy) (data.Record, error) {
	if r.Reads == nil {
		if policy.Mode != data.ReadStrong || !policy.Valid() {
			return data.Record{}, readrouting.ErrPolicy
		}
		return r.Get(ctx, engineID, key)
	}
	return r.Reads.Read(ctx, policy, engineID, key, r.Get)
}

func (r ModuleDataRepository) GetExpired(ctx context.Context, engineID string, key data.Key) (data.Record, error) {
	return GetExpiredModuleData(ctx, r.Pool, engineID, key)
}

func (r ModuleDataRepository) Put(ctx context.Context, engineID string, key data.Key, value data.Value, expected data.Revision, maxPayload, maxIndex int) (data.Record, error) {
	n, ok := expected.Persistent()
	if !ok {
		return data.Record{}, data.ErrInvalid
	}
	return PutModuleData(ctx, r.Pool, engineID, key, value, n, maxPayload, maxIndex)
}

func (r ModuleDataRepository) Delete(ctx context.Context, engineID string, key data.Key, expected data.Revision) error {
	n, ok := expected.Persistent()
	if !ok || n == 0 {
		return data.ErrInvalid
	}
	return DeleteModuleData(ctx, r.Pool, engineID, key, n)
}

func (r ModuleDataRepository) Batch(ctx context.Context, engineID string, mutations []data.Mutation, maxOperations, maxBatchBytes, maxPayload, maxIndex int) error {
	return BatchModuleData(ctx, r.Pool, engineID, mutations, maxOperations, maxBatchBytes, maxPayload, maxIndex)
}

func (r ModuleDataRepository) List(ctx context.Context, engineID, namespace, scopeType, scopeID, after string, selectors []data.ContainmentSelector, limit int) ([]data.Key, []data.Record, string, error) {
	return ListModuleData(ctx, r.Pool, engineID, namespace, scopeType, scopeID, after, selectors, limit)
}

func (r ModuleDataRepository) ListExpired(ctx context.Context, engineID, namespace, scopeType, scopeID, after string, limit int) ([]data.Key, []data.Record, string, error) {
	return ListExpiredModuleData(ctx, r.Pool, engineID, namespace, scopeType, scopeID, after, limit)
}

var _ data.Repository = ModuleDataRepository{}
