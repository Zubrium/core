package handlers

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	appcoord "github.com/Zubrium/core/v3/application/coordination"
	"github.com/Zubrium/core/v3/domain/access"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db/repositories"
)

// MigrationRequest names a configured shard and an expected catalog generation.
type MigrationRequest struct {
	Module         string `json:"module"`
	Namespace      string `json:"namespace"`
	Partition      uint32 `json:"partition"`
	Generation     int64  `json:"generation"`
	Source         string `json:"source"`
	Target         string `json:"target"`
	IdempotencyKey string `json:"idempotency_key"`
}

type ShardingCapability interface {
	Placement(context.Context, Session, string, string) (topology.Map, error)
	StartMigration(context.Context, Session, MigrationRequest) (WorkflowReceipt, error)
	Migration(context.Context, Session, string) (topology.Migration, error)
	ShardAudit(context.Context, Session, *repositories.ShardAuditCursor, int) ([]repositories.ShardAuditEntry, error)
	ListShards(context.Context, Session) ([]repositories.ShardRecord, error)
	RegisterShard(context.Context, Session, string) error
	DrainShard(context.Context, Session, string) error
	DetachShard(context.Context, Session, string) error
	CoordinatorPools(context.Context, Session) ([]CoordinatorPoolStatus, error)
}

type CoordinatorPoolStatus struct {
	ClassID string `json:"class_id"`
	Healthy bool   `json:"healthy"`
	Failure string `json:"failure,omitempty"`
}

type shardingCapability struct{ runtime *Runtime }

func (r *Runtime) Sharding() ShardingCapability { return shardingCapability{r} }

func (c shardingCapability) authorize(ctx context.Context, s Session, write bool) (*Runtime, error) {
	r := c.runtime
	if r == nil || r.migrationStorage == nil || r.identities == nil {
		return nil, ErrUnavailable
	}
	group, level := r.shardingAccess.Monitoring, access.LevelRead
	if write {
		group, level = r.shardingAccess.Balancing, access.LevelWrite
	}
	return c.authorizeGroup(ctx, s, group, level)
}

func (c shardingCapability) authorizeGroup(ctx context.Context, s Session, group string, level access.Level) (*Runtime, error) {
	r := c.runtime
	if r == nil || r.migrationStorage == nil || r.identities == nil {
		return nil, ErrUnavailable
	}
	p, err := r.actor(ctx, s)
	if err != nil {
		return nil, err
	}
	if err = r.identities.RequireGroupLevel(ctx, p, group, level); err != nil {
		return nil, err
	}
	return r, nil
}

func (c shardingCapability) CoordinatorPools(ctx context.Context, s Session) ([]CoordinatorPoolStatus, error) {
	if c.runtime == nil {
		return nil, ErrUnavailable
	}
	r, err := c.authorizeGroup(ctx, s, c.runtime.shardingAccess.Coordinator, access.LevelRead)
	if err != nil {
		return nil, err
	}
	service := r.coordinatorService()
	if service == nil {
		return nil, ErrUnavailable
	}
	poolHealth := service.PoolHealth()
	result := make([]CoordinatorPoolStatus, 0, len(poolHealth))
	for _, pool := range poolHealth {
		item := CoordinatorPoolStatus{ClassID: pool.ClassID, Healthy: pool.Healthy}
		if pool.Failure != nil {
			item.Failure = pool.Failure.Error()
		}
		result = append(result, item)
	}
	return result, nil
}

func (c shardingCapability) Placement(ctx context.Context, s Session, module, ns string) (topology.Map, error) {
	r, err := c.authorize(ctx, s, false)
	if err != nil {
		return topology.Map{}, err
	}
	return (repositories.PlacementCatalog{Pool: r.database}).Load(ctx, module, ns)
}

func (c shardingCapability) Migration(ctx context.Context, s Session, id string) (topology.Migration, error) {
	r, err := c.authorize(ctx, s, false)
	if err != nil {
		return topology.Migration{}, err
	}
	return r.migrationStorage.Catalog.Load(ctx, id)
}

func (c shardingCapability) StartMigration(ctx context.Context, s Session, request MigrationRequest) (WorkflowReceipt, error) {
	r, err := c.authorize(ctx, s, true)
	if err != nil {
		return WorkflowReceipt{}, err
	}
	if request.IdempotencyKey == "" || r.migrationStorage.Shards.Get(request.Source) == nil || r.migrationStorage.Shards.Get(request.Target) == nil {
		return WorkflowReceipt{}, ErrCoordinatorInvalid
	}
	raw, err := json.Marshal(request)
	if err != nil {
		return WorkflowReceipt{}, err
	}
	hash := sha256.Sum256(raw)
	m := topology.Migration{ID: hex.EncodeToString(hash[:]), Module: request.Module, Namespace: request.Namespace, Partition: request.Partition, Generation: request.Generation, Source: request.Source, Target: request.Target, Phase: topology.Copying}
	if !m.Valid() {
		return WorkflowReceipt{}, ErrCoordinatorInvalid
	}
	payload, err := json.Marshal(m)
	if err != nil {
		return WorkflowReceipt{}, err
	}
	client, err := r.newWorkflowClient(appcoord.PartitionTaskClass)
	if err != nil {
		return WorkflowReceipt{}, err
	}
	return client.Start(ctx, WorkflowStartRequest{OperationID: appcoord.PartitionOperation, ContractVersion: 1, IdempotencyKey: request.IdempotencyKey, Payload: payload})
}

func (c shardingCapability) ListShards(ctx context.Context, s Session) ([]repositories.ShardRecord, error) {
	r, err := c.authorize(ctx, s, false)
	if err != nil {
		return nil, err
	}
	if r.shardManager == nil {
		return nil, ErrUnavailable
	}
	return r.shardManager.List(ctx)
}
func (c shardingCapability) shardActor(ctx context.Context, s Session) (*Runtime, string, error) {
	if c.runtime == nil {
		return nil, "", ErrUnavailable
	}
	r, err := c.authorizeGroup(ctx, s, c.runtime.shardingAccess.Shards, access.LevelWrite)
	if err != nil {
		return nil, "", err
	}
	p, err := r.actor(ctx, s)
	if err != nil {
		return nil, "", err
	}
	if r.shardManager == nil {
		return nil, "", ErrUnavailable
	}
	return r, p.ID, nil
}
func (c shardingCapability) RegisterShard(ctx context.Context, s Session, id string) error {
	r, actor, err := c.shardActor(ctx, s)
	if err != nil {
		return err
	}
	return r.shardManager.Register(ctx, id, actor)
}
func (c shardingCapability) DrainShard(ctx context.Context, s Session, id string) error {
	r, actor, err := c.shardActor(ctx, s)
	if err != nil {
		return err
	}
	return r.shardManager.Drain(ctx, id, actor)
}
func (c shardingCapability) DetachShard(ctx context.Context, s Session, id string) error {
	r, actor, err := c.shardActor(ctx, s)
	if err != nil {
		return err
	}
	return r.shardManager.Detach(ctx, id, actor)
}

func (c shardingCapability) ShardAudit(ctx context.Context, s Session, before *repositories.ShardAuditCursor, limit int) ([]repositories.ShardAuditEntry, error) {
	if c.runtime == nil {
		return nil, ErrUnavailable
	}
	r, err := c.authorizeGroup(ctx, s, c.runtime.shardingAccess.Audit, access.LevelRead)
	if err != nil {
		return nil, err
	}
	if r.shardManager == nil {
		return nil, ErrUnavailable
	}
	return r.shardManager.Audit(ctx, before, limit)
}
