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
	p, err := r.actor(ctx, s)
	if err != nil {
		return nil, err
	}
	if err = r.identities.RequireGroupLevel(ctx, p, group, level); err != nil {
		return nil, err
	}
	return r, nil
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
	if request.IdempotencyKey == "" || r.migrationStorage.Shards[request.Source] == nil || r.migrationStorage.Shards[request.Target] == nil {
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
