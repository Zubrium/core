package handlers

import (
	"context"
	"errors"
	"net/http"

	"github.com/Zubrium/core/v3/domain/access"
	"github.com/Zubrium/core/v3/domain/topology"
	rpc "github.com/Zubrium/core/v3/presentation/rpc/sharding"
)

// ShardingRPC binds the operator transport to authorized Core capabilities.
func (r *Runtime) ShardingRPC() rpc.Backend[Session] {
	c := r.Sharding()
	return rpc.Backend[Session]{
		Authenticate: func(ctx context.Context, t string) (Session, error) {
			s, _, e := r.Identity().Authenticate(ctx, t)
			return s, e
		},
		Resources: func(ctx context.Context, s Session) (any, error) { return r.ResourceStatus(ctx, s) },
		Balancing: c.Balancing, SetBalancing: c.SetBalancing,
		Audit: func(ctx context.Context, s Session, q *rpc.ShardAuditCursor, n int) (any, error) {
			var cursor *ShardAuditCursor
			if q != nil {
				cursor = &ShardAuditCursor{AtMicroseconds: q.AtMicroseconds, ID: q.ID}
			}
			return c.ShardAudit(ctx, s, cursor, n)
		},
		List: func(ctx context.Context, s Session) (any, error) { return c.ListShards(ctx, s) },
		ShardAction: func(ctx context.Context, s Session, a, id string) error {
			switch a {
			case "register":
				return c.RegisterShard(ctx, s, id)
			case "drain":
				return c.DrainShard(ctx, s, id)
			case "detach":
				return c.DetachShard(ctx, s, id)
			}
			return ErrCoordinatorInvalid
		},
		Placement: func(ctx context.Context, s Session, m, n string) (any, error) { return c.Placement(ctx, s, m, n) },
		Migration: func(ctx context.Context, s Session, id string) (any, error) { return c.Migration(ctx, s, id) },
		Pools:     func(ctx context.Context, s Session) (any, error) { return c.CoordinatorPools(ctx, s) },
		StartMigration: func(ctx context.Context, s Session, q rpc.MigrationRequest) (any, string, error) {
			m := MigrationRequest{Module: q.Module, Namespace: q.Namespace, Partition: q.Partition, Generation: q.Generation, Source: q.Source, Target: q.Target, IdempotencyKey: q.IdempotencyKey}
			v, e := c.StartMigration(ctx, s, m)
			return v, MigrationID(m), e
		},
		Failure: func(e error) (int, string) {
			switch {
			case errors.Is(e, access.ErrForbidden), errors.Is(e, access.ErrUnauthorized):
				return http.StatusForbidden, "operation_denied"
			case errors.Is(e, ErrCoordinatorConflict), errors.Is(e, topology.ErrMigrationState), errors.Is(e, topology.ErrPlacementProof):
				return http.StatusConflict, "conflict"
			case errors.Is(e, ErrCoordinatorInvalid):
				return http.StatusBadRequest, "invalid_request"
			case errors.Is(e, topology.ErrStaleMap):
				return http.StatusConflict, "stale_placement"
			}
			return http.StatusServiceUnavailable, "unavailable"
		},
	}
}
