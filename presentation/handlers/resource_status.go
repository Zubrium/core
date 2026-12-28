package handlers

import (
	"context"

	"github.com/Zubrium/core/v3/application/resource"
	"github.com/Zubrium/core/v3/domain/access"
)

// ResourceStatus exposes only the current Runtime's SQL admission budgets.
func (r *Runtime) ResourceStatus(ctx context.Context, session Session) ([]resource.LaneStats, error) {
	if r == nil || r.resources == nil {
		return nil, ErrUnavailable
	}
	if _, err := (shardingCapability{r}).authorizeGroup(ctx, session, r.shardingAccess.Resources, access.LevelRead); err != nil {
		return nil, err
	}
	return r.resources.Snapshot(), nil
}
