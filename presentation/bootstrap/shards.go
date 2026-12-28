package bootstrap

import (
	"context"
	"errors"
	"fmt"

	"github.com/Zubrium/core/v3/application/readrouting"
	"github.com/Zubrium/core/v3/application/resilience"
	"github.com/Zubrium/core/v3/application/resource"
	"github.com/Zubrium/core/v3/application/routing"
	"github.com/Zubrium/core/v3/infrastructure/db"
	"github.com/Zubrium/core/v3/infrastructure/db/repositories"
	"github.com/Zubrium/core/v3/presentation/config"
)

func openShards(ctx context.Context, cfg config.RuntimeConfig, system db.Pool, systemReads *readrouting.Router, resources *resource.Manager, guard *resilience.Guard) (*routing.Directory, *repositories.MigrationStorage, func() error, error) {
	catalog := repositories.PlacementCatalog{Pool: system}
	configured, err := catalog.Configured(ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	if cfg.Sharding == nil {
		if configured {
			return nil, nil, nil, routing.ErrPlacement
		}
		return nil, nil, nil, nil
	}
	pools := map[string]db.Pool{cfg.Sharding.SystemID: system}
	stores := map[string]routing.PhysicalStore{cfg.Sharding.SystemID: repositories.PhysicalRepository{Pool: system, Reads: systemReads, Shard: cfg.Sharding.SystemID, MaxChangeBytes: cfg.Sharding.MaxJournalChangeBytes}}
	var release []func() error
	closeAll := func() error {
		var result error
		for i := len(release) - 1; i >= 0; i-- {
			if release[i] != nil {
				if err := release[i](); err != nil {
					result = errors.Join(result, err)
				} else {
					release[i] = nil
				}
			}
		}
		return result
	}
	for _, shard := range cfg.Sharding.Shards {
		conn, err := openDatabase(ctx, cfg.ForShard(shard), configured, shard.ID)
		if err != nil {
			return nil, nil, nil, errors.Join(fmt.Errorf("open shard %s: %w", shard.ID, err), closeAll())
		}
		conn.pool = db.GuardedPool{Pool: conn.pool, Guard: guard}
		var writer *resource.Manager
		release = append(release, func() error { writer.Close(); return conn.pool.Close() })
		if conn.writer != nil {
			writer, err = resource.NewSerial(cfg.Resources)
			if err != nil {
				return nil, nil, nil, errors.Join(err, closeAll())
			}
			conn.writer.SetWriterAdmission(writer)
		}
		pools[shard.ID] = db.LimitedPool{Pool: conn.pool, Manager: resources}
		stores[shard.ID] = repositories.PhysicalRepository{Reads: conn.reads, Pool: db.LimitedPool{Pool: conn.pool, Manager: resources}, Shard: shard.ID, MaxChangeBytes: cfg.Sharding.MaxJournalChangeBytes}
	}
	d, err := routing.OpenDirectory(ctx, catalog, cfg.Sharding.Assignments, stores)
	if err != nil {
		return nil, nil, nil, errors.Join(err, closeAll())
	}
	w := cfg.Sharding.MigrationWorker
	storage := &repositories.MigrationStorage{Catalog: repositories.MigrationCatalog{Pool: system}, Shards: pools, MaxChangeBytes: cfg.Sharding.MaxJournalChangeBytes, MaxPageBytes: w.PageBytes, PageRows: w.PageRows}
	return d, storage, closeAll, nil
}
