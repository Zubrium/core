package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Zubrium/core/v3/application/readrouting"
	"github.com/Zubrium/core/v3/application/resource"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db/repositories"

	"github.com/Zubrium/core/v3/infrastructure/db"
	mariaadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/mariadb"
	pgadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/postgres"
	sqliteadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
	"github.com/Zubrium/core/v3/presentation/lib/config"
)

type InvalidationSource func(ctx context.Context, reset func(), deliver func(string), report func(error))

type connection struct {
	pool   db.Pool
	watch  InvalidationSource
	writer *sqliteadapter.SQLiteDatabase
	reads  *readrouting.Router
}

func openDatabase(ctx context.Context, cfg config.RuntimeConfig, existingSQLite bool, resourceID string) (*connection, error) {
	batchSize := cfg.InvalidationBatchSize
	switch cfg.Database.Type {
	case config.DatabaseTypePostgres:
		open := pgadapter.OpenPostgreSQL
		if cfg.ResilienceProfile != topology.Standalone {
			open = pgadapter.OpenDurablePostgreSQL
		}
		migrationDatabase := cfg.Database
		migrationDatabase.URL = cfg.MigrationDatabaseURL
		migrationDatabase.MinConnections = 0
		migrationDatabase.MaxConnections = 2
		migrationPool, err := open(ctx, postgresPoolConfig(migrationDatabase))
		if err != nil {
			return nil, fmt.Errorf("open Core migration database: %w", err)
		}
		if err := pgadapter.Migrate(ctx, migrationPool, cfg.AtlasBinary, cfg.MigrationLockTimeout); err != nil {
			migrationPool.Close()
			return nil, fmt.Errorf("migrate Core schema with Atlas: %w", err)
		}
		migrationPool.Close()
		return openServerWithReads(ctx, cfg, resourceID)
	case config.DatabaseTypeSQLite:
		open := sqliteadapter.OpenSQLite
		if existingSQLite {
			open = sqliteadapter.OpenExistingSQLite
		}
		database, err := open(ctx, sqliteadapter.SQLiteConfig{
			Path: cfg.Database.SQLitePath, MaxConnections: int(cfg.Database.MaxConnections), BusyTimeout: cfg.Database.SQLiteBusyTimeout,
		})
		if err != nil {
			return nil, fmt.Errorf("open Core SQLite database: %w", err)
		}
		return &connection{pool: database.RelationalPool(), writer: database, watch: func(ctx context.Context, reset func(), deliver func(string), report func(error)) {
			database.WatchCacheInvalidations(ctx, batchSize*2, reset, deliver, report)
		}}, nil
	case config.DatabaseTypeMariaDB:
		open := mariaadapter.OpenMariaDB
		if cfg.ResilienceProfile != topology.Standalone {
			open = mariaadapter.OpenDurableMariaDB
		}
		migrationConfig := cfg.Database
		migrationConfig.URL = cfg.MigrationDatabaseURL
		migrationConfig.MinConnections, migrationConfig.MaxConnections = 0, 2
		migration, err := open(ctx, mariaPoolConfig(migrationConfig))
		if err != nil {
			return nil, err
		}
		err = mariaadapter.MigrateMariaDB(ctx, migration, cfg.MigrationDatabaseURL, cfg.AtlasBinary, cfg.MigrationLockTimeout)
		_ = migration.Close()
		if err != nil {
			return nil, fmt.Errorf("migrate Core MariaDB schema: %w", err)
		}
		return openServerWithReads(ctx, cfg, resourceID)
	default:
		return nil, errors.New("core database type must be postgres, sqlite or mariadb")
	}
}

// readOwnedPool releases replica pools and their dedicated fallback budget.
type readOwnedPool struct {
	db.Pool
	replicas []*repositories.SQLReplica
	budget   *resource.Manager
}

func (p *readOwnedPool) Close() error {
	var errs []error
	for _, replica := range p.replicas {
		errs = append(errs, replica.Close())
	}
	p.budget.Close()
	errs = append(errs, p.Pool.Close())
	return errors.Join(errs...)
}
func openServerWithReads(ctx context.Context, cfg config.RuntimeConfig, id string) (*connection, error) {
	conn, err := openServerRuntime(ctx, cfg, id)
	if err != nil || cfg.Database.ReadReplicas == nil {
		return conn, err
	}
	rc := cfg.Database.ReadReplicas
	budget, err := resource.New(rc.Fallback)
	if err != nil {
		_ = conn.pool.Close()
		return nil, err
	}
	owned := &readOwnedPool{Pool: conn.pool, budget: budget}
	resourceID := topology.Resource{Kind: "database", ID: id, Identity: placementIdentity(cfg.Database)}
	var readers []readrouting.Replica
	for _, endpoint := range rc.Endpoints {
		endpoint := endpoint
		replica := &repositories.SQLReplica{Dialect: cfg.Database.Type, Timeout: rc.ReadTimeout, Open: func(ctx context.Context) (db.Pool, error) {
			if err := rc.Verifier.VerifyReplica(ctx, resourceID, endpoint); err != nil {
				return nil, topology.ErrPrimaryUnavailable
			}
			dc := cfg.Database
			dc.URL = endpoint
			switch dc.Type {
			case config.DatabaseTypePostgres:
				pool, err := pgadapter.OpenPostgreSQL(ctx, postgresPoolConfig(dc))
				if err != nil {
					return nil, topology.ErrPrimaryUnavailable
				}
				if err = pgadapter.VerifySchemaSeal(ctx, pool); err != nil {
					pool.Close()
					return nil, err
				}
				if err = pgadapter.ValidateRuntimeAccess(ctx, pool); err != nil {
					pool.Close()
					return nil, topology.ErrPrimaryUnavailable
				}
				return pgadapter.WrapPostgreSQL(pool), nil
			case config.DatabaseTypeMariaDB:
				pool, err := mariaadapter.OpenMariaDB(ctx, mariaPoolConfig(dc))
				if err != nil {
					return nil, topology.ErrPrimaryUnavailable
				}
				if err = mariaadapter.ValidateMariaRuntimeAccess(ctx, pool); err != nil {
					_ = pool.Close()
					return nil, topology.ErrPrimaryUnavailable
				}
				return pool, nil
			}
			return nil, topology.ErrPrimaryUnavailable
		}}
		owned.replicas = append(owned.replicas, replica)
		readers = append(readers, replica)
	}
	conn.reads, err = readrouting.New(readers, budget)
	if err != nil {
		_ = owned.Close()
		return nil, err
	}
	conn.pool = owned
	return conn, nil
}

// A dynamic resolver is trusted to bind the endpoint to the requested
// database and to fence the previous writer before issuing a lease.
type watchedPool struct {
	db.Pool
	watch InvalidationSource
}

func openServerRuntime(ctx context.Context, cfg config.RuntimeConfig, resourceID string) (*connection, error) {
	open := func(ctx context.Context, database config.DatabaseConfig) (*watchedPool, error) {
		switch database.Type {
		case config.DatabaseTypePostgres:
			open := pgadapter.OpenPostgreSQL
			if cfg.ResilienceProfile != topology.Standalone {
				open = pgadapter.OpenDurablePostgreSQL
			}
			pool, err := open(ctx, postgresPoolConfig(database))
			if err != nil {
				return nil, err
			}
			var writable bool
			if err = pool.QueryRow(ctx, "SELECT NOT pg_is_in_recovery() AND current_setting('default_transaction_read_only') = 'off'").Scan(&writable); err != nil || !writable {
				pool.Close()
				return nil, topology.ErrPrimaryUnavailable
			}
			if err = pgadapter.VerifySchemaSeal(ctx, pool); err != nil {
				pool.Close()
				return nil, err
			}
			if err = pgadapter.ValidateRuntimeAccess(ctx, pool); err != nil {
				pool.Close()
				return nil, err
			}
			return &watchedPool{Pool: pgadapter.WrapPostgreSQL(pool), watch: func(ctx context.Context, reset func(), deliver func(string), report func(error)) {
				pgadapter.WatchCacheInvalidations(ctx, pool, reset, deliver, report)
			}}, nil
		case config.DatabaseTypeMariaDB:
			open := mariaadapter.OpenMariaDB
			if cfg.ResilienceProfile != topology.Standalone {
				open = mariaadapter.OpenDurableMariaDB
			}
			pool, err := open(ctx, mariaPoolConfig(database))
			if err != nil {
				return nil, err
			}
			var readOnly bool
			if err = pool.QueryRow(ctx, "SELECT @@global.read_only").Scan(&readOnly); err != nil || readOnly {
				_ = pool.Close()
				return nil, topology.ErrPrimaryUnavailable
			}
			if err = mariaadapter.ValidateMariaRuntimeAccess(ctx, pool); err != nil {
				_ = pool.Close()
				return nil, err
			}
			return &watchedPool{Pool: pool, watch: func(ctx context.Context, reset func(), _ func(string), _ func(error)) {
				mariaadapter.WatchCacheInvalidations(ctx, cfg.InvalidationBatchWindow, reset)
			}}, nil
		default:
			return nil, errors.New("unsupported server database")
		}
	}
	if cfg.Database.PrimaryMode == config.StablePrimary {
		pool, err := open(ctx, cfg.Database)
		if err != nil {
			return nil, err
		}
		return &connection{pool: pool, watch: pool.watch}, nil
	}
	if cfg.Database.PrimaryMode != config.DynamicPrimary {
		return nil, topology.ErrPrimaryUnavailable
	}
	resource := topology.Resource{Kind: "database", ID: resourceID, Identity: placementIdentity(cfg.Database)}
	following, err := db.NewFollowingPool(ctx, resource, cfg.Database.PrimaryResolver, func(ctx context.Context, lease topology.PrimaryLease) (db.Pool, error) {
		database := cfg.Database
		database.URL = lease.Endpoint
		pool, err := open(ctx, database)
		if err != nil {
			return nil, err
		}
		return pool, nil
	})
	if err != nil {
		return nil, err
	}
	return &connection{pool: following, watch: func(ctx context.Context, reset func(), deliver func(string), report func(error)) {
		for ctx.Err() == nil {
			err := following.UsePrimary(ctx, func(child context.Context, pool db.Pool) {
				pool.(*watchedPool).watch(child, reset, deliver, report)
			})
			if ctx.Err() != nil {
				return
			}
			reset()
			if err != nil {
				report(topology.ErrPrimaryUnavailable)
			}
			timer := time.NewTimer(cfg.InvalidationBatchWindow)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}}, nil
}

func mariaPoolConfig(cfg config.DatabaseConfig) mariaadapter.MariaDBConfig {
	return mariaadapter.MariaDBConfig{URL: cfg.URL, MinConnections: int(cfg.MinConnections), MaxConnections: int(cfg.MaxConnections),
		ConnectTimeout: cfg.ConnectTimeout, MaxLifetime: cfg.MaxLifetime, MaxIdleTime: cfg.MaxIdleTime}
}

func postgresPoolConfig(cfg config.DatabaseConfig) pgadapter.PostgreSQLPoolConfig {
	return pgadapter.PostgreSQLPoolConfig{
		URL: cfg.URL, MinConnections: cfg.MinConnections, MaxConnections: cfg.MaxConnections,
		ConnectTimeout: cfg.ConnectTimeout, MaxLifetime: cfg.MaxLifetime,
		MaxIdleTime: cfg.MaxIdleTime, HealthInterval: cfg.HealthInterval,
	}
}
