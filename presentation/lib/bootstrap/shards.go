package bootstrap

import (
	"context"
	"errors"
	"fmt"
	sqliteadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
	"golang.org/x/sys/unix"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/Zubrium/core/v3/application/readrouting"
	"github.com/Zubrium/core/v3/application/resilience"
	"github.com/Zubrium/core/v3/application/resource"
	"github.com/Zubrium/core/v3/application/routing"
	"github.com/Zubrium/core/v3/domain/coordination"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
	"github.com/Zubrium/core/v3/infrastructure/db/repositories"
	"github.com/Zubrium/core/v3/presentation/lib/config"
)

// ShardManager owns dynamically opened pools. Resource addresses are resolved
// exclusively by the host's trusted resolver, never from operator requests.
type ShardManager struct {
	mu         sync.Mutex
	cfg        config.RuntimeConfig
	catalog    repositories.ShardCatalog
	pools      *repositories.ShardPools
	directory  *routing.Directory
	resources  *resource.Manager
	guard      *resilience.Guard
	identities map[string]string
	release    map[string]func() error
	closed     bool
}

func (m *ShardManager) open(ctx context.Context, shard config.ShardConfig, prepared, existing bool) (db.Pool, routing.PhysicalStore, func() error, error) {
	cfg := m.cfg.ForShard(shard)
	if !topology.ValidShardID(shard.ID) || cfg.Database.Type != m.cfg.Database.Type {
		return nil, nil, nil, topology.ErrPlacementProof
	}
	if err := cfg.Validate(); err != nil {
		return nil, nil, nil, err
	}
	identity := placementIdentity(shard.Database)
	resourceID := topology.Resource{Kind: "database", ID: shard.ID, Identity: identity}
	if err := m.guard.AddResource(ctx, resourceID); err != nil {
		return nil, nil, nil, err
	}
	opened := false
	if prepared {
		defer func() {
			if !opened {
				_ = m.guard.RemoveResource(context.Background(), resourceID)
			}
		}()
	}
	var conn *connection
	var err error
	if !prepared {
		conn, err = openDatabase(ctx, cfg, existing, shard.ID)
	} else if cfg.Database.Type == config.DatabaseTypeSQLite {
		conn, err = openDatabase(ctx, cfg, true, shard.ID)
	} else {
		conn, err = openServerWithReads(ctx, cfg, shard.ID)
	}
	if err != nil {
		return nil, nil, nil, err
	}
	conn.pool = db.GuardedPool{Pool: conn.pool, Guard: m.guard.ForResource(topology.Resource{Kind: "database", ID: shard.ID, Identity: identity})}
	var writer *resource.Manager
	if conn.writer != nil {
		writer, err = resource.NewSerialObserved(cfg.Resources, cfg.Telemetry)
		if err != nil {
			_ = conn.pool.Close()
			return nil, nil, nil, err
		}
		conn.writer.SetWriterAdmission(writer)
	}
	pool := db.LimitedPool{Pool: conn.pool, Manager: m.resources}
	release := func() error {
		if writer != nil {
			writer.Close()
		}
		err := conn.pool.Close()
		if prepared {
			err = errors.Join(err, m.guard.RemoveResource(context.Background(), resourceID))
		}
		return err
	}
	store := repositories.PhysicalRepository{Reads: conn.reads, Pool: pool, Shard: shard.ID, MaxChangeBytes: m.cfg.Sharding.MaxJournalChangeBytes}
	opened = true
	return pool, store, release, nil
}

func (m *ShardManager) resolve(ctx context.Context, id, identity string) (config.ShardConfig, error) {
	if d := m.cfg.Sharding.Dynamic; d != nil && d.AutoSQLite != nil && strings.HasPrefix(id, "autosqlite-") {
		slot, err := strconv.Atoi(strings.TrimPrefix(id, "autosqlite-"))
		if err != nil || slot < 1 || slot > d.AutoSQLite.MaxShards || id != fmt.Sprintf("autosqlite-%04d", slot) {
			return config.ShardConfig{}, topology.ErrPlacementProof
		}
		shard := config.ShardConfig{ID: id, Database: m.cfg.Database}
		shard.Database.SQLitePath = filepath.Join(d.AutoSQLite.Directory, id+".db")
		if identity != "" && placementIdentity(shard.Database) != identity {
			return config.ShardConfig{}, topology.ErrPlacementProof
		}
		return shard, nil
	}
	if m.cfg.Sharding.Dynamic == nil || m.cfg.Sharding.Dynamic.Resolver == nil || !topology.ValidShardID(id) {
		return config.ShardConfig{}, topology.ErrPlacementProof
	}
	shard, err := m.cfg.Sharding.Dynamic.Resolver.ResolveShard(ctx, id)
	if err != nil {
		return config.ShardConfig{}, err
	}
	if shard.ID != id || shard.Database.Type != m.cfg.Database.Type || identity != "" && placementIdentity(shard.Database) != identity {
		return config.ShardConfig{}, topology.ErrPlacementProof
	}
	return shard, nil
}

// Sync makes catalog-registered resources available in this process. A
// resolver failure leaves existing resources intact and is retried by the host.
func (m *ShardManager) Sync(ctx context.Context) error {
	if ctx == nil {
		return topology.ErrPlacementProof
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return routing.ErrPlacement
	}
	records, err := m.catalog.List(ctx)
	if err != nil {
		return err
	}
	return syncShardRecords(ctx, records, m.syncShard)
}

// syncShardRecords keeps independent failures from blocking healthy shards.
func syncShardRecords(ctx context.Context, records []repositories.ShardRecord, syncOne func(context.Context, repositories.ShardRecord) error) error {
	var errs []error
	for _, record := range records {
		if err := ctx.Err(); err != nil {
			return errors.Join(append(errs, err)...)
		}
		if err := syncOne(ctx, record); err != nil {
			errs = append(errs, fmt.Errorf("sync shard %s: %w", record.ID, err))
		}
	}
	return errors.Join(append(errs, ctx.Err())...)
}

// syncShard runs with the manager lock held.
func (m *ShardManager) syncShard(ctx context.Context, r repositories.ShardRecord) error {
	if r.State == repositories.ShardDetached {
		if release := m.release[r.ID]; release != nil {
			if err := m.directory.RefreshAll(ctx); err != nil {
				return err
			}
			if err := m.directory.RemoveStore(r.ID); err != nil {
				return err
			}
			m.pools.Remove(r.ID)
			if err := release(); err != nil {
				return err
			}

			delete(m.release, r.ID)
			delete(m.identities, r.ID)
		}
		return nil
	}
	if id, ok := m.identities[r.ID]; ok {
		if id != r.Identity {
			return topology.ErrPlacementProof
		}
		return nil
	}
	shard, err := m.resolve(ctx, r.ID, r.Identity)
	if err != nil {
		return err
	}
	pool, store, release, err := m.open(ctx, shard, true, true)
	if err != nil {
		return err
	}
	if err = repositories.VerifyShardIdentity(ctx, pool, r.ID, r.Identity, false); err != nil {
		return errors.Join(err, release())
	}
	if err = m.directory.AddStore(ctx, r.ID, store); err != nil {
		return errors.Join(err, release())
	}
	if err = m.pools.Add(r.ID, pool); err != nil {
		return errors.Join(err, release())
	}
	m.identities[r.ID] = r.Identity
	m.release[r.ID] = release
	return nil
}

// Register accepts only an ID known to the trusted resolver. The prepared
// database must already have the sealed Core schema and runtime privileges.
func (m *ShardManager) Register(ctx context.Context, id, actor string) error {
	if strings.HasPrefix(id, "autosqlite-") {
		return topology.ErrPlacementProof
	}
	return m.register(ctx, id, actor, nil)
}
func (m *ShardManager) register(ctx context.Context, id, actor string, inventory *coordination.ShardInventory) error {
	if actor == "" || len(actor) > 64 {
		return topology.ErrPlacementProof
	}
	m.mu.Lock()
	if m.closed || m.identities[id] != "" {
		m.mu.Unlock()
		return topology.ErrPlacementProof
	}
	shard, err := m.resolve(ctx, id, "")
	if err != nil {
		m.mu.Unlock()
		return err
	}
	// Verify access without migrating or modifying the prepared database.
	pool, _, release, err := m.open(ctx, shard, true, true)
	if err != nil {
		m.mu.Unlock()
		return err
	}
	if err = repositories.VerifyShardIdentity(ctx, pool, id, placementIdentity(shard.Database), true); err != nil {
		closeErr := release()
		m.mu.Unlock()
		return errors.Join(err, closeErr)
	}
	record := repositories.ShardRecord{ID: id, Identity: placementIdentity(shard.Database), State: repositories.ShardActive}
	if inventory == nil {
		err = m.catalog.Register(ctx, record, actor)
	} else {
		err = m.catalog.RegisterBalanced(ctx, record, actor, inventory)
	}
	closeErr := release()
	m.mu.Unlock()
	if err != nil || closeErr != nil {
		return errors.Join(err, closeErr)
	}
	return m.Sync(ctx)
}

// ShardIDs reads the durable dynamic registry and combines it with configured
// static shards. Draining shards still consume shared resources; detached ones
// are no longer part of the serving inventory.
func (m *ShardManager) ShardIDs(ctx context.Context) ([]string, error) {
	if m == nil || ctx == nil {
		return nil, topology.ErrPlacementProof
	}
	m.mu.Lock()
	if m.closed || m.cfg.Sharding == nil {
		m.mu.Unlock()
		return nil, topology.ErrPlacementProof
	}
	ids := []string{m.cfg.Sharding.SystemID}
	for _, shard := range m.cfg.Sharding.Shards {
		ids = append(ids, shard.ID)
	}
	m.mu.Unlock()
	records, err := m.catalog.List(ctx)
	if err != nil {
		return nil, err
	}
	for _, record := range records {
		if record.State != repositories.ShardDetached {
			ids = append(ids, record.ID)
		}
	}
	sort.Strings(ids)
	for i, id := range ids {
		if !topology.ValidShardID(id) || i > 0 && ids[i-1] == id {
			return nil, topology.ErrPlacementProof
		}
	}
	return ids, nil
}

// StaticShardIDs returns the immutable configured inventory, including the system shard.
func (m *ShardManager) StaticShardIDs() ([]string, error) {
	if m == nil {
		return nil, topology.ErrPlacementProof
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed || m.cfg.Sharding == nil {
		return nil, topology.ErrPlacementProof
	}
	ids := []string{m.cfg.Sharding.SystemID}
	for _, shard := range m.cfg.Sharding.Shards {
		ids = append(ids, shard.ID)
	}
	return ids, nil
}

// StaticInventoryFingerprint binds coordinator replicas to the configured
// physical shard identities. Dynamic shards are governed by the SQL catalog.
func (m *ShardManager) StaticInventoryFingerprint() (string, error) {
	if m == nil {
		return "", topology.ErrPlacementProof
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed || m.cfg.Sharding == nil {
		return "", topology.ErrPlacementProof
	}
	identities := map[string]string{m.cfg.Sharding.SystemID: placementIdentity(m.cfg.Database)}
	for _, shard := range m.cfg.Sharding.Shards {
		identities[shard.ID] = placementIdentity(shard.Database)
	}
	return placementIdentity(identities), nil
}

func (m *ShardManager) List(ctx context.Context) ([]repositories.ShardRecord, error) {
	return m.catalog.List(ctx)
}
func (m *ShardManager) Drain(ctx context.Context, id, actor string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return routing.ErrPlacement
	}
	identity := m.identities[id]
	if identity == "" || id == m.cfg.Sharding.SystemID {
		return topology.ErrPlacementProof
	}
	for _, s := range m.cfg.Sharding.Shards {
		if s.ID == id {
			return topology.ErrPlacementProof
		}
	}
	return m.catalog.Drain(ctx, id, identity, actor)
}
func (m *ShardManager) close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	var result error
	for id, release := range m.release {
		if release != nil {
			if err := release(); err != nil {
				result = errors.Join(result, err)
			} else {
				delete(m.release, id)
			}
		}
	}
	return result
}

func openShards(ctx context.Context, cfg config.RuntimeConfig, system db.Pool, systemReads *readrouting.Router, resources *resource.Manager, guard *resilience.Guard) (*routing.Directory, *repositories.MigrationStorage, *ShardManager, func() error, error) {
	catalog := repositories.PlacementCatalog{Pool: system}
	configured, err := catalog.Configured(ctx)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	if cfg.Sharding == nil {
		if configured {
			return nil, nil, nil, nil, routing.ErrPlacement
		}
		return nil, nil, nil, nil, nil
	}
	pools := map[string]db.Pool{cfg.Sharding.SystemID: system}
	stores := map[string]routing.PhysicalStore{cfg.Sharding.SystemID: repositories.PhysicalRepository{Pool: system, Reads: systemReads, Shard: cfg.Sharding.SystemID, MaxChangeBytes: cfg.Sharding.MaxJournalChangeBytes}}
	m := &ShardManager{cfg: cfg, catalog: repositories.ShardCatalog{Pool: system}, resources: resources, guard: guard, release: make(map[string]func() error), identities: map[string]string{cfg.Sharding.SystemID: placementIdentity(cfg.Database)}}
	fail := func(err error) (*routing.Directory, *repositories.MigrationStorage, *ShardManager, func() error, error) {
		return nil, nil, nil, nil, errors.Join(err, m.close())
	}
	add := func(shard config.ShardConfig, prepared bool) error {
		pool, store, release, err := m.open(ctx, shard, prepared, configured)
		if err != nil {
			return fmt.Errorf("open shard %s: %w", shard.ID, err)
		}
		if prepared {
			if err = repositories.VerifyShardIdentity(ctx, pool, shard.ID, placementIdentity(shard.Database), false); err != nil {
				return errors.Join(err, release())
			}
		}
		m.release[shard.ID] = release
		pools[shard.ID] = pool
		stores[shard.ID] = store
		m.identities[shard.ID] = placementIdentity(shard.Database)
		return nil
	}
	for _, shard := range cfg.Sharding.Shards {
		if err = add(shard, false); err != nil {
			return fail(err)
		}
	}
	records, err := m.catalog.List(ctx)
	if err != nil {
		return fail(err)
	}
	for _, r := range records {
		if r.State == repositories.ShardDetached {
			continue
		}
		if m.identities[r.ID] != "" {
			return fail(topology.ErrPlacementProof)
		}
		shard, e := m.resolve(ctx, r.ID, r.Identity)
		if e != nil {
			return fail(e)
		}
		if err = add(shard, true); err != nil {
			return fail(err)
		}
	}
	d, err := routing.OpenDirectory(ctx, catalog, cfg.Sharding.Assignments, stores)
	if err != nil {
		return fail(err)
	}
	if cfg.Sharding.OperationObserver != nil {
		if err = d.SetOperationObserver(cfg.Sharding.OperationObserver); err != nil {
			return fail(err)
		}
	}
	m.directory = d
	m.pools = repositories.NewShardPools(pools)
	w := cfg.Sharding.MigrationWorker
	storage := &repositories.MigrationStorage{Catalog: repositories.MigrationCatalog{Pool: system}, Shards: m.pools, MaxChangeBytes: cfg.Sharding.MaxJournalChangeBytes, MaxPageBytes: w.PageBytes, PageRows: w.PageRows}
	return d, storage, m, m.close, nil
}

func (m *ShardManager) Detach(ctx context.Context, id, actor string) error {
	m.mu.Lock()
	if m.closed || id == m.cfg.Sharding.SystemID {
		m.mu.Unlock()
		return topology.ErrPlacementProof
	}
	for _, s := range m.cfg.Sharding.Shards {
		if s.ID == id {
			m.mu.Unlock()
			return topology.ErrPlacementProof
		}
	}
	identity := m.identities[id]
	if identity == "" {
		m.mu.Unlock()
		return topology.ErrPlacementProof
	}
	err := m.catalog.Detach(ctx, id, identity, actor)
	m.mu.Unlock()
	if err != nil {
		return err
	}
	return m.Sync(ctx)
}

func (m *ShardManager) Audit(ctx context.Context, before *repositories.ShardAuditCursor, limit int) ([]repositories.ShardAuditEntry, error) {
	return m.catalog.Audit(ctx, before, limit)
}

// ProvisionSQLite creates at most the configured number of fixed-name files.
// Unknown existing files are skipped and are never opened or overwritten.
func (m *ShardManager) ProvisionSQLite(ctx context.Context, observed []string) (string, error) {
	static, err := m.StaticShardIDs()
	if err != nil || len(observed) == 0 {
		return "", topology.ErrPlacementProof
	}
	inventory := &coordination.ShardInventory{Static: static, Observed: observed}
	m.mu.Lock()
	if m.closed || m.cfg.Sharding.Dynamic == nil || m.cfg.Sharding.Dynamic.AutoSQLite == nil {
		m.mu.Unlock()
		return "", topology.ErrPlacementProof
	}
	a := *m.cfg.Sharding.Dynamic.AutoSQLite
	m.mu.Unlock()
	st, err := os.Lstat(a.Directory)
	if err != nil || !st.IsDir() || st.Mode()&os.ModeSymlink != 0 || st.Mode().Perm()&0077 != 0 {
		return "", topology.ErrPlacementProof
	}
	var fs unix.Statfs_t
	if err = unix.Statfs(a.Directory, &fs); err != nil {
		return "", err
	}
	if fs.Bsize <= 0 || uint64(fs.Bavail) < a.MinFreeBytes/uint64(fs.Bsize)+1 {
		return "", topology.ErrPlacementProof
	}
	for slot := 1; slot <= a.MaxShards; slot++ {
		if err = ctx.Err(); err != nil {
			return "", err
		}
		id := fmt.Sprintf("autosqlite-%04d", slot)
		path := filepath.Join(a.Directory, id+".db")
		f, e := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if errors.Is(e, os.ErrExist) {
			continue
		}
		if e != nil {
			return "", e
		}
		if e = f.Close(); e != nil {
			return "", e
		}
		// A failed initialization leaves the new file for operator inspection.
		database, e := sqliteadapter.OpenSQLite(ctx, sqliteadapter.SQLiteConfig{Path: path, MaxConnections: int(m.cfg.Database.MaxConnections), BusyTimeout: m.cfg.Database.SQLiteBusyTimeout})
		if e != nil {
			return "", e
		}
		if e = database.Close(); e != nil {
			return "", e
		}
		if e = m.register(ctx, id, "core-auto-balance", inventory); e != nil {
			return "", e
		}
		return id, nil
	}
	return "", errors.New("automatic SQLite shard limit reached")
}

func (m *ShardManager) Balancing(ctx context.Context) (bool, error) {
	return m.catalog.Balancing(ctx)
}

func (m *ShardManager) SetBalancing(ctx context.Context, actor string, enabled bool) error {
	return m.catalog.SetBalancing(ctx, m.cfg.Sharding.SystemID, actor, enabled)
}
