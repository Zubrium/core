//go:build core_load_harness && core_test_sources

// Package fixture owns disposable Core instances for load tests and benchmarks.
package fixture

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	admissioncoord "github.com/Zubrium/core/v3/domain/coordination"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/metrics"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Zubrium/core/v3/infrastructure/db/adapters/mariadb"
	core "github.com/Zubrium/core/v3/presentation/lib"
	"github.com/Zubrium/core/v3/tests/testsupport/s3mock"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	mysql "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	_ "github.com/jackc/pgx/v5/stdlib"
	_ "modernc.org/sqlite"
)

type Options struct {
	RunID, Workspace, Backend, Atlas string
	Faults                           bool
}

type counters struct {
	mu     sync.Mutex
	values map[string]float64
}

func (c *counters) add(name string, value float64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.values[name] += value
}

func metricKey(name string, labels []core.CacheLabel) string {
	for _, label := range labels {
		name += "|" + label.Key + "=" + label.Value
	}
	return name
}

func (c *counters) IncCounter(_ context.Context, name string, value float64, labels ...core.CacheLabel) {
	c.add(metricKey(name, labels), value)
}
func (c *counters) SetGauge(_ context.Context, name string, value float64, labels ...core.CacheLabel) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.values[metricKey(name, labels)] = value
}
func (c *counters) ObserveHistogram(context.Context, string, float64, ...core.CacheLabel) {}
func (c *counters) snapshot() map[string]float64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]float64, len(c.values))
	for key, value := range c.values {
		out[key] = value
	}
	return out
}

type Fixture struct {
	counterSequence                         atomic.Uint64
	admission                               admissionStats
	lifetime                                context.Context
	fatalEvents                             atomic.Int64
	mu                                      sync.RWMutex
	cfg                                     core.RuntimeConfig
	rt                                      *core.Runtime
	session                                 core.Session
	denied                                  core.Session
	observer                                *sql.DB
	credential, fileID, deniedCredential    string
	store                                   *core.ModuleDataStore
	placement                               core.Placement
	workflow                                *core.WorkflowClient
	root, sqlitePath                        string
	mock                                    *s3mock.Server
	s3Fault                                 *s3FaultProxy
	proxy                                   *faultProxy
	metrics                                 *counters
	errorMu                                 sync.Mutex
	recentErrors                            []string
	submitted, completed, running, failures atomic.Int64
}

var runIDPattern = regexp.MustCompile(`^[a-z0-9]{8,24}$`)

func New(ctx context.Context, opts Options) (*Fixture, error) {
	if !runIDPattern.MatchString(opts.RunID) || !filepath.IsAbs(opts.Workspace) {
		return nil, errors.New("valid run ID and absolute workspace required")
	}
	switch opts.Backend {
	case "sqlite-fs", "sqlite-s3mock", "postgres-fs", "postgres-s3mock", "postgres-s3", "sqlite-minio", "postgres-minio", "mariadb-fs", "mariadb-minio":
	default:
		return nil, errors.New("unsupported backend")
	}
	if os.Getenv("CORE_LOAD_CONFIRM") != opts.RunID {
		return nil, errors.New("CORE_LOAD_CONFIRM must equal the run ID")
	}
	f := &Fixture{lifetime: ctx, metrics: &counters{values: make(map[string]float64)}}
	root := filepath.Join(opts.Workspace, "core-load-"+opts.RunID)
	if err := os.Mkdir(root, 0700); err != nil {
		return nil, err
	}
	var err error
	f.root = root
	fail := func(err error) (*Fixture, error) { _ = f.Close(); return nil, err }
	for _, name := range []string{"database", "objects"} {
		if err := os.Mkdir(filepath.Join(root, name), 0700); err != nil {
			return fail(err)
		}
	}
	f.sqlitePath = filepath.Join(root, "database", "core.db")
	// Standalone Go benchmarks use the same explicit baseline as run.py.
	slots, connections, pinned, interactiveQueue := 3, 12, 2, 64
	for name, dest := range map[string]*int{"CORE_LOAD_RESOURCE_SLOTS": &slots, "CORE_LOAD_DB_CONNECTIONS": &connections, "CORE_LOAD_PINNED_CONNECTIONS": &pinned, "CORE_LOAD_INTERACTIVE_QUEUE": &interactiveQueue} {
		if raw := os.Getenv(name); raw != "" {
			n, e := strconv.Atoi(raw)
			if e != nil || n < 1 || n > 512 {
				return fail(errors.New("invalid load fixture resource limits"))
			}
			*dest = n
		}
	}
	// Pinned connections and one dedicated PostgreSQL listener fit in the pool.
	if slots < 3 || pinned < 1 || pinned > slots || connections > 256 || slots+pinned+1 > connections {
		return fail(errors.New("invalid load fixture resource limits"))
	}

	cfg := core.RuntimeConfig{
		ExecutionProfile:      core.Full,
		ResilienceProfile:     core.Standalone,
		FileReadPolicies:      map[core.FileClass]core.FileReadPolicy{core.FileCritical: {Mode: core.DrainActive, MaxLifetime: time.Minute}, core.FileRebuildable: {Mode: core.DrainActive, MaxLifetime: time.Minute}, core.FileEphemeral: {Mode: core.DrainActive, MaxLifetime: time.Minute}},
		Resources:             core.ResourceConfig{Total: slots, PinnedConnections: pinned, Critical: core.ResourceLane{MaxConcurrent: slots, Reserved: 1, Queue: 32, Wait: time.Second}, Interactive: core.ResourceLane{MaxConcurrent: slots, Reserved: 1, Queue: interactiveQueue, Wait: time.Second}, Background: core.ResourceLane{MaxConcurrent: slots - 1, Queue: 16, Wait: time.Second}},
		AccessGroups:          map[string]core.AccessLevel{"content": core.AccessLevelWrite},
		CacheEnabled:          true,
		CacheObserver:         f.metrics,
		Telemetry:             &f.admission,
		InvalidationBatchSize: 8, InvalidationBatchWindow: 10 * time.Millisecond,
		CacheStore: core.CacheStoreConfig{BytesMaxBytes: 1 << 20, MetadataMaxBytes: 1 << 20, MaxObjectBytes: 1 << 16,
			BytesTTL: time.Minute, MetadataTTL: time.Minute, Shards: 4, PromotionInterval: 1,
			CoalesceEnabled: true, CoalesceMaxWaiters: 64, CoalesceTimeout: time.Second,
			AccessMaxEntries: 1024, AccessMaxBytes: 1 << 20, AccessTTL: time.Minute,
			InvalidationBatchSize: 8, InvalidationBatchWindow: 10 * time.Millisecond},
		MaxMetadataBytes: 1 << 16, MaxObjectBytes: 16 << 20, MaxCachedObjectBytes: 1 << 16,
		MaintenanceInterval: time.Minute, MaintenanceTimeout: 10 * time.Second, PendingTTL: time.Hour,
		MaintenanceBatchSize: 100, EphemeralSessionCapacity: 1024, SessionRenewInterval: time.Minute, SessionIdleTTL: time.Hour, SessionAbsoluteTTL: 24 * time.Hour,
		ModuleData: core.ModuleDataLimits{MaxEphemeralRecords: 1024, MaxEphemeralBytes: 64 << 20, MaxPayloadBytes: 1 << 20, MaxIndexBytes: 1 << 16,
			MaxBatchBytes: 8 << 20, MaxPageBytes: 4 << 20, MaxSelectors: 16, MaxSelectorValues: 64,
			MaxPageSize: 100, MaxBatchOperations: 64},
	}
	if strings.HasPrefix(opts.Backend, "sqlite-") {
		cfg.Database = core.DatabaseConfig{PrimaryMode: core.LocalPrimary, Type: core.DatabaseTypeSQLite, SQLitePath: f.sqlitePath,
			SQLiteBusyTimeout: 5 * time.Second, MaxConnections: int32(connections)}
	} else if strings.HasPrefix(opts.Backend, "mariadb-") {
		dsn, migration := os.Getenv("CORE_LOAD_DATABASE_URL"), os.Getenv("CORE_LOAD_MIGRATION_URL")
		if opts.Atlas == "" || core.ValidateMariaDBURLs(dsn, migration) != nil {
			return fail(errors.New("MariaDB requires explicit distinct runtime and migration URLs and Atlas"))
		}
		for _, raw := range []string{dsn, migration} {
			u, err := url.Parse(raw)
			if err != nil || (u.Hostname() != "127.0.0.1" && u.Hostname() != "localhost") ||
				u.Path != "/zubrium_core_load_"+opts.RunID {
				return fail(errors.New("MariaDB must be loopback and named for this run"))
			}
		}
		observer, err := mariaObserver(migration)
		if err != nil {
			return fail(err)
		}
		err = checkMariaInventory(ctx, observer, os.Getenv("CORE_LOAD_MARIA_INITIALIZED") == "1")
		_ = observer.Close()
		if err != nil {
			return fail(err)
		}
		if opts.Faults {
			f.proxy, err = newFaultProxy(dsn)
			if err != nil {
				return fail(err)
			}
			dsn, migration = f.proxy.rewrite(dsn), f.proxy.rewrite(migration)
		}
		cfg.Database = core.DatabaseConfig{PrimaryMode: core.StablePrimary, Type: core.DatabaseTypeMariaDB, URL: dsn, MaxConnections: int32(connections),
			ConnectTimeout: 5 * time.Second, MaxLifetime: time.Hour, MaxIdleTime: time.Minute}
		cfg.MigrationDatabaseURL, cfg.AtlasBinary, cfg.MigrationLockTimeout = migration, opts.Atlas, 30*time.Second
	} else {
		dsn, migration := os.Getenv("CORE_LOAD_DATABASE_URL"), os.Getenv("CORE_LOAD_MIGRATION_URL")
		if opts.Atlas == "" || dsn == "" || migration == "" {
			return fail(errors.New("PostgreSQL requires explicit URLs and Atlas"))
		}
		if err := core.ValidateDatabaseURLs(dsn, migration); err != nil {
			return fail(err)
		}
		for _, raw := range []string{dsn, migration} {
			u, err := url.Parse(raw)
			if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || u.Port() == "" ||
				(u.Hostname() != "127.0.0.1" && u.Hostname() != "localhost") ||
				u.Query().Get("sslmode") != "disable" || strings.TrimPrefix(u.Path, "/") != "zubrium_core_load_"+opts.RunID {
				return fail(errors.New("PostgreSQL must be loopback, sslmode=disable and named for this run"))
			}
		}
		conn, err := pgx.Connect(ctx, migration)
		if err != nil {
			return fail(errors.New("cannot inspect disposable PostgreSQL database"))
		}
		var objects int
		err = conn.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM pg_namespace WHERE nspname NOT IN ('pg_catalog','information_schema','public') AND nspname NOT LIKE 'pg_%') +
			(SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public')`).Scan(&objects)
		_ = conn.Close(ctx)
		if err != nil || objects != 0 {
			return fail(errors.New("disposable PostgreSQL database must be fresh"))
		}
		if opts.Faults {
			f.proxy, err = newFaultProxy(dsn)
			if err != nil {
				return fail(err)
			}
			dsn, migration = f.proxy.rewrite(dsn), f.proxy.rewrite(migration)
		}
		cfg.Database = core.DatabaseConfig{PrimaryMode: core.StablePrimary, Type: core.DatabaseTypePostgres, URL: dsn, MaxConnections: int32(connections),
			MinConnections: 1, ConnectTimeout: 5 * time.Second, MaxLifetime: time.Hour, MaxIdleTime: time.Minute, HealthInterval: time.Second}
		cfg.MigrationDatabaseURL, cfg.AtlasBinary, cfg.MigrationLockTimeout = migration, opts.Atlas, 30*time.Second
	}
	f.placement = core.Placement{Strategy: "single", Partitions: 1}
	shards := 1
	if raw := os.Getenv("CORE_LOAD_SQLITE_SHARDS"); raw != "" {
		var err error
		shards, err = strconv.Atoi(raw)
		if err != nil || (shards != 1 && shards != 2 && shards != 4 && shards != 8 && shards != 16 && shards != 32) ||
			!strings.HasPrefix(opts.Backend, "sqlite-") {
			return fail(errors.New("invalid SQLite shard count"))
		}
	}
	if shards > 1 {
		budget := os.Getenv("CORE_LOAD_SQLITE_SHARD_BUDGET")
		if budget != "total" && budget != "per-shard" {
			return fail(errors.New("explicit SQLite shard budget required"))
		}
		poolSize := func(i int) int {
			if budget == "per-shard" {
				return connections
			}
			n := connections / shards
			if i < connections%shards {
				n++
			}
			return n
		}
		if poolSize(shards-1) < slots+pinned {
			return fail(errors.New("each SQLite shard pool must cover resource slots and pinned connections"))
		}
		groups := core.ShardingAccess{Monitoring: "load_monitor", Shards: "load_shards", Balancing: "load_balance",
			Resources: "load_resources", Coordinator: "load_coordinator", Audit: "load_audit"}
		for _, group := range []string{groups.Monitoring, groups.Shards, groups.Balancing, groups.Resources, groups.Coordinator, groups.Audit} {
			cfg.AccessGroups[group] = core.AccessLevelWrite
		}
		cfg.Database.MaxConnections = int32(poolSize(0))
		f.placement = core.Placement{Strategy: "hash", Partitions: 64}
		owners := make([]string, f.placement.Partitions)
		for i := range owners {
			owners[i] = fmt.Sprintf("load-%02d", i%shards)
		}
		cfg.Sharding = &core.ShardingConfig{Access: groups, SystemID: "load-00", MaxJournalChangeBytes: 16 << 20,
			MigrationWorker: core.MigrationWorkerConfig{Concurrency: 1, PageRows: 10, PageBytes: 32 << 20,
				StepsPerTask: 1, LeaseDuration: 6 * time.Second, TaskTimeout: 3 * time.Second, PollInterval: time.Second},
			Assignments: []core.PartitionAssignment{
				{ModuleID: "load.engine", Namespace: "records", Policy: f.placement, InitialOwners: owners, Initialize: true},
				{ModuleID: "load.engine", Namespace: "counters", Policy: f.placement, InitialOwners: owners, Initialize: true},
			}}
		secondRoot := os.Getenv("CORE_LOAD_SQLITE_SHARD_ROOT")
		if secondRoot != "" {
			info, err := os.Lstat(secondRoot)
			if err != nil || !filepath.IsAbs(secondRoot) || !info.IsDir() || info.Mode().Perm()&0077 != 0 ||
				!strings.HasPrefix(filepath.Base(secondRoot), "core-load-shards-"+opts.RunID+"-") {
				return fail(errors.New("invalid run-scoped SQLite shard directory"))
			}
		}
		for i := 1; i < shards; i++ {
			database := cfg.Database
			directory := filepath.Join(root, "database")
			if secondRoot != "" && i%2 == 1 {
				directory = secondRoot
			}
			database.SQLitePath = filepath.Join(directory, fmt.Sprintf("shard-%02d.db", i))
			database.MaxConnections = int32(poolSize(i))
			cfg.Sharding.Shards = append(cfg.Sharding.Shards, core.ShardConfig{ID: fmt.Sprintf("load-%02d", i), Database: database})
		}
	}
	switch {
	case strings.HasSuffix(opts.Backend, "-fs"):
		cfg.ObjectStore = core.ObjectStoreConfig{Type: "fs", Directory: filepath.Join(root, "objects")}
	case strings.HasSuffix(opts.Backend, "-minio"):
		endpoint, bucket := os.Getenv("CORE_LOAD_S3_ENDPOINT"), os.Getenv("CORE_LOAD_S3_BUCKET")
		key, secret := os.Getenv("CORE_LOAD_S3_KEY"), os.Getenv("CORE_LOAD_S3_SECRET")
		u, err := url.Parse(endpoint)
		if err != nil || u.Scheme != "http" || (u.Hostname() != "127.0.0.1" && u.Hostname() != "localhost") ||
			u.Port() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
			bucket != "zubrium-core-load-"+opts.RunID || key == "" || secret == "" {
			return fail(errors.New("MinIO requires an explicit loopback endpoint and run-scoped bucket and credentials"))
		}
		client := s3.New(s3.Options{Region: "us-east-1", BaseEndpoint: aws.String(endpoint), UsePathStyle: true,
			Credentials: aws.NewCredentialsCache(credentials.NewStaticCredentialsProvider(key, secret, ""))})
		list, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), MaxKeys: aws.Int32(1)})
		if err != nil || list == nil || len(list.Contents) != 0 || aws.ToBool(list.IsTruncated) {
			return fail(errors.New("disposable MinIO bucket must be accessible and empty"))
		}
		if opts.Faults {
			f.s3Fault, err = newS3FaultProxy(endpoint)
			if err != nil {
				return fail(err)
			}
			endpoint = f.s3Fault.url()
		}
		cfg.ObjectStore = core.ObjectStoreConfig{Type: "s3", S3: core.S3Config{PrivacyPolicy: "policy-and-acl",
			MultipartPartBytes: 5 << 20, MultipartAbortTimeout: 5 * time.Second, Endpoint: endpoint,
			Region: "us-east-1", Bucket: bucket, AccessKey: key, SecretKey: secret, PathStyle: true, AllowInsecureHTTP: true}}
	case strings.HasSuffix(opts.Backend, "-s3mock"):
		f.mock = s3mock.New()
		endpoint := f.mock.URL()
		if opts.Faults {
			f.s3Fault, err = newS3FaultProxy(endpoint)
			if err != nil {
				return fail(err)
			}
			endpoint = f.s3Fault.url()
		}
		cfg.ObjectStore = core.ObjectStoreConfig{Type: "s3", S3: core.S3Config{PrivacyPolicy: "policy-and-acl", MultipartPartBytes: 5 << 20, MultipartAbortTimeout: 5_000_000_000,
			Endpoint: endpoint, Region: "us-east-1", Bucket: "zubrium-core-load-" + opts.RunID,
			AccessKey: "disposable", SecretKey: "disposable", PathStyle: true, AllowInsecureHTTP: true}}
	default:
		endpoint, region := os.Getenv("CORE_LOAD_S3_ENDPOINT"), os.Getenv("CORE_LOAD_S3_REGION")
		bucket, key, secret := os.Getenv("CORE_LOAD_S3_BUCKET"), os.Getenv("CORE_LOAD_S3_KEY"), os.Getenv("CORE_LOAD_S3_SECRET")
		if endpoint == "" || region == "" || bucket != "zubrium-core-load-"+opts.RunID || key == "" || secret == "" {
			return fail(errors.New("real S3 requires explicit run-scoped bucket and credentials"))
		}
		u, err := url.Parse(endpoint)
		if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return fail(errors.New("real S3 requires an explicit HTTPS endpoint without credentials"))
		}
		client := s3.New(s3.Options{Region: region, BaseEndpoint: aws.String(endpoint), UsePathStyle: true,
			Credentials: aws.NewCredentialsCache(credentials.NewStaticCredentialsProvider(key, secret, ""))})
		list, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), MaxKeys: aws.Int32(1)})
		if err != nil || list == nil || len(list.Contents) != 0 || aws.ToBool(list.IsTruncated) {
			return fail(errors.New("real S3 bucket must be accessible and empty"))
		}
		cfg.ObjectStore = core.ObjectStoreConfig{Type: "s3", S3: core.S3Config{PrivacyPolicy: "policy-and-acl", MultipartPartBytes: 5 << 20, MultipartAbortTimeout: 5_000_000_000, Endpoint: endpoint,
			Region: region, Bucket: bucket, AccessKey: key, SecretKey: secret, PathStyle: true}}
	}
	f.cfg = cfg
	if err := f.start(ctx, true); err != nil {
		return fail(err)
	}
	if cfg.Database.Type == core.DatabaseTypeSQLite {
		u := url.URL{Scheme: "file", Path: f.sqlitePath, RawQuery: "mode=ro"}
		f.observer, err = sql.Open("sqlite", u.String())
	} else if cfg.Database.Type == core.DatabaseTypeMariaDB {
		f.observer, err = mariaObserver(cfg.Database.URL)
	} else {
		f.observer, err = sql.Open("pgx", cfg.Database.URL)
	}
	if err != nil {
		return fail(errors.New("cannot open disposable read-only observer"))
	}
	f.observer.SetMaxOpenConns(1)
	return f, nil
}

func mariaObserver(raw string) (*sql.DB, error) {
	u, err := url.Parse(raw)
	if err != nil || u.User == nil {
		return nil, errors.New("invalid MariaDB observer URL")
	}
	password, _ := u.User.Password()
	cfg := mysql.NewConfig()
	cfg.User, cfg.Passwd, cfg.Net, cfg.Addr, cfg.DBName = u.User.Username(), password, "tcp", u.Host, strings.TrimPrefix(u.Path, "/")
	// SHOW CREATE TABLE must use the same SQL mode as Core's MariaDB adapter
	// when validating its physical schema seal.
	cfg.Params = map[string]string{"time_zone": "'+00:00'", "sql_mode": "'STRICT_ALL_TABLES,NO_BACKSLASH_ESCAPES'"}
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		return nil, err
	}
	return sql.OpenDB(connector), nil
}

func (f *Fixture) start(ctx context.Context, seed bool) error {
	rt, credential, err := core.Start(ctx, f.cfg)
	if err != nil {
		return err
	}
	f.rt = rt
	if seed {
		if credential == "" {
			return errors.New("expected fresh bootstrap credential")
		}
		f.credential = credential
		f.cfg.BootstrapSecret = credential
	}
	f.session, err = rt.IdentityAdmin().Authenticate(ctx, f.credential)
	if err != nil {
		return err
	}
	if seed {
		_, f.deniedCredential, err = rt.IdentityAdmin().CreatePrincipalWithAccess(ctx, f.session, "load-denied", nil, false, map[string]core.AccessLevel{"content": core.AccessLevelNone})
		if err != nil {
			return err
		}
	}
	f.denied, err = rt.IdentityAdmin().Authenticate(ctx, f.deniedCredential)
	if err != nil {
		return err
	}
	for _, name := range []string{"coordinator", "load.engine"} {
		if err := rt.Registry().Register(name); err != nil {
			return err
		}
	}
	f.store, err = rt.Data().RegisterDataModule(core.ModuleDataDescriptor{ModuleID: "load.engine",
		Namespaces: []core.ModuleDataNamespace{{Placement: f.placement, Mode: core.ModuleDataPersistent, Name: "records", ScopeTypes: []string{"global"}},
			{Placement: f.placement, Mode: core.ModuleDataPersistent, Name: "counters",
				ScopeTypes: []string{"global"}, Counter: &core.ModuleDataCounterConfig{Mode: core.ModuleDataCounterStrict, MaxAttempts: 100}}}})
	if err != nil {
		return err
	}
	if err := rt.Coordinator().Start(ctx, core.CoordinatorRuntimeConfig{
		Fingerprint: strings.Repeat("d", 64), InstanceLease: 6 * time.Second, HeartbeatInterval: time.Second,
		RetryBase: time.Second, RetryMaximum: 5 * time.Second, MaxAttempts: 2, MaxWorkflowTasks: 10,
		MaxChildrenPerTask: 2, WorkflowRetention: time.Hour, ShutdownTimeout: 5 * time.Second,
		TaskClasses: []string{"load.engine"}, Admissions: admissioncoord.UniformAdmission([]string{"load.engine"}, admissioncoord.AdmissionPolicy{Freshness: admissioncoord.FreshnessPolicy{Mode: admissioncoord.KeepUntilComplete}, Mode: admissioncoord.AllowQueued, MaxPending: 10000}), CoreAdmission: admissioncoord.AdmissionPolicy{Freshness: admissioncoord.FreshnessPolicy{Mode: admissioncoord.KeepUntilComplete}, Mode: admissioncoord.AllowQueued, MaxPending: 10000},
		Pools: []core.TaskPoolConfig{{ClassID: "load.engine", Enabled: true, Concurrency: 4,
			LeaseDuration: 4 * time.Second, TaskTimeout: 2 * time.Second, PollInterval: 100 * time.Millisecond,
			Executor: core.OperationExecutorFunc(func(context.Context, core.Task) (core.TaskOutcome, error) {
				f.running.Add(1)
				defer f.running.Add(-1)
				f.completed.Add(1)
				return core.TaskOutcome{Result: json.RawMessage(`{"ok":true}`)}, nil
			})}},
	}); err != nil {
		return err
	}
	if err := rt.Coordinator().Activate(ctx); err != nil {
		return err
	}
	f.workflow, err = rt.Coordinator().WorkflowClient("load.engine")
	if err != nil {
		return err
	}
	if seed {
		f.fileID, err = f.createFile(ctx, uuid.NewString())
		if err != nil {
			return err
		}
		if _, err := f.store.Put(ctx, recordKey("seed"), recordValue(), ""); err != nil {
			return err
		}
	}
	go func() {
		for err := range rt.Errors() {
			f.recordError("runtime", err)
		}
	}()
	go func() {
		for err := range rt.Coordinator().Errors() {
			f.fatalEvents.Add(1)
			f.recordError("coordinator", err)
		}
	}()
	return nil
}

func (f *Fixture) recordError(source string, err error) {
	f.failures.Add(1)
	if err == nil {
		return
	}
	message := source + ": " + err.Error()
	secrets := []string{f.credential, f.deniedCredential, f.cfg.Database.URL, f.cfg.MigrationDatabaseURL, f.cfg.ObjectStore.S3.SecretKey, f.cfg.ObjectStore.S3.AccessKey}
	for _, raw := range []string{f.cfg.Database.URL, f.cfg.MigrationDatabaseURL} {
		if u, err := url.Parse(raw); err == nil && u.User != nil {
			if password, ok := u.User.Password(); ok {
				secrets = append(secrets, password)
			}
		}
	}
	for _, secret := range secrets {
		if secret != "" {
			message = strings.ReplaceAll(message, secret, "[redacted]")
		}
	}
	f.errorMu.Lock()
	defer f.errorMu.Unlock()
	if len(f.recentErrors) < 20 {
		f.recentErrors = append(f.recentErrors, message)
	}
}

func recordKey(id string) core.ModuleDataKey {
	return core.ModuleDataKey{Namespace: "records", ScopeType: "global", ScopeID: "global", RecordKey: id}
}
func recordValue() core.ModuleDataValue {
	return core.ModuleDataValue{Payload: json.RawMessage(`{"state":"ready"}`), PayloadVersion: 1, IndexData: json.RawMessage(`{}`)}
}

var content = bytes.Repeat([]byte("core-load-"), 100)
var digest = func() string { sum := sha256.Sum256(content); return hex.EncodeToString(sum[:]) }()

func (f *Fixture) createFile(ctx context.Context, key string) (string, error) {
	return f.rt.Files().CreateFileVerified(ctx, core.FileCritical, f.session, key, []string{"content"}, map[string]string{"source": "load"},
		"application/octet-stream", int64(len(content)), digest, bytes.NewReader(content))
}

// Execute performs a bounded synthetic operation and validates its result.
func (f *Fixture) Execute(ctx context.Context, operation string) error {
	f.mu.RLock()
	defer f.mu.RUnlock()
	switch operation {
	case "identity":
		_, err := f.rt.IdentityAdmin().Authenticate(ctx, f.credential)
		return err
	case "session":
		s, err := f.rt.Sessions().CreateSession(ctx, f.credential, core.SessionPersistent)
		if err != nil {
			return err
		}
		if _, _, err = f.rt.Sessions().AuthenticateSession(ctx, s.Token); err != nil {
			return err
		}
		return f.rt.Sessions().RevokeSession(ctx, s.Token)
	case "authorization":
		principal, err := f.rt.Identity().CurrentPrincipal(ctx, f.session)
		if err != nil {
			return fmt.Errorf("resolve authorization principal: %w", err)
		}
		level, err := f.rt.IdentityAdmin().GroupAccess(ctx, f.session, principal.ID, "content")
		if err == nil && level != core.AccessLevelWrite {
			return errors.New("unexpected group access level")
		}
		return err
	case "authorization-denied":
		body, _, err := f.rt.Files().ReadFile(ctx, f.denied, f.fileID)
		if body != nil {
			_ = body.Close()
		}
		if err == nil || body != nil {
			return errors.New("unauthorized file read was not denied")
		}
		if !errors.Is(err, core.ErrForbidden) {
			return fmt.Errorf("verify file denial: %w", err)
		}
		return nil
	case "file-read", "cache-read":
		body, file, err := f.rt.Files().ReadFile(ctx, f.session, f.fileID)
		if err != nil {
			return err
		}
		data, readErr := io.ReadAll(io.LimitReader(body, int64(len(content)+1)))
		closeErr := body.Close()
		if readErr != nil || closeErr != nil || file.ID != f.fileID || !bytes.Equal(data, content) {
			return errors.New("file read mismatch")
		}
		return nil
	case "file-write":
		key := uuid.NewString()
		id, err := f.createFile(ctx, key)
		if err != nil {
			return err
		}
		replay, err := f.createFile(ctx, key)
		if err != nil {
			return fmt.Errorf("replay file creation: %w", err)
		}
		if replay != id {
			return errors.New("file replay mismatch")
		}
		file, err := f.rt.Files().StatFile(ctx, f.session, id)
		if err != nil {
			return err
		}
		return f.rt.Files().DeleteFile(ctx, f.session, id, file.Revision)
	case "upload":
		id := uuid.NewString()
		if err := f.rt.StagedFiles().PutStagedObject(ctx, f.session, id, []string{"content"}, int64(len(content)), digest, bytes.NewReader(content)); err != nil {
			return err
		}
		body, size, hash, err := f.rt.StagedFiles().ReadStagedObject(ctx, f.session, id)
		if err != nil {
			return err
		}
		data, readErr := io.ReadAll(io.LimitReader(body, int64(len(content)+1)))
		closeErr := body.Close()
		if readErr != nil || closeErr != nil || size != int64(len(content)) || hash != digest || !bytes.Equal(data, content) {
			return errors.New("staged read mismatch")
		}
		return f.rt.StagedFiles().DeleteStagedObject(ctx, f.session, id)
	case "module-read":
		row, err := f.store.Get(ctx, recordKey("seed"))
		if err != nil {
			return err
		}
		var payload struct {
			State string `json:"state"`
		}
		revision, persistent := row.Revision.Persistent()
		if !persistent || revision < 1 || row.PayloadVersion != 1 || json.Unmarshal(row.Payload, &payload) != nil || payload.State != "ready" {
			return errors.New("module read mismatch")
		}
		return nil
	case "module-cas":
		key := recordKey(uuid.NewString())
		row, err := f.store.Put(ctx, key, recordValue(), "")
		if err != nil {
			return err
		}
		row, err = f.store.Put(ctx, key, recordValue(), row.Revision)
		if err != nil {
			return err
		}
		return f.store.Delete(ctx, key, row.Revision)
	case "atomic-counter":
		key := core.ModuleDataKey{Namespace: "counters", ScopeType: "global", ScopeID: "global",
			RecordKey: fmt.Sprintf("counter-%d", f.counterSequence.Add(1)%64)}
		_, err := f.store.AddCounter(ctx, key, 1)
		return err
	case "hot-counter":
		key := core.ModuleDataKey{Namespace: "counters", ScopeType: "global", ScopeID: "global", RecordKey: "hot"}
		_, err := f.store.AddCounter(ctx, key, 1)
		return err
	case "workflow":
		receipt, err := f.workflow.Start(ctx, core.WorkflowStartRequest{OperationID: "load", ContractVersion: 1,
			IdempotencyKey: uuid.NewString(), Payload: json.RawMessage(`{"load":true}`)})
		if err != nil {
			return err
		}
		f.submitted.Add(1)
		status, err := f.workflow.Wait(ctx, receipt.WorkflowID, 10*time.Millisecond)
		if err != nil {
			return err
		}
		if status.State != "succeeded" {
			return fmt.Errorf("workflow %s", status.State)
		}
		return nil
	default:
		return errors.New("unknown operation")
	}
}

// Snapshot collects runtime counters for the load report.
func (f *Fixture) Snapshot() map[string]any {
	f.mu.RLock()
	defer f.mu.RUnlock()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	samples := []metrics.Sample{{Name: "/cpu/classes/user:cpu-seconds"}, {Name: "/cpu/classes/gc/total:cpu-seconds"}}
	wait := []metrics.Sample{{Name: "/sync/mutex/wait/total:seconds"}}
	metrics.Read(wait)
	metrics.Read(samples)
	cpu := map[string]float64{}
	for _, sample := range samples {
		if sample.Value.Kind() == metrics.KindFloat64 {
			cpu[sample.Name] = sample.Value.Float64()
		}
	}
	cache := f.metrics.snapshot()
	var hits, misses float64
	for name, value := range cache {
		if strings.HasPrefix(name, "zubrium_cache_operations_total|") {
			if strings.HasSuffix(name, "|result=HIT") {
				hits += value
			}
			if strings.HasSuffix(name, "|result=MISS") {
				misses += value
			}
		}
	}
	result := map[string]any{"time": time.Now().UTC(), "heap_bytes": mem.HeapAlloc, "sys_bytes": mem.Sys, "admission": f.admission.snapshot(),
		"gc_cycles": mem.NumGC, "gc_pause_ns": mem.PauseTotalNs, "mutex_wait_seconds": wait[0].Value.Float64(),
		"goroutines": runtime.NumGoroutine(), "go_cpu_seconds": cpu, "process_cpu_seconds": processCPU(), "cache": cache,
		"workflow_submitted": f.submitted.Load(), "workflow_completed": f.completed.Load(),
		"workflow_running": f.running.Load(), "runtime_errors": f.failures.Load(), "coordinator_fatal": f.fatalEvents.Load(),
		"db_pool_stats": "unavailable via public API"}
	f.errorMu.Lock()
	result["recent_errors"] = append([]string(nil), f.recentErrors...)
	f.errorMu.Unlock()
	if hits+misses > 0 {
		result["cache_hit_ratio"] = hits / (hits + misses)
	}
	f.databaseMetrics(result)
	return result
}

// The observer reads only the run-owned database. These are server-side
// counts, not statistics from Core's private connection pool.
func (f *Fixture) databaseMetrics(result map[string]any) {
	if f.observer == nil {
		result["database_observer"] = "unavailable"
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	table := "coordination_tasks"
	now, age := "NOW(6)", "TIMESTAMPDIFF(MICROSECOND,available_at,NOW(6))/1000"
	switch f.cfg.Database.Type {
	case core.DatabaseTypeSQLite:
		now, age = "julianday('now')", "(julianday('now')-julianday(available_at))*86400000"
	case core.DatabaseTypePostgres:
		table, now, age = "coordination.tasks", "now()", "EXTRACT(EPOCH FROM (now()-available_at))*1000"
	}
	lease := "lease_until"
	if f.cfg.Database.Type == core.DatabaseTypeSQLite {
		lease = "julianday(lease_until)"
	}
	// Only fixed dialect fragments are used. Negative ages are scheduled retries.
	query := fmt.Sprintf(`SELECT
 COALESCE(SUM(CASE WHEN state='queued' THEN 1 ELSE 0 END),0),
 COALESCE(SUM(CASE WHEN state='running' THEN 1 ELSE 0 END),0),
 COALESCE(SUM(CASE WHEN state='running' AND %s < %s THEN 1 ELSE 0 END),0),
 COALESCE(MAX(CASE WHEN state='queued' THEN %s END),0)
 FROM %s WHERE state IN ('queued','running')`, lease, now, age, table)
	var queued, running, expired int64
	var oldest float64
	if err := f.observer.QueryRowContext(ctx, query).Scan(&queued, &running, &expired, &oldest); err != nil {
		result["database_observer"] = "unavailable"
	} else {
		result["workflow_queue"] = queued
		result["workflow_ready_age_ms"] = max(0, oldest)
		result["active_leases"] = running
		result["expired_leases"] = expired
	}
	if f.cfg.Database.Type == core.DatabaseTypePostgres {
		var connections int
		if err := f.observer.QueryRowContext(ctx, "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND usename=current_user").Scan(&connections); err == nil {
			result["postgres_runtime_connections"] = connections
		}
		// Only aggregate own-role activity; never expose SQL, identifiers,
		// session addresses or individual connection details in load reports.
		var active, lockWait, lwlockWait, ioWait, clientWait, idleTx, oldestTxMS int64
		err := f.observer.QueryRowContext(ctx, `SELECT
 COUNT(*) FILTER (WHERE state='active'),
 COUNT(*) FILTER (WHERE wait_event_type='Lock'),
 COUNT(*) FILTER (WHERE wait_event_type='LWLock'),
 COUNT(*) FILTER (WHERE wait_event_type='IO'),
 COUNT(*) FILTER (WHERE state='active' AND wait_event_type='Client'),
 COUNT(*) FILTER (WHERE state LIKE 'idle in transaction%'),
 COALESCE(MAX(EXTRACT(EPOCH FROM (clock_timestamp()-xact_start))*1000) FILTER (WHERE xact_start IS NOT NULL),0)::bigint
 FROM pg_stat_activity WHERE datname=current_database() AND usename=current_user AND pid<>pg_backend_pid()`).Scan(&active, &lockWait, &lwlockWait, &ioWait, &clientWait, &idleTx, &oldestTxMS)
		if err != nil {
			result["postgres_activity"] = "unavailable"
		} else {
			result["postgres_active"] = active
			result["postgres_wait_lock"] = lockWait
			result["postgres_wait_lwlock"] = lwlockWait
			result["postgres_wait_io"] = ioWait
			result["postgres_active_wait_client"] = clientWait
			result["postgres_idle_in_transaction"] = idleTx
			result["postgres_oldest_transaction_ms"] = oldestTxMS
		}
	}
}

func (f *Fixture) Fault(ctx context.Context, kind string) error {
	if kind == "restart" {
		f.mu.Lock()
		defer f.mu.Unlock()
	} else {
		f.mu.RLock()
		defer f.mu.RUnlock()
	}
	switch kind {
	case "restart":
		if err := f.rt.Close(); err != nil {
			return err
		}
		// A restarted runtime must outlive the fault request.
		return f.start(f.lifetime, false)
	case "sqlite-lock":
		if f.sqlitePath == "" || f.cfg.Database.Type != core.DatabaseTypeSQLite {
			return errors.New("SQLite required")
		}
		db, err := sql.Open("sqlite", f.sqlitePath)
		if err != nil {
			return err
		}
		defer db.Close()
		conn, err := db.Conn(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()
		if _, err = conn.ExecContext(ctx, "PRAGMA busy_timeout=5000"); err != nil {
			return err
		}
		if _, err = conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
			return err
		}
		key := recordKey(uuid.NewString())
		short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		_, blocked := f.store.Put(short, key, recordValue(), "")
		cancel()
		if _, err = conn.ExecContext(ctx, "ROLLBACK"); err != nil {
			return err
		}
		if blocked == nil {
			return errors.New("SQLite write unexpectedly succeeded under lock")
		}
		row, err := f.store.Put(ctx, key, recordValue(), "")
		if err != nil {
			return err
		}
		return f.store.Delete(ctx, key, row.Revision)
	case "s3-outage", "s3-delay":
		if f.s3Fault == nil {
			return errors.New("S3 fault proxy not enabled")
		}
		id := uuid.NewString()
		if kind == "s3-outage" {
			f.s3Fault.blocked.Store(true)
			_, blocked := f.createFile(ctx, id)
			f.s3Fault.blocked.Store(false)
			if blocked == nil {
				return errors.New("S3 write unexpectedly succeeded during outage")
			}
		}
		delayed := f.s3Fault.delayed.Load()
		f.s3Fault.slow.Store(kind == "s3-delay")
		start := time.Now()
		fileID, err := f.createFile(ctx, id)
		f.s3Fault.slow.Store(false)
		if err == nil && kind == "s3-delay" && (time.Since(start) < putDelay || f.s3Fault.delayed.Load() == delayed) {
			return errors.New("S3 write did not exercise delayed PUT")
		}
		if err != nil {
			return err
		}
		replay, err := f.createFile(ctx, id)
		if err != nil {
			return err
		}
		if replay != fileID {
			return errors.New("S3 recovery replay mismatch")
		}
		file, err := f.rt.Files().StatFile(ctx, f.session, fileID)
		if err != nil {
			return err
		}
		return f.rt.Files().DeleteFile(ctx, f.session, fileID, file.Revision)
	case "postgres-outage", "mariadb-outage":
		if f.proxy == nil || (kind == "mariadb-outage") != (f.cfg.Database.Type == core.DatabaseTypeMariaDB) {
			return errors.New("SQL fault proxy not enabled")
		}
		f.proxy.block(true)
		short, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
		_, err := f.store.Get(short, recordKey("seed"))
		cancel()
		f.proxy.block(false)
		if err == nil {
			return errors.New("SQL read unexpectedly succeeded during outage")
		}
		// Closed pooled connections may be returned before the pool redials.
		for attempt := 0; attempt < 6; attempt++ {
			_, err = f.store.Get(ctx, recordKey("seed"))
			if err == nil || attempt == 5 {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After((25 * time.Millisecond) << attempt):
			}
		}
		return err
	default:
		return errors.New("unsupported fault")
	}
}

func (f *Fixture) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	var err error
	if f.observer != nil {
		err = f.observer.Close()
		f.observer = nil
	}
	if f.rt != nil {
		err = errors.Join(err, f.rt.Close())
		f.rt = nil
	}
	if f.proxy != nil {
		f.proxy.close()
	}
	if f.s3Fault != nil {
		f.s3Fault.close()
	}
	if f.mock != nil {
		f.mock.Close()
	}
	if f.root != "" {
		err = errors.Join(err, os.RemoveAll(f.root))
		f.root = ""
	}
	return err
}

func checkMariaInventory(ctx context.Context, observer *sql.DB, initialized bool) error {
	conn, err := observer.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	tables, err := mariadb.MariaSchemaTables(ctx, conn)
	if err != nil {
		return err
	}
	if initialized {
		return mariadb.VerifyMariaSchema(ctx, conn, tables)
	}
	if len(tables) != 0 {
		return errors.New("disposable MariaDB database must be fresh")
	}
	return nil
}
