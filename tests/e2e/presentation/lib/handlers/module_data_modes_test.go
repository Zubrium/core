//go:build core_test_sources

package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	hostconfig "github.com/Zubrium/core/v3/presentation/lib/config"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestModuleDataModesSQLite(t *testing.T) {
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	objects := filepath.Join(root, "objects")
	if err := os.Mkdir(objects, 0700); err != nil {
		t.Fatal(err)
	}
	cfg := localStorageRuntimeConfig(filepath.Join(root, "core.db"), hostconfig.ObjectStoreConfig{Type: "fs", Directory: objects})
	exerciseModuleDataModes(t, cfg)
}

func TestModuleDataModesPostgres(t *testing.T) {
	dsn, migration := os.Getenv("TEST_MODULE_DATA_MODES_DATABASE_URL"), os.Getenv("TEST_MODULE_DATA_MODES_MIGRATION_DATABASE_URL")
	if dsn == "" && migration == "" {
		t.Skip("dedicated disposable PostgreSQL pair not configured")
	}
	if err := hostconfig.ValidateDatabaseURLs(dsn, migration); err != nil {
		t.Fatal(err)
	}
	parsed, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(parsed.ConnConfig.Database, "zubrium_core_qa_module_modes_") {
		t.Fatal("refusing non-disposable database")
	}
	ctx := context.Background()
	pool, err := pgxpool.NewWithConfig(ctx, parsed)
	if err != nil {
		t.Fatal(err)
	}
	var others int
	var initialized bool
	err = pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid()), EXISTS(SELECT 1 FROM pg_namespace WHERE nspname IN ('access','data','coordination'))`).Scan(&others, &initialized)
	pool.Close()
	if err != nil || others != 0 || initialized {
		t.Fatalf("database must be empty and unused: %d %v %v", others, initialized, err)
	}
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	objects := filepath.Join(root, "objects")
	if err := os.Mkdir(objects, 0700); err != nil {
		t.Fatal(err)
	}
	cfg := newCoreV2TestConfig(t, dsn, migration, "", "", "", "")
	cfg.ObjectStore = hostconfig.ObjectStoreConfig{Type: "fs", Directory: objects}
	exerciseModuleDataModes(t, cfg)
}

func exerciseModuleDataModes(t *testing.T, cfg hostconfig.RuntimeConfig) {
	t.Helper()
	cfg.ModuleData.MaxPageBytes = 8 << 20
	ctx := context.Background()
	rt, secret, err := startTestRuntime(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if rt != nil {
			_ = rt.Close()
		}
	}()
	descriptor := ModuleDataDescriptor{ModuleID: "engine.mode-test", Namespaces: []ModuleDataNamespace{
		{Name: "durable", Placement: Placement{Strategy: "single", Partitions: 1}, Mode: ModuleDataPersistent, ScopeTypes: []string{"global"}, Fields: map[string]SelectorField{"state": {Type: SelectorString}, "tags": {Type: SelectorStringArray, MaxValues: 4}}},
		{Name: "temporary", Placement: Placement{Strategy: "single", Partitions: 1}, Mode: ModuleDataEphemeral, ScopeTypes: []string{"global"}, Fields: map[string]SelectorField{"state": {Type: SelectorString}, "tags": {Type: SelectorStringArray, MaxValues: 4}}},
	}}
	register := func(r *Runtime) *ModuleDataStore {
		if err := r.Registry().Register(descriptor.ModuleID); err != nil {
			t.Fatal(err)
		}
		s, err := r.registerDataModule(descriptor)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	store := register(rt)
	otherDescriptor := ModuleDataDescriptor{ModuleID: "engine.other", Namespaces: descriptor.Namespaces}
	if err := rt.Registry().Register(otherDescriptor.ModuleID); err != nil {
		t.Fatal(err)
	}
	other, err := rt.registerDataModule(otherDescriptor)
	if err != nil {
		t.Fatal(err)
	}
	for _, ns := range []string{"durable", "temporary"} {
		t.Run(ns, func(t *testing.T) {
			key := func(k string) ModuleDataKey {
				return ModuleDataKey{Namespace: ns, ScopeType: "global", ScopeID: "all", RecordKey: k}
			}
			val := func(state string, ttl time.Duration) ModuleDataValue {
				return ModuleDataValue{Payload: json.RawMessage(`{"value":1}`), PayloadVersion: 1, IndexData: json.RawMessage(`{"state":"` + state + `","tags":["x","y"]}`), TTL: ttl}
			}
			value := val("ready", time.Minute)
			first, err := store.Put(ctx, key("a"), value, "")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := other.Get(ctx, key("a")); !errors.Is(err, ErrModuleDataNotFound) {
				t.Fatalf("cross-owner read %v", err)
			}
			otherScope := key("a")
			otherScope.ScopeID = "another"
			if _, err := store.Get(ctx, otherScope); !errors.Is(err, ErrModuleDataNotFound) {
				t.Fatalf("cross-scope read %v", err)
			}
			if err := store.Delete(ctx, key("absent"), first.Revision); !errors.Is(err, ErrModuleDataNotFound) {
				t.Fatalf("missing delete %v", err)
			}
			for _, name := range []string{"é", "Z", "a", "Ä"} {
				k := key(name)
				k.ScopeID = "ordering"
				if _, err := store.Put(ctx, k, val("ready", time.Minute), ""); err != nil {
					t.Fatal(err)
				}
			}
			ordered, _, cursor, err := store.List(ctx, ns, "global", "ordering", "", nil, 2)
			if err != nil || len(ordered) != 2 || ordered[0].RecordKey != "Z" || ordered[1].RecordKey != "a" || cursor != "a" {
				t.Fatalf("bytewise first page %v %q %v", ordered, cursor, err)
			}
			ordered, _, _, err = store.List(ctx, ns, "global", "ordering", cursor, nil, 2)
			if err != nil || len(ordered) != 2 || ordered[0].RecordKey != "Ä" || ordered[1].RecordKey != "é" {
				t.Fatalf("bytewise second page %v %v", ordered, err)
			}
			value.Payload[0] = '!'
			first.Payload[0] = '!'
			got, err := store.Get(ctx, key("a"))
			var decoded map[string]int
			decodeErr := json.Unmarshal(got.Payload, &decoded)
			if err != nil || decodeErr != nil || decoded["value"] != 1 {
				t.Fatalf("aliased payload %s %v", got.Payload, err)
			}
			if _, err = store.Put(ctx, key("a"), val("ready", time.Minute), ""); !errors.Is(err, ErrModuleDataConflict) {
				t.Fatalf("duplicate create %v", err)
			}
			changed := val("ready", time.Minute)
			updated, err := store.Put(ctx, key("a"), changed, got.Revision)
			if err != nil || updated.Revision == got.Revision {
				t.Fatalf("update %v", err)
			}
			if err = store.Delete(ctx, key("a"), got.Revision); !errors.Is(err, ErrModuleDataConflict) {
				t.Fatalf("stale delete %v", err)
			}
			if err = store.Delete(ctx, key("a"), updated.Revision); err != nil {
				t.Fatal(err)
			}
			recreated, err := store.Put(ctx, key("a"), val("ready", time.Minute), "")
			if err != nil || recreated.Revision == got.Revision {
				t.Fatalf("ABA %v", err)
			}
			if _, err = store.Put(ctx, key("a"), val("ready", time.Minute), got.Revision); !errors.Is(err, ErrModuleDataConflict) {
				t.Fatalf("old revision %v", err)
			}
			for _, k := range []string{"b", "c", "d"} {
				if _, err = store.Put(ctx, key(k), val("ready", time.Minute), ""); err != nil {
					t.Fatal(err)
				}
			}
			selectors := []ModuleDataSelector{{Field: "state", Operator: SelectorEqual, Values: []any{"ready"}}, {Field: "tags", Operator: SelectorContains, Values: []any{"x"}}}
			keys, _, next, err := store.List(ctx, ns, "global", "all", "", selectors, 2)
			if err != nil || len(keys) != 2 || keys[0].RecordKey != "a" || next != "b" {
				t.Fatalf("first page %v %q %v", keys, next, err)
			}
			keys, _, next, err = store.List(ctx, ns, "global", "all", next, selectors, 2)
			if err != nil || len(keys) != 2 || keys[0].RecordKey != "c" || next != "" {
				t.Fatalf("second page %v %q %v", keys, next, err)
			}
			invalid := val("changed", time.Minute)
			err = store.Batch(ctx, []ModuleDataMutation{{Key: key("a"), ExpectedRevision: recreated.Revision, Value: &invalid}, {Key: key("missing"), ExpectedRevision: got.Revision, Value: &invalid}})
			if !errors.Is(err, ErrModuleDataConflict) {
				t.Fatalf("batch conflict %v", err)
			}
			current, err := store.Get(ctx, key("a"))
			if err != nil || current.Revision != recreated.Revision {
				t.Fatalf("partial batch %v", err)
			}
			var wins atomic.Int32
			var wg sync.WaitGroup
			for i := 0; i < 16; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					_, err := store.Put(ctx, key("a"), val("ready", time.Minute), recreated.Revision)
					if err == nil {
						wins.Add(1)
					} else if !errors.Is(err, ErrModuleDataConflict) {
						t.Errorf("concurrent CAS: %v", err)
					}
				}()
			}
			wg.Wait()
			if wins.Load() != 1 {
				t.Fatalf("CAS winners %d", wins.Load())
			}
			short, err := store.Put(ctx, key("expires"), val("old", 30*time.Millisecond), "")
			if err != nil {
				t.Fatal(err)
			}
			time.Sleep(80 * time.Millisecond)
			if _, err = store.Get(ctx, key("expires")); !errors.Is(err, ErrModuleDataNotFound) {
				t.Fatalf("expired visible %v", err)
			}
			if _, err = store.GetExpired(ctx, key("expires")); err != nil && !(ns == "temporary" && errors.Is(err, ErrModuleDataNotFound)) {
				t.Fatalf("expired lookup: %v", err)
			}
			if _, err = store.Put(ctx, key("expires"), val("new", time.Minute), short.Revision); !errors.Is(err, ErrModuleDataConflict) {
				t.Fatalf("expired update %v", err)
			}
			again, err := store.Put(ctx, key("expires"), val("new", time.Minute), "")
			if err != nil || again.Revision == short.Revision {
				t.Fatalf("expired recreate %v", err)
			}
			if ns == "temporary" {
				for _, ttl := range []time.Duration{0, -1} {
					if _, err = store.Put(ctx, key("bad-ttl"), val("x", ttl), ""); !errors.Is(err, ErrModuleDataInvalid) {
						t.Fatalf("TTL %v: %v", ttl, err)
					}
				}
			}
		})
	}
	// No ephemeral rows may reach SQL, including across module scopes.
	var rows int
	if err := rt.database.QueryRow(ctx, `SELECT count(*) FROM data.records WHERE engine_id=$1 AND namespace=$2`, descriptor.ModuleID, "temporary").Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("ephemeral SQL rows %d %v", rows, err)
	}
	tempKey := ModuleDataKey{Namespace: "temporary", ScopeType: "global", ScopeID: "all", RecordKey: "a"}
	old, err := store.Get(ctx, tempKey)
	if err != nil {
		t.Fatal(err)
	}
	if err = rt.Close(); err != nil {
		t.Fatal(err)
	}
	rt = nil
	cfg.BootstrapSecret = secret
	rt, _, err = startTestRuntime(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	store = register(rt)
	if _, err = store.Get(ctx, tempKey); !errors.Is(err, ErrModuleDataNotFound) {
		t.Fatalf("ephemeral survived restart %v", err)
	}
	value := ModuleDataValue{Payload: json.RawMessage(`{}`), PayloadVersion: 1, IndexData: json.RawMessage(`{}`), TTL: time.Minute}
	fresh, err := store.Put(ctx, tempKey, value, "")
	if err != nil {
		t.Fatal(err)
	}
	if fresh.Revision == old.Revision {
		t.Fatal("generation reused after restart")
	}
	if _, err = store.Put(ctx, tempKey, value, old.Revision); !errors.Is(err, ErrModuleDataConflict) {
		t.Fatalf("old generation accepted %v", err)
	}
	tempKey.Namespace = "durable"
	tempKey.RecordKey = "a"
	if _, err = store.Get(ctx, tempKey); err != nil {
		t.Fatalf("persistent lost on restart %v", err)
	}
}
