//go:build core_test_sources

package bootstrap

import (
	"testing"

	"github.com/Zubrium/core/v3/presentation/lib/config"
)

func TestStaticInventoryFingerprintIncludesPhysicalIdentity(t *testing.T) {
	cfg := config.RuntimeConfig{Database: config.DatabaseConfig{Type: "sqlite", SQLitePath: "system.db"}, Sharding: &config.ShardingConfig{SystemID: "system", Shards: []config.ShardConfig{{ID: "one", Database: config.DatabaseConfig{Type: "sqlite", SQLitePath: "one.db"}}, {ID: "two", Database: config.DatabaseConfig{Type: "sqlite", SQLitePath: "two.db"}}}}}
	m := ShardManager{cfg: cfg}
	first, err := m.StaticInventoryFingerprint()
	if err != nil {
		t.Fatal(err)
	}
	cfg.Sharding.Shards[0], cfg.Sharding.Shards[1] = cfg.Sharding.Shards[1], cfg.Sharding.Shards[0]
	second, err := m.StaticInventoryFingerprint()
	if err != nil || first != second {
		t.Fatalf("order changed fingerprint: %v", err)
	}
	cfg.Sharding.Shards[0].Database.SQLitePath = "different.db"
	third, err := m.StaticInventoryFingerprint()
	if err != nil || first == third {
		t.Fatalf("physical identity change not detected: %v", err)
	}
	m.closed = true
	if _, err = m.StaticInventoryFingerprint(); err == nil {
		t.Fatal("closed manager accepted")
	}
}
