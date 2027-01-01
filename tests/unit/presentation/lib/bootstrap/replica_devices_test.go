//go:build core_test_sources

package bootstrap

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/presentation/lib/config"
)

func TestReplicaDeviceCapacity(t *testing.T) {
	target := func(kind, path string) config.FileReplicaTarget {
		return config.FileReplicaTarget{ID: path, Store: config.ObjectStoreConfig{Type: kind, Directory: path}}
	}
	cfg := &config.FileReplicationConfig{Policies: classPolicies(2, 2),
		Targets: []config.FileReplicaTarget{target("fs", "a"), target("fs", "b"), target("s3", "c")}}
	devices := map[string]uint64{"a": 1, "b": 1}
	inspect := func(path string) (uint64, error) {
		id, ok := devices[path]
		if !ok {
			return 0, errors.New("unavailable")
		}
		return id, nil
	}
	if err := checkReplicaFilesystems(cfg, inspect); !errors.Is(err, topology.ErrPlacementProof) {
		t.Fatalf("same filesystem accepted: %v", err)
	}
	devices["b"] = 2
	if err := checkReplicaFilesystems(cfg, inspect); err != nil {
		t.Fatal(err)
	}
	delete(devices, "b")
	if err := checkReplicaFilesystems(cfg, inspect); !errors.Is(err, topology.ErrPlacementProof) {
		t.Fatalf("unavailable device accepted: %v", err)
	}
	cfg.Targets[1] = target("s3", "b")
	if err := checkReplicaFilesystems(cfg, inspect); err != nil {
		t.Fatalf("remote target should remain subject to authority: %v", err)
	}
	cfg.Policies = classPolicies(1, 2)
	if err := checkReplicaFilesystems(cfg, inspect); !errors.Is(err, topology.ErrPlacementProof) {
		t.Fatalf("invalid policy accepted: %v", err)
	}
}

func TestReplicaDeviceCheckRejectsRealSameFilesystem(t *testing.T) {
	root := t.TempDir()
	a, b := filepath.Join(root, "a"), filepath.Join(root, "b")
	for _, dir := range []string{a, b} {
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	cfg := config.RuntimeConfig{ResilienceProfile: topology.MultiDisk, FileReplication: &config.FileReplicationConfig{
		Policies: classPolicies(2, 2), Targets: []config.FileReplicaTarget{
			{ID: "a", Store: config.ObjectStoreConfig{Type: "fs", Directory: a}},
			{ID: "b", Store: config.ObjectStoreConfig{Type: "fs", Directory: b}},
		}}}
	if err := checkReplicaDevices(cfg); !errors.Is(err, topology.ErrPlacementProof) {
		t.Fatalf("same filesystem accepted: %v", err)
	}
	cfg.ResilienceProfile = topology.Standalone
	if err := checkReplicaDevices(cfg); err != nil {
		t.Fatalf("standalone rejected: %v", err)
	}
}

func TestReplicaDeviceQuorumAfterThirdTargetLoss(t *testing.T) {
	cfg := &config.FileReplicationConfig{Policies: classPolicies(3, 2), Targets: []config.FileReplicaTarget{
		{ID: "first", Store: config.ObjectStoreConfig{Type: "fs", Directory: "a"}},
		{ID: "second", Store: config.ObjectStoreConfig{Type: "fs", Directory: "b"}},
		{ID: "third", Store: config.ObjectStoreConfig{Type: "fs", Directory: "c"}},
	}}
	device := func(p string) (uint64, error) {
		if p == "c" {
			return 2, nil
		}
		return 1, nil
	}
	for _, kind := range []string{"fs", "s3"} {
		cfg.Targets[2].Store.Type = kind
		if err := checkReplicaFilesystems(cfg, device); !errors.Is(err, topology.ErrPlacementProof) {
			t.Fatalf("two acknowledgements on the same filesystem allowed when %s is lost", kind)
		}
	}
	cfg.Targets[1], cfg.Targets[2] = cfg.Targets[2], cfg.Targets[1]
	cfg.Policies = classPolicies(2, 2)
	if err := checkReplicaFilesystems(cfg, device); err != nil {
		t.Fatalf("unselected historical target: %v", err)
	}
}

func classPolicies(copies, minimum int) map[config.FileClass]config.FileReplicaPolicy {
	p := config.FileReplicaPolicy{Copies: copies, Minimum: minimum}
	return map[config.FileClass]config.FileReplicaPolicy{config.FileCritical: p, config.FileRebuildable: p, config.FileEphemeral: p}
}
