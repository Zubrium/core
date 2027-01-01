package bootstrap

import (
	"fmt"

	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/storage/fs"
	"github.com/Zubrium/core/v3/presentation/lib/config"
)

// checkReplicaDevices rejects configurations whose required acknowledgements
// cannot come from distinct locally observable filesystems. Remote stores
// remain subject to the independent placement verifier.
func checkReplicaDevices(cfg config.RuntimeConfig) error {
	if cfg.ResilienceProfile == topology.Standalone || cfg.FileReplication == nil {
		return nil
	}
	return checkReplicaFilesystems(cfg.FileReplication, fs.FilesystemDevice)
}

func checkReplicaFilesystems(replication *config.FileReplicationConfig, device func(string) (uint64, error)) error {
	if replication == nil || device == nil {
		return topology.ErrPlacementProof
	}
	maxCopies := 0
	for _, p := range replication.Policies {
		if p.Minimum < 1 || p.Copies < p.Minimum || p.Copies > len(replication.Targets) {
			return topology.ErrPlacementProof
		}
		if p.Copies > maxCopies {
			maxCopies = p.Copies
		}
	}
	if maxCopies == 0 {
		return topology.ErrPlacementProof
	}
	if replication.Sharding != nil {
		maxCopies = len(replication.Targets)
	}
	devices := make(map[uint64]bool)
	// ReplicaWriter writes only the first Copies targets.
	for _, target := range replication.Targets[:maxCopies] {
		if target.Store.Type != string(TypeFS) {
			continue
		}
		id, err := device(target.Store.Directory)
		if err != nil {
			return fmt.Errorf("inspect local replica %s: %w", target.ID, topology.ErrPlacementProof)
		}
		// Any subset may acknowledge a write when other targets fail.
		// Duplicate local devices must never count as separate copies.
		if devices[id] {
			return topology.ErrPlacementProof
		}
		devices[id] = true
	}
	return nil
}
