package offlineobjects

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"github.com/Zubrium/core/v3/domain/files"
	"os"
	"os/signal"
	"syscall"

	appstorage "github.com/Zubrium/core/v3/application/storage"
	"github.com/Zubrium/core/v3/domain/storage"
	"github.com/Zubrium/core/v3/infrastructure/db/transfer"
)

// RunUpgrade is the explicit v2.0.1 to v3 offline upgrade command.
func RunUpgrade() {
	sourceDB := flag.String("source-db-env", "", "v2 database endpoint JSON environment variable")
	destinationDB := flag.String("destination-db-env", "", "empty v3 database endpoint JSON environment variable")
	sourceStore := flag.String("source-store-env", "", "v2 object store JSON environment variable")
	targetsEnv := flag.String("targets-env", "", "JSON array of v3 replica targets with id, failure_domain and store")
	class := flag.String("file-class", "", "explicit class for all legacy files: critical, rebuildable or ephemeral")
	adoptionEnv := flag.String("workflow-adoption-env", "", "optional JSON environment variable with explicit compatible workflow contracts")
	minimum := flag.Int("min-copies", 0, "required minimum number of independent copies")
	blockBytes := flag.Int("block-bytes", 0, "v3 block size in bytes")
	maxBlocks := flag.Int("max-blocks", 0, "maximum blocks per object")
	mode := flag.String("mode", "", "plan or copy")
	offline := flag.Bool("confirm-offline", false, "confirm writers stopped and destination isolated")
	timeout := flag.Duration("timeout", 0, "operation timeout")
	flag.Parse()
	if !files.Class(*class).Valid() || flag.NArg() != 0 || (*mode != "plan" && *mode != "copy") || !*offline || *timeout <= 0 {
		fail(errors.New("mode, offline confirmation and positive timeout required"))
	}
	blocks := storage.BlockConfig{BlockBytes: *blockBytes, MaxBlocks: *maxBlocks}
	if !blocks.Valid() {
		fail(errors.New("explicit valid block configuration required"))
	}
	var a, b transfer.OfflineEndpoint
	var x endpoint
	var targets []struct {
		ID            string   `json:"id"`
		FailureDomain string   `json:"failure_domain"`
		Store         endpoint `json:"store"`
	}
	for _, item := range []struct {
		name  string
		value any
	}{{*sourceDB, &a}, {*destinationDB, &b}, {*sourceStore, &x}, {*targetsEnv, &targets}} {
		if err := readEnv(item.name, item.value); err != nil {
			fail(err)
		}
	}
	if *minimum < 1 || len(targets) < *minimum || len(targets) > 256 {
		fail(errors.New("explicit valid replica minimum required"))
	}
	ids, domains := map[string]bool{}, map[string]bool{}
	for i, t := range targets {
		if t.ID == "" || t.FailureDomain == "" || ids[t.ID] || domains[t.FailureDomain] || sameStore(x, t.Store) {
			fail(errors.New("distinct replica IDs, failure domains and stores required"))
		}
		ids[t.ID], domains[t.FailureDomain] = true, true
		for _, prior := range targets[:i] {
			if sameStore(prior.Store, t.Store) {
				fail(errors.New("replica stores must differ"))
			}
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	src, closeSrc, err := open(ctx, x, false)
	if err != nil {
		fail(err)
	}
	defer closeSrc()
	stores := make([]storage.Store, 0, len(targets))
	targetIDs := make([]string, 0, len(targets))
	for _, target := range targets {
		dst, closeDst, e := open(ctx, target.Store, *mode == "copy")
		if e != nil {
			fail(e)
		}
		defer closeDst()
		stores = append(stores, dst)
		targetIDs = append(targetIDs, target.ID)
	}
	prepare := func(ctx context.Context, m storage.ObjectMetadata) (storage.BlockManifest, error) {
		var manifest storage.BlockManifest
		for i, dst := range stores {
			candidate, e := appstorage.PrepareLegacyObject(ctx, m, src, dst, blocks, *mode == "plan")
			if e != nil {
				return storage.BlockManifest{}, e
			}
			if i > 0 && (candidate.BlockBytes != manifest.BlockBytes || !bytes.Equal(candidate.SHA256[:], manifest.SHA256[:])) {
				return storage.BlockManifest{}, storage.ErrIntegrity
			}
			manifest = candidate
		}
		return manifest, nil
	}

	var adoption *transfer.LegacyWorkflowAdoption
	if *adoptionEnv != "" {
		adoption = &transfer.LegacyWorkflowAdoption{}
		if err := readEnv(*adoptionEnv, adoption); err != nil {
			fail(err)
		}
	}
	report, err := transfer.UpgradeLegacyDatabase(ctx, a, b, targetIDs, files.Class(*class), prepare, *mode == "plan", *offline, adoption)
	if err != nil {
		fail(err)
	}
	if err = json.NewEncoder(os.Stdout).Encode(report); err != nil {
		fail(fmt.Errorf("write report failed"))
	}
}
