package storage

import (
	"bytes"
	"context"
	"io"
	"math"

	domain "github.com/Zubrium/core/v3/domain/storage"
	stream "github.com/Zubrium/core/v3/infrastructure/storage"
)

// PrepareLegacyObject computes a v3 manifest from the authoritative v2 bytes
// and verifies the destination copy. Planning never writes to either store.
func PrepareLegacyObject(ctx context.Context, m domain.ObjectMetadata, source, destination domain.Store, blocks domain.BlockConfig, dryRun bool) (domain.BlockManifest, error) {
	var empty domain.BlockManifest
	if ctx == nil || source == nil || destination == nil || !blocks.Valid() || !domain.ValidKey(m.Key) || !domain.ValidContentType(m.ContentType) || m.Size < 0 || m.Size == math.MaxInt64 || len(m.SHA256) != 32 {
		return empty, domain.ErrInvalid
	}
	h, err := stream.NewBlockHasher(blocks.BlockBytes, blocks.MaxBlocks)
	if err != nil {
		return empty, err
	}
	body, err := source.Read(ctx, m.Key)
	if err != nil {
		return empty, err
	}
	n, err := io.Copy(h, io.LimitReader(body, m.Size+1))
	closeErr := body.Close()
	if err != nil {
		return empty, err
	}
	if closeErr != nil {
		return empty, closeErr
	}
	manifest, err := h.Finish()
	if err != nil {
		return empty, err
	}
	if n != m.Size || !bytes.Equal(manifest.SHA256[:], m.SHA256) || !manifest.Valid() {
		return empty, domain.ErrIntegrity
	}
	inventory := func(ctx context.Context, visit func(domain.ObjectMetadata) error) error { return visit(m) }
	_, err = CopyOfflineObjects(ctx, inventory, source, destination, dryRun, true)
	if err != nil {
		return empty, err
	}
	if err = ctx.Err(); err != nil {
		return empty, err
	}
	return manifest, nil
}
