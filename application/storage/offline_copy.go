package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"math"

	objectdomain "github.com/Zubrium/core/v2/domain/storage"
)

type ObjectInventory func(context.Context, func(objectdomain.ObjectMetadata) error) error

type ObjectCopyReport struct {
	DryRun         bool  `json:"dry_run"`
	Verified       int64 `json:"verified"`
	Copied         int64 `json:"copied"`
	AlreadyPresent int64 `json:"already_present"`
	Bytes          int64 `json:"bytes"`
}

// CopyOfflineObjects verifies the source before writing and reconciles
// uncertain writes by reading the destination. It never deletes either store.
func CopyOfflineObjects(ctx context.Context, inventory ObjectInventory, source, destination objectdomain.Store, dryRun, offlineConfirmed bool) (ObjectCopyReport, error) {
	report := ObjectCopyReport{DryRun: dryRun}
	if ctx == nil || inventory == nil || source == nil || destination == nil || !offlineConfirmed {
		return report, errors.New("explicit offline confirmation and both stores are required")
	}
	err := inventory(ctx, func(m objectdomain.ObjectMetadata) error {
		if !objectdomain.ValidKey(m.Key) || !objectdomain.ValidContentType(m.ContentType) || m.Size < 0 || m.Size == math.MaxInt64 || len(m.SHA256) != sha256.Size {
			return errors.New("invalid authoritative object metadata")
		}
		if err := verifyOfflineObject(ctx, source, m); err != nil {
			return err
		}
		report.Verified++
		report.Bytes += m.Size
		if err := verifyOfflineObject(ctx, destination, m); err == nil {
			report.AlreadyPresent++
			return nil
		} else if !errors.Is(err, objectdomain.ErrNotFound) {
			return errors.New("destination object differs or cannot be verified")
		}
		if dryRun {
			return nil
		}
		body, err := source.Read(ctx, m.Key)
		if err != nil {
			return err
		}
		putErr := destination.Put(ctx, m.Key, body, m.Size, m.ContentType)
		closeErr := body.Close()
		// A lost acknowledgement may still have created the exact object.
		if err := verifyOfflineObject(ctx, destination, m); err != nil {
			return errors.New("destination write could not be verified")
		}
		if closeErr != nil {
			return errors.New("close source object failed")
		}
		if errors.Is(putErr, objectdomain.ErrConflict) {
			report.AlreadyPresent++
			return nil
		}
		report.Copied++
		return nil
	})
	return report, err
}

func verifyOfflineObject(ctx context.Context, store objectdomain.Store, m objectdomain.ObjectMetadata) error {
	body, err := store.Read(ctx, m.Key)
	if err != nil {
		return err
	}
	defer body.Close()
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(body, m.Size+1))
	if err != nil {
		return err
	}
	if n != m.Size || !bytes.Equal(h.Sum(nil), m.SHA256) {
		return errors.New("object checksum or size mismatch")
	}
	return nil
}
