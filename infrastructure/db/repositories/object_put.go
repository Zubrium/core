package repositories

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"math"

	objectstorage "github.com/Zubrium/core/v2/domain/storage"
)

type byteCounter int64

func (n *byteCounter) Write(p []byte) (int, error) {
	*n += byteCounter(len(p))
	return len(p), nil
}

// putObject hashes the consumed input. A failed response can follow a
// successful write, so confirm the stored bytes before reporting failure.
// absent is true only when the backend confirmed that no object exists.
func putObject(ctx context.Context, store ObjectWriter, key string, body io.Reader, size int64, contentType string) (absent bool, err error) {
	if size < 0 || size == math.MaxInt64 {
		return false, objectstorage.ErrInvalid
	}
	digest := sha256.New()
	var count byteCounter
	err = store.Put(ctx, key, io.TeeReader(body, io.MultiWriter(digest, &count)), size, contentType)
	if err == nil {
		return false, nil
	}
	if errors.Is(err, objectstorage.ErrConflict) {
		return false, err
	}
	if ctx.Err() != nil {
		return false, err
	}
	stored, readErr := store.Read(ctx, key)
	if errors.Is(readErr, objectstorage.ErrNotFound) {
		return true, err
	}
	if readErr != nil {
		return false, err
	}
	defer stored.Close()
	if int64(count) != size {
		return false, err
	}
	storedDigest := sha256.New()
	n, readErr := io.Copy(storedDigest, io.LimitReader(stored, size+1))
	if readErr == nil && n == size && bytes.Equal(storedDigest.Sum(nil), digest.Sum(nil)) {
		return false, nil
	}
	return false, err
}
