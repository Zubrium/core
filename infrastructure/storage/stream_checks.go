package storage

import (
	"context"
	"errors"
	"io"

	objectdomain "github.com/Zubrium/core/v2/domain/storage"
)

const MaxPutObjectBytes int64 = 5_000_000_000

func ObjectSizeError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return objectdomain.ErrSize
	}
	return err
}

func RequireObjectEOF(ctx context.Context, reader io.Reader) error {
	var extra [1]byte
	n, err := io.ReadFull(reader, extra[:])
	if n != 0 {
		return objectdomain.ErrSize
	}
	if errors.Is(err, io.EOF) {
		return nil
	}
	return ObjectSizeError(ctx, err)
}
