// Package storage defines the immutable object storage boundary.
package storage

import (
	"context"
	"errors"
	"io"
	"mime"
	"strings"

	"github.com/google/uuid"
)

var (
	ErrInvalid     = errors.New("invalid object storage operation")
	ErrNotFound    = errors.New("object not found")
	ErrConflict    = errors.New("object already exists")
	ErrRange       = errors.New("invalid object range")
	ErrSize        = errors.New("object length mismatch")
	ErrUnavailable = errors.New("object storage unavailable")
)

// Store creates immutable objects. ReadRange takes a zero-based offset and
// a positive length. A range extending past EOF returns the remaining bytes.
type Store interface {
	Put(context.Context, string, io.Reader, int64, string) error
	Read(context.Context, string) (io.ReadCloser, error)
	ReadRange(context.Context, string, int64, int64) (io.ReadCloser, error)
	Delete(context.Context, string) error
	RequirePrivate(context.Context) error
	Close() error
}

func ValidKey(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && id != uuid.Nil && id.String() == value
}

func ValidContentType(value string) bool {
	if value == "" || len(value) > 255 || strings.ContainsAny(value, "\r\n") {
		return false
	}
	mediaType, _, err := mime.ParseMediaType(value)
	return err == nil && strings.Contains(mediaType, "/")
}
