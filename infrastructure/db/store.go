// Package db defines Core's infrastructure-only relational store port.
// It is not exposed to engines, workers, or Presentation modules.
package db

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"syscall"
)

var ErrNoRows = sql.ErrNoRows

var ErrUniqueViolation = errors.New("relational unique constraint violation")

// ErrBusy marks a transient database writer conflict.
var ErrBusy = errors.New("relational storage is busy")

// ErrDisconnected signals uncertain transaction outcome, unlike ErrBusy.
var ErrDisconnected = errors.New("SQL connection interrupted")

func IsDisconnect(err error) bool {
	return errors.Is(err, ErrDisconnected) || errors.Is(err, driver.ErrBadConn) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.EPIPE)
}

type Row interface{ Scan(...any) error }

type Rows interface {
	Next() bool
	Scan(...any) error
	Err() error
	Close() error
}

type CommandTag interface{ RowsAffected() int64 }

type Tx interface {
	Exec(context.Context, string, ...any) (CommandTag, error)
	QueryRow(context.Context, string, ...any) Row
	Query(context.Context, string, ...any) (Rows, error)
	SupportsModuleDataReturning() bool
	NextModuleDataRevision(context.Context) (int64, error)
	EnsureModuleDataRevision(context.Context, int64) error
	Commit(context.Context) error
	Rollback(context.Context) error
}

type Conn interface {
	Exec(context.Context, string, ...any) (CommandTag, error)
	QueryRow(context.Context, string, ...any) Row
	Query(context.Context, string, ...any) (Rows, error)
	Begin(context.Context) (Tx, error)
	Release()
	Discard()
}

type Pool interface {
	Exec(context.Context, string, ...any) (CommandTag, error)
	QueryRow(context.Context, string, ...any) Row
	Query(context.Context, string, ...any) (Rows, error)
	Begin(context.Context) (Tx, error)
	Acquire(context.Context) (Conn, error)
	Close() error
}

// WriteAdmission optionally queues a write before ordinary SQL admission.
// The returned context is used only for the corresponding operation. The
// caller releases the reservation after that operation or transaction ends.
type WriteAdmission interface {
	PrepareWrite(context.Context, string, ...any) (context.Context, func(), error)
}

func prepareWrite(ctx context.Context, target any, query string, args ...any) (context.Context, func(), error) {
	if admission, ok := target.(WriteAdmission); ok {
		return admission.PrepareWrite(ctx, query, args...)
	}
	return ctx, func() {}, nil
}
