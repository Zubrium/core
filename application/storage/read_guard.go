package storage

import (
	"context"
	"io"
	"sync"
	"time"

	"github.com/Zubrium/core/v3/domain/access"
	"github.com/Zubrium/core/v3/domain/files"
)

// WithReadPolicy installs a bounded policy for active streams. A missing or
// invalid policy is rejected at composition time.
func (s Service) WithReadPolicy(policy files.ReadPolicy) (Service, error) {
	if !policy.Valid() {
		return Service{}, files.ErrInvalid
	}
	s.readPolicy = &policy
	return s, nil
}

type guardedRead struct {
	io.ReadCloser
	ctx      context.Context
	cancel   context.CancelFunc
	once     sync.Once
	closeErr error
}

func (r *guardedRead) closeBody() error {
	r.once.Do(func() { r.closeErr = r.ReadCloser.Close() })
	return r.closeErr
}
func (r *guardedRead) Close() error {
	r.cancel()
	return r.closeBody()
}
func (r *guardedRead) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := r.ReadCloser.Read(p)
	if cancelled := r.ctx.Err(); cancelled != nil {
		return 0, cancelled
	}
	return n, err
}

func (s Service) guarded(ctx context.Context, actor access.Principal, id string, open func(context.Context) (io.ReadCloser, Object, error)) (io.ReadCloser, Object, error) {
	if s.readPolicy == nil {
		return open(ctx)
	}
	if ctx == nil {
		return nil, Object{}, ErrUnavailable
	}
	policy := *s.readPolicy
	streamCtx, cancel := context.WithTimeout(ctx, policy.MaxLifetime)
	body, obj, err := open(streamCtx)
	if err != nil {
		cancel()
		return nil, Object{}, err
	}
	if err = streamCtx.Err(); err != nil {
		cancel()
		_ = body.Close()
		return nil, Object{}, err
	}
	reader := &guardedRead{ReadCloser: body, ctx: streamCtx, cancel: cancel}
	// Closing the underlying stream also interrupts blocked reads when the
	// lifetime ends or the client cancels the request.
	context.AfterFunc(streamCtx, func() { _ = reader.closeBody() })
	if policy.Mode == files.RevokeActive {
		go func() {
			ticker := time.NewTicker(policy.RecheckInterval)
			defer ticker.Stop()
			for {
				select {
				case <-streamCtx.Done():
					return
				case <-ticker.C:
					check, stop := context.WithTimeout(streamCtx, policy.CheckTimeout)
					_, err := s.Stat(check, actor, id)
					stop()
					if err != nil {
						cancel()
						return
					}
				}
			}
		}()
	}
	return reader, obj, nil
}

func (s Service) Read(ctx context.Context, actor access.Principal, id string) (io.ReadCloser, Object, error) {
	return s.guarded(ctx, actor, id, func(ctx context.Context) (io.ReadCloser, Object, error) { return s.read(ctx, actor, id) })
}

func (s Service) ReadRange(ctx context.Context, actor access.Principal, id string, start, end int64) (io.ReadCloser, Object, error) {
	return s.guarded(ctx, actor, id, func(ctx context.Context) (io.ReadCloser, Object, error) {
		return s.readRange(ctx, actor, id, start, end)
	})
}
