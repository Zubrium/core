package storage

import (
	"context"
	"io"
	"sync"
	"time"

	"github.com/Zubrium/core/v3/domain/access"
	"github.com/Zubrium/core/v3/domain/files"
)

// WithReadPolicies installs a complete, immutable set of class policies.
func (s Service) WithReadPolicies(policies map[files.Class]files.ReadPolicy) (Service, error) {
	if len(policies) != len(files.Classes()) {
		return Service{}, files.ErrInvalid
	}
	copy := make(map[files.Class]files.ReadPolicy, len(policies))
	for _, class := range files.Classes() {
		policy, ok := policies[class]
		if !ok || !policy.Valid() {
			return Service{}, files.ErrInvalid
		}
		copy[class] = policy
	}
	s.readPolicies = copy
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

func (s Service) guarded(ctx context.Context, actor access.Principal, id string, open func(context.Context, Object) (io.ReadCloser, Object, error)) (io.ReadCloser, Object, error) {
	if ctx == nil {
		return nil, Object{}, ErrUnavailable
	}
	// Resolve the authoritative class before opening the stream.
	obj, err := s.Stat(ctx, actor, id)
	if err != nil {
		return nil, Object{}, err
	}
	policy, ok := s.readPolicies[obj.Class]
	if !ok || !policy.Valid() {
		return nil, Object{}, ErrUnavailable
	}
	streamCtx, cancel := context.WithTimeout(ctx, policy.MaxLifetime)
	body, obj, err := open(streamCtx, obj)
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
	return s.guarded(ctx, actor, id, func(ctx context.Context, obj Object) (io.ReadCloser, Object, error) { return s.read(ctx, actor, obj) })
}

func (s Service) ReadRange(ctx context.Context, actor access.Principal, id string, start, end int64) (io.ReadCloser, Object, error) {
	return s.guarded(ctx, actor, id, func(ctx context.Context, obj Object) (io.ReadCloser, Object, error) {
		return s.readRange(ctx, actor, obj, start, end)
	})
}
