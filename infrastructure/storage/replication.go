package storage

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"

	domain "github.com/Zubrium/core/v3/domain/storage"
)

// ReplicaTarget identifies a physical destination. FailureDomain must describe
// the failure boundary required by the operator's placement policy.
type ReplicaTarget struct {
	ID            string
	FailureDomain string
	Store         domain.Store
}

// ReplicaPolicy never reduces the acknowledgement threshold during an outage.
type ReplicaPolicy struct {
	Copies  int
	Minimum int
}

type ReplicaWriter struct {
	targets []ReplicaTarget
	policy  ReplicaPolicy
}

func NewReplicaWriter(targets []ReplicaTarget, policy ReplicaPolicy) (*ReplicaWriter, error) {
	if policy.Minimum < 1 || policy.Copies < policy.Minimum || policy.Copies > len(targets) || len(targets) > 256 {
		return nil, domain.ErrInvalid
	}
	ids, domains := map[string]bool{}, map[string]bool{}
	for _, t := range targets {
		if t.ID == "" || t.FailureDomain == "" || t.Store == nil || ids[t.ID] || domains[t.FailureDomain] {
			return nil, domain.ErrInvalid
		}
		ids[t.ID], domains[t.FailureDomain] = true, true
	}
	return &ReplicaWriter{targets: append([]ReplicaTarget(nil), targets...), policy: policy}, nil
}

// Write streams to the configured independent targets with bounded buffers.
// Every acknowledgement is verified by reading the immutable object back.
// A failed or lost Put acknowledgement is reconciled by the same verification.
// The caller must durably record returned target IDs before publishing metadata.
// On failure, partial copies are left for the caller's recovery/cleanup protocol.
func (w *ReplicaWriter) Write(ctx context.Context, key string, body io.Reader, size int64, contentType string) ([]string, error) {
	if w == nil || ctx == nil || !domain.ValidKey(key) || body == nil || size < 0 || size > MaxPutObjectBytes || !domain.ValidContentType(contentType) {
		return nil, domain.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	type pipe struct {
		r      *io.PipeReader
		w      *io.PipeWriter
		done   chan error
		target ReplicaTarget
		failed bool
	}
	pipes := make([]pipe, 0, w.policy.Copies)
	for _, target := range w.targets[:w.policy.Copies] {
		r, p := io.Pipe()
		item := pipe{r: r, w: p, done: make(chan error, 1), target: target}
		pipes = append(pipes, item)
		go func(t ReplicaTarget, r *io.PipeReader, done chan<- error) {
			err := t.Store.Put(ctx, key, r, size, contentType)
			_ = r.CloseWithError(err)
			done <- err
		}(target, r, item.done)
	}
	stop := context.AfterFunc(ctx, func() {
		for _, p := range pipes {
			_ = p.w.CloseWithError(ctx.Err())
		}
	})
	defer stop()
	digest := sha256.New()
	source := ContextReader{Context: ctx, Reader: body}
	buf := make([]byte, 64<<10)
	var total int64
	var readErr error
	for total < size {
		n, err := io.ReadFull(source, buf[:min(int64(len(buf)), size-total)])
		if n > 0 {
			_, _ = digest.Write(buf[:n])
			total += int64(n)
			for i := range pipes {
				if !pipes[i].failed {
					if _, e := pipes[i].w.Write(buf[:n]); e != nil {
						pipes[i].failed = true
					}
				}
			}
		}
		if err != nil {
			readErr = ObjectSizeError(ctx, err)
			break
		}
	}
	if readErr == nil {
		readErr = RequireObjectEOF(ctx, source)
	}
	for _, p := range pipes {
		_ = p.w.CloseWithError(readErr)
	}
	for _, p := range pipes {
		<-p.done
	}
	if readErr != nil {
		return nil, readErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	expected := digest.Sum(nil)
	confirmed := make([]string, 0, len(pipes))
	var failures []error
	for _, p := range pipes {
		if err := verifyReplica(ctx, p.target.Store, key, size, expected); err != nil {
			failures = append(failures, fmt.Errorf("target %s: %w", p.target.ID, err))
		} else {
			confirmed = append(confirmed, p.target.ID)
		}
	}
	if len(confirmed) < w.policy.Minimum {
		return confirmed, errors.Join(append([]error{domain.ErrUnavailable}, failures...)...)
	}
	return confirmed, nil
}

func verifyReplica(ctx context.Context, store domain.Store, key string, size int64, expected []byte) error {
	stream, err := store.Read(ctx, key)
	if err != nil {
		return err
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(ContextReader{Context: ctx, Reader: stream}, size+1))
	closeErr := stream.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if n != size || !equalDigest(h.Sum(nil), expected) {
		return domain.ErrIntegrity
	}
	return nil
}

func equalDigest(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	var diff byte
	for i := range a {
		diff |= a[i] ^ b[i]
	}
	return diff == 0
}
