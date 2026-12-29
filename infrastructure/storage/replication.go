package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"regexp"
	"sort"

	domain "github.com/Zubrium/core/v3/domain/storage"
)

var replicaIDPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)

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
	report  func(context.Context, string, string, error)
	sharded bool
}

func NewReplicaWriter(targets []ReplicaTarget, policy ReplicaPolicy) (*ReplicaWriter, error) {
	if policy.Minimum < 1 || policy.Copies < policy.Minimum || policy.Copies > len(targets) || len(targets) > 256 {
		return nil, domain.ErrInvalid
	}
	ids, domains := map[string]bool{}, map[string]bool{}
	for _, t := range targets {
		if !replicaIDPattern.MatchString(t.ID) || t.FailureDomain == "" || t.Store == nil || ids[t.ID] || domains[t.FailureDomain] {
			return nil, domain.ErrInvalid
		}
		ids[t.ID], domains[t.FailureDomain] = true, true
	}
	return &ReplicaWriter{targets: append([]ReplicaTarget(nil), targets...), policy: policy}, nil
}

// NewShardedReplicaWriter distributes new immutable objects by rendezvous
// hashing. The selected target IDs must be persisted with each object.
func NewShardedReplicaWriter(targets []ReplicaTarget, policy ReplicaPolicy) (*ReplicaWriter, error) {
	writer, err := NewReplicaWriter(targets, policy)
	if err != nil {
		return nil, err
	}
	writer.sharded = true
	return writer, nil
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
	for _, target := range w.targetsForNewObject(key) {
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
		for i := range pipes {
			_ = pipes[i].w.CloseWithError(ctx.Err())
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
		err := verifyReplica(ctx, p.target.Store, key, size, expected)
		if err == nil {
			err = confirmReplica(ctx, p.target.Store)
		}
		if err != nil {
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
	return ctx.Err()
}

func confirmReplica(ctx context.Context, store domain.Store) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if guarded, ok := store.(interface{ ConfirmWrite(context.Context) error }); ok {
		return guarded.ConfirmWrite(ctx)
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

// targetsForNewObject returns the exact placement plan for a new object.
// Existing objects always use their persisted target IDs for reads and repair.
func (w *ReplicaWriter) targetsForNewObject(key string) []ReplicaTarget {
	if w == nil {
		return nil
	}
	if !w.sharded {
		return w.targets[:w.policy.Copies]
	}
	type scored struct {
		target ReplicaTarget
		score  [32]byte
	}
	ranked := make([]scored, 0, len(w.targets))
	for _, target := range w.targets {
		ranked = append(ranked, scored{target, sha256.Sum256([]byte(key + "\x00" + target.ID))})
	}
	sort.Slice(ranked, func(i, j int) bool {
		if cmp := bytes.Compare(ranked[i].score[:], ranked[j].score[:]); cmp != 0 {
			return cmp > 0
		}
		return ranked[i].target.ID < ranked[j].target.ID
	})
	out := make([]ReplicaTarget, w.policy.Copies)
	for i := range out {
		out[i] = ranked[i].target
	}
	return out
}

// TargetIDsFor returns the immutable placement plan for the supplied object key.
func (w *ReplicaWriter) TargetIDsFor(key string) []string {
	targets := w.targetsForNewObject(key)
	ids := make([]string, 0, len(targets))
	for _, target := range targets {
		ids = append(ids, target.ID)
	}
	return ids
}

func (w *ReplicaWriter) targetsFor(ids []string) ([]ReplicaTarget, error) {
	if w == nil || len(ids) == 0 || len(ids) > 256 {
		return nil, domain.ErrInvalid
	}
	byID := make(map[string]ReplicaTarget, len(w.targets))
	for _, t := range w.targets {
		byID[t.ID] = t
	}
	seen := make(map[string]bool, len(ids))
	out := make([]ReplicaTarget, 0, len(ids))
	for _, id := range ids {
		t, ok := byID[id]
		if !ok || seen[id] {
			return nil, domain.ErrUnavailable
		}
		seen[id] = true
		out = append(out, t)
	}
	return out, nil
}

// WithFailureReporter returns a writer that reports failed verified reads.
// Reporting is advisory and never permits unverified bytes to be returned.
func (w *ReplicaWriter) WithFailureReporter(report func(context.Context, string, string, error)) *ReplicaWriter {
	if w == nil {
		return nil
	}
	copy := *w
	copy.report = report
	return &copy
}

// ReadReplicated resolves only the destinations recorded with the object.
func (w *ReplicaWriter) ReadReplicated(ctx context.Context, key string, manifest domain.BlockManifest, ids []string, start, length int64) (io.ReadCloser, error) {
	targets, err := w.targetsFor(ids)
	if err != nil {
		return nil, err
	}
	replicas := make([]Replica, 0, len(targets))
	for _, t := range targets {
		replicas = append(replicas, Replica{Store: t.Store, Key: key})
	}
	reader, err := NewBlockReader(ctx, manifest, replicas, start, length)
	if err != nil {
		return nil, err
	}
	if w.report != nil {
		reader.onFailure = func(index int, err error) { w.report(ctx, key, targets[index].ID, err) }
	}
	return reader, nil
}

// DeleteReplicas is idempotent and reports failure until every recorded
// destination has acknowledged deletion.
func (w *ReplicaWriter) DeleteReplicas(ctx context.Context, key string, ids []string) error {
	targets, err := w.targetsFor(ids)
	if err != nil {
		return err
	}
	var failures []error
	for _, t := range targets {
		if err := t.Store.Delete(ctx, key); err != nil && !errors.Is(err, domain.ErrNotFound) {
			failures = append(failures, fmt.Errorf("delete target %s: %w", t.ID, err))
		}
	}
	return errors.Join(failures...)
}

// Repair verifies pending destinations and rebuilds them from other recorded
// copies. It never removes a destination until a complete verified source has
// been read. The caller must fence concurrent deletion and persist successes.
func (w *ReplicaWriter) Repair(ctx context.Context, key string, m domain.BlockManifest, ids, pending []string, contentType string) ([]string, error) {
	if ctx == nil || !domain.ValidKey(key) || !m.Valid() || !domain.ValidContentType(contentType) {
		return nil, domain.ErrInvalid
	}
	targets, err := w.targetsFor(ids)
	if err != nil {
		return nil, err
	}
	byID := make(map[string]ReplicaTarget, len(targets))
	for _, t := range targets {
		byID[t.ID] = t
	}
	seen := map[string]bool{}
	for _, id := range pending {
		if _, ok := byID[id]; !ok || seen[id] {
			return nil, domain.ErrInvalid
		}
		seen[id] = true
	}
	var confirmed []string
	var failures []error
	for _, id := range pending {
		if err := ctx.Err(); err != nil {
			return confirmed, err
		}
		target := byID[id]
		if verifyReplica(ctx, target.Store, key, m.Size, m.SHA256[:]) == nil {
			if err := confirmReplica(ctx, target.Store); err != nil {
				failures = append(failures, fmt.Errorf("confirm target %s: %w", id, err))
			} else {
				confirmed = append(confirmed, id)
			}
			continue
		}
		var sources []Replica
		for _, t := range targets {
			if t.ID != id {
				sources = append(sources, Replica{Store: t.Store, Key: key})
			}
		}
		if len(sources) == 0 {
			failures = append(failures, domain.ErrUnavailable)
			continue
		}
		source, err := NewBlockReader(ctx, m, sources, 0, m.Size)
		if err != nil {
			return confirmed, err
		}
		digest := sha256.New()
		n, readErr := io.Copy(digest, source)
		_ = source.Close()
		if readErr != nil || n != m.Size || !equalDigest(digest.Sum(nil), m.SHA256[:]) {
			failures = append(failures, fmt.Errorf("verify sources for %s: %w", id, errors.Join(domain.ErrIntegrity, readErr)))
			continue
		}
		source, err = NewBlockReader(ctx, m, sources, 0, m.Size)
		if err != nil {
			return confirmed, err
		}
		if err = target.Store.Delete(ctx, key); err == nil || errors.Is(err, domain.ErrNotFound) {
			_ = target.Store.Put(ctx, key, source, m.Size, contentType)
			err = verifyReplica(ctx, target.Store, key, m.Size, m.SHA256[:])
			if err == nil {
				err = confirmReplica(ctx, target.Store)
			}
		}
		_ = source.Close()
		if err != nil {
			failures = append(failures, fmt.Errorf("repair target %s: %w", id, err))
			continue
		}
		confirmed = append(confirmed, id)
	}
	return confirmed, errors.Join(failures...)
}
