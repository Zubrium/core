package balancing

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/Zubrium/core/v3/domain/topology"
)

// Scope identifies one independently balanced namespace.
type Scope struct {
	Module, Namespace string
	Policy            Config
}

// Snapshot contains observations for exactly one scope. Measurements must be
// produced by a trusted infrastructure adapter, in the units of shard capacity.
type Snapshot struct {
	Shards     []Shard
	Samples    []Sample
	Partitions []Partition
}

type Measurements interface {
	Snapshot(context.Context, string, string) (Snapshot, error)
}

// Submitter persists a migration through the durable Coordinator. Repeated
// submissions with the same migration ID must return the original receipt.
type Submitter interface {
	SubmitMigration(context.Context, topology.Migration) error
}

type Controller struct {
	Measurements Measurements
	Catalog      topology.Catalog
	Submitter    Submitter
	// Now is required and must be concurrency-safe; it is read after I/O.
	Now func() time.Time
}

// AutomaticID coalesces proposals within a measurement window. A later
// window may submit a new attempt after a cancelled migration.
func AutomaticID(now time.Time, scope Scope, p Proposal) string {
	window := int64(scope.Policy.MaxSampleAge)
	if window <= 0 {
		return ""
	}
	identity := fmt.Sprintf("%q/%q/%d/%d/%q/%q/%d", scope.Module, scope.Namespace, p.Generation, p.Partition, p.Source, p.Target, now.UnixNano()/window)
	sum := sha256.Sum256([]byte(identity))
	return hex.EncodeToString(sum[:])
}

// ShouldCancel re-evaluates an automatic move before the source is fenced.
// Measurement errors defer the decision. An unavailable or no longer useful
// proposal is safe to cancel while the original owner is still authoritative.
func (c Controller) ShouldCancel(ctx context.Context, scope Scope, m topology.Migration) (bool, error) {
	if ctx == nil || c.Measurements == nil || c.Catalog == nil || c.Now == nil || scope.Module == "" || scope.Namespace == "" || scope.Module != m.Module || scope.Namespace != m.Namespace || !m.Automatic {
		return false, ErrMeasurements
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	snapshot, err := c.Measurements.Snapshot(ctx, scope.Module, scope.Namespace)
	if err != nil {
		return false, err
	}
	for _, p := range snapshot.Partitions {
		if p.Namespace != scope.Namespace {
			return false, ErrMeasurements
		}
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	now := c.Now()
	p, err := Plan(now, scope.Policy, snapshot.Shards, snapshot.Samples, snapshot.Partitions)
	if err != nil {
		return false, err
	}
	checked := c.Now()
	if checked.Before(now) {
		return false, ErrMeasurements
	}
	if p == nil || !checked.Before(p.ValidUntil) {
		return true, nil
	}
	placement, err := c.Catalog.Load(ctx, scope.Module, scope.Namespace)
	if err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	later := c.Now()
	if later.Before(checked) {
		return false, ErrMeasurements
	}
	p, err = Plan(later, scope.Policy, snapshot.Shards, snapshot.Samples, snapshot.Partitions)
	if err != nil {
		return false, err
	}
	if p == nil {
		return true, nil
	}
	if err := validateObservedPlacement(snapshot, placement); err != nil {
		return false, err
	}
	checked = c.Now()
	if checked.Before(later) {
		return false, ErrMeasurements
	}
	if !checked.Before(p.ValidUntil) {
		return true, nil
	}
	return p.Partition != m.Partition || p.Generation != m.Generation || p.Source != m.Source || p.Target != m.Target, nil
}

// validateObservedPlacement verifies all current owners for this namespace and
// every supplied partition against the authoritative map. It cannot prove the
// measurement source included unrelated namespaces sharing physical resources.
func validateObservedPlacement(snapshot Snapshot, placement topology.Map) error {
	if !placement.Valid() {
		return topology.ErrStaleMap
	}
	observed := make(map[string]struct{}, len(snapshot.Shards))
	for _, shard := range snapshot.Shards {
		observed[shard.ID] = struct{}{}
	}
	for _, owner := range placement.Owners {
		if _, ok := observed[owner]; !ok {
			return ErrMeasurements
		}
	}
	for _, part := range snapshot.Partitions {
		if part.Generation != placement.Generation || uint64(part.ID) >= uint64(len(placement.Owners)) || placement.Owners[part.ID] != part.Owner {
			return topology.ErrStaleMap
		}
	}
	return nil
}

// Tick proposes at most one move. Placement is rechecked against the
// authoritative catalog immediately before submission. The migration workflow
// must still fence and compare the generation when it executes.
func (c Controller) Tick(ctx context.Context, scope Scope) (*topology.Migration, error) {
	if ctx == nil || c.Measurements == nil || c.Catalog == nil || c.Submitter == nil || c.Now == nil || scope.Module == "" || scope.Namespace == "" {
		return nil, ErrMeasurements
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	snapshot, err := c.Measurements.Snapshot(ctx, scope.Module, scope.Namespace)
	if err != nil {
		return nil, err
	}
	for _, p := range snapshot.Partitions {
		if p.Namespace != scope.Namespace {
			return nil, ErrMeasurements
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	now := c.Now()
	proposal, err := Plan(now, scope.Policy, snapshot.Shards, snapshot.Samples, snapshot.Partitions)
	if err != nil || proposal == nil {
		return nil, err
	}
	placement, err := c.Catalog.Load(ctx, scope.Module, scope.Namespace)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Catalog I/O may outlive the observation window. Re-evaluate the exact
	// snapshot at the later time before authorizing a durable migration.
	later := c.Now()
	if later.Before(now) {
		return nil, ErrMeasurements
	}
	proposal, err = Plan(later, scope.Policy, snapshot.Shards, snapshot.Samples, snapshot.Partitions)
	if err != nil || proposal == nil {
		return nil, err
	}
	now = later
	if err := validateObservedPlacement(snapshot, placement); err != nil {
		return nil, err
	}
	if placement.Generation != proposal.Generation || uint64(proposal.Partition) >= uint64(len(placement.Owners)) || placement.Owners[proposal.Partition] != proposal.Source {
		return nil, topology.ErrStaleMap
	}
	// The identity includes the generation, so a later move cannot replay an
	// earlier decision. Delimiters cannot occur in validated shard IDs; quote
	// the module and namespace to keep their boundaries unambiguous.
	m := topology.Migration{ID: AutomaticID(now, scope, *proposal), Module: scope.Module, Namespace: scope.Namespace,
		Partition: proposal.Partition, Generation: proposal.Generation, Source: proposal.Source, Target: proposal.Target, Phase: topology.Copying, Automatic: true}
	if !m.Valid() {
		return nil, ErrMeasurements
	}
	checked := c.Now()
	if checked.Before(now) {
		return nil, ErrMeasurements
	}
	if !checked.Before(proposal.ValidUntil) {
		return nil, nil
	}
	// The durable submission shares the measurement-window deadline. A
	// timeout or uncertain commit remains an error; it is never retried here.
	submitCtx, cancel := context.WithDeadline(ctx, proposal.ValidUntil)
	defer cancel()
	if err := c.Submitter.SubmitMigration(submitCtx, m); err != nil {
		return nil, err
	}
	return &m, nil
}

// Run processes scopes sequentially. Failure of one scope does not prevent
// independent scopes from being considered. The caller owns cancellation and
// receives errors through report; no work is detached after Run returns.
func (c Controller) Run(ctx context.Context, interval time.Duration, scopes []Scope, report func(error)) error {
	if ctx == nil || c.Now == nil || interval <= 0 || len(scopes) == 0 || report == nil {
		return ErrMeasurements
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			for _, scope := range scopes {
				if _, err := c.Tick(ctx, scope); err != nil && !errors.Is(err, context.Canceled) {
					report(fmt.Errorf("balance %s/%s: %w", scope.Module, scope.Namespace, err))
				}
				if ctx.Err() != nil {
					return ctx.Err()
				}
			}
		}
	}
}
