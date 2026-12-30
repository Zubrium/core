// Package resilience validates physical placement evidence supplied by trusted
// infrastructure adapters. Configuration labels alone are never evidence.
package resilience

import (
	"context"
	"slices"
	"time"

	"github.com/Zubrium/core/v3/domain/topology"
)

func Validate(ctx context.Context, profile topology.ResilienceProfile, resources []topology.Resource, verifier topology.PlacementVerifier, now time.Time) (time.Time, error) {
	return validate(ctx, profile, resources, verifier, now, nil)
}

// validate optionally retains the individually verified proofs for Guard.
func validate(ctx context.Context, profile topology.ResilienceProfile, resources []topology.Resource, verifier topology.PlacementVerifier, now time.Time, proofs map[topology.Resource]topology.PlacementProof) (time.Time, error) {
	if ctx == nil || now.IsZero() || len(resources) == 0 {
		return time.Time{}, topology.ErrPlacementProof
	}
	if err := ctx.Err(); err != nil {
		return time.Time{}, err
	}
	seen := make(map[[2]string]bool, len(resources))
	for _, resource := range resources {
		key := [2]string{resource.Kind, resource.ID}
		if resource.Kind == "" || resource.ID == "" || resource.Identity == "" || seen[key] {
			return time.Time{}, topology.ErrPlacementProof
		}
		seen[key] = true
	}
	switch profile {
	case topology.Standalone:
		if verifier != nil {
			return time.Time{}, topology.ErrPlacementProof
		}
		return time.Time{}, nil
	case topology.MultiDisk, topology.MultiNode, topology.MultiZone:
	default:
		return time.Time{}, topology.ErrPlacementProof
	}
	if verifier == nil {
		return time.Time{}, topology.ErrPlacementProof
	}
	started := time.Now()
	nodeZones := make(map[string]string)
	var validUntil time.Time
	for _, resource := range resources {
		if err := ctx.Err(); err != nil {
			return time.Time{}, err
		}
		proof, err := verifier.VerifyPlacement(ctx, resource)
		if ctx.Err() != nil {
			return time.Time{}, ctx.Err()
		}
		if err != nil || proof.Resource != resource || proof.Generation == 0 || !proof.WriteFenced || !proof.ValidUntil.After(now) {
			return time.Time{}, topology.ErrPlacementProof
		}
		disks, nodes, zones := map[[2]string]bool{}, map[string]bool{}, map[string]bool{}
		copies := make(map[[2]string]topology.Copy)
		for _, copy := range proof.Copies {
			if copy.Node != "" && copy.Zone != "" {
				if zone, ok := nodeZones[copy.Node]; ok && zone != copy.Zone {
					return time.Time{}, topology.ErrPlacementProof
				}
				nodeZones[copy.Node] = copy.Zone
			}
			if copy.Node != "" && copy.Disk != "" {
				key := [2]string{copy.Node, copy.Disk}
				if previous, ok := copies[key]; ok && previous != copy {
					return time.Time{}, topology.ErrPlacementProof
				}
				copies[key] = copy
			}
			if profile == topology.MultiZone && copy.Durable && copy.Synchronous && copy.Zone == "" {
				return time.Time{}, topology.ErrPlacementProof
			}
			if !copy.Durable || !copy.Synchronous || copy.Disk == "" || copy.Node == "" {
				continue
			}
			disks[[2]string{copy.Node, copy.Disk}] = true
			nodes[copy.Node] = true
			if copy.Zone != "" {
				zones[copy.Zone] = true
			}
		}
		if len(disks) < 2 || profile == topology.MultiNode && len(nodes) < 2 ||
			profile == topology.MultiZone && (len(nodes) < 2 || len(zones) < 2) {
			return time.Time{}, topology.ErrPlacementProof
		}
		if validUntil.IsZero() || proof.ValidUntil.Before(validUntil) {
			validUntil = proof.ValidUntil
		}
		if proofs != nil {
			proof.Copies = slices.Clone(proof.Copies)
			proofs[resource] = proof
		}
	}
	if err := ctx.Err(); err != nil {
		return time.Time{}, err
	}
	if !now.Add(time.Since(started)).Before(validUntil) {
		return time.Time{}, topology.ErrPlacementProof
	}
	return validUntil, nil
}
