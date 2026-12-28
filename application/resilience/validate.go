// Package resilience validates physical placement evidence supplied by trusted
// infrastructure adapters. Configuration labels alone are never evidence.
package resilience

import (
	"context"
	"time"

	"github.com/Zubrium/core/v3/domain/topology"
)

func Validate(ctx context.Context, profile topology.ResilienceProfile, resources []topology.Resource, verifier topology.PlacementVerifier, now time.Time) (time.Time, error) {
	if ctx == nil || now.IsZero() || len(resources) == 0 {
		return time.Time{}, topology.ErrPlacementProof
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
	seen := map[topology.Resource]bool{}
	var validUntil time.Time
	for _, resource := range resources {
		if resource.Kind == "" || resource.ID == "" || resource.Identity == "" || seen[resource] {
			return time.Time{}, topology.ErrPlacementProof
		}
		seen[resource] = true
		proof, err := verifier.VerifyPlacement(ctx, resource)
		if err != nil || proof.Resource != resource || proof.Generation == 0 || !proof.WriteFenced || !proof.ValidUntil.After(now) {
			return time.Time{}, topology.ErrPlacementProof
		}
		disks, nodes, zones := map[[2]string]bool{}, map[string]bool{}, map[string]bool{}
		for _, copy := range proof.Copies {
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
	}
	return validUntil, nil
}
