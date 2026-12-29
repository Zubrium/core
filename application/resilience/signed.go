package resilience

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"io"
	"sort"
	"sync"
	"time"

	"github.com/Zubrium/core/v3/domain/topology"
)

const PlacementStatementFormat = "zubrium-core-placement-v1"

// PlacementStatement is signed by a trusted infrastructure verifier after it
// checks the actual placement and external write fence for this challenge.
type PlacementStatement struct {
	Format    string
	Challenge []byte
	Proof     topology.PlacementProof
}

type SignedPlacement struct {
	Payload, Signature []byte
}

// SignedPlacementSource must obtain a fresh statement from the infrastructure
// authority. It must not synthesize physical placement from configuration.
type SignedPlacementSource interface {
	// FetchPlacement must honor cancellation and bound its transport response.
	FetchPlacement(context.Context, topology.Resource, [32]byte) (SignedPlacement, error)
}

// PlacementSigningMessage domain-separates placement signatures from other uses
// of the infrastructure signing key. Sign the exact payload bytes.
func PlacementSigningMessage(payload []byte) []byte {
	return append([]byte(PlacementStatementFormat+"\x00"), payload...)
}

type SignedVerifierConfig struct {
	PublicKey                                    ed25519.PublicKey
	MaxPayloadBytes, MaxResources, MaxConcurrent int
	MaxValidity, Timeout                         time.Duration
	Now                                          func() time.Time
}

type signedState struct {
	generation  uint64
	fingerprint [32]byte
	until       time.Time
}

// SignedVerifier verifies challenge-bound statements and rejects generation
// rollback or changed placement within the same generation.
type SignedVerifier struct {
	source SignedPlacementSource
	cfg    SignedVerifierConfig
	mu     sync.Mutex
	seen   map[topology.Resource]signedState
	slots  chan struct{}
}

func NewSignedVerifier(source SignedPlacementSource, cfg SignedVerifierConfig) (*SignedVerifier, error) {
	if source == nil || len(cfg.PublicKey) != ed25519.PublicKeySize || cfg.MaxPayloadBytes < 1 ||
		cfg.MaxPayloadBytes > 1<<20 || cfg.MaxResources < 1 || cfg.MaxConcurrent < 1 || cfg.MaxConcurrent > 4096 ||
		cfg.MaxValidity <= 0 || cfg.Timeout <= 0 || cfg.Now == nil {
		return nil, topology.ErrPlacementProof
	}
	cfg.PublicKey = append(ed25519.PublicKey(nil), cfg.PublicKey...)
	return &SignedVerifier{source: source, cfg: cfg, seen: make(map[topology.Resource]signedState), slots: make(chan struct{}, cfg.MaxConcurrent)}, nil
}

func placementFingerprint(p topology.PlacementProof) [32]byte {
	copies := make([]string, 0, len(p.Copies))
	for _, copy := range p.Copies {
		b, _ := json.Marshal(copy)
		copies = append(copies, string(b))
	}
	sort.Strings(copies)
	b, _ := json.Marshal(struct {
		Resource    topology.Resource
		Generation  uint64
		WriteFenced bool
		Copies      []string
	}{p.Resource, p.Generation, p.WriteFenced, copies})
	return sha256.Sum256(b)
}

func (v *SignedVerifier) VerifyPlacement(ctx context.Context, resource topology.Resource) (topology.PlacementProof, error) {
	fail := func() (topology.PlacementProof, error) { return topology.PlacementProof{}, topology.ErrPlacementProof }
	if v == nil || v.source == nil || ctx == nil || resource.Kind == "" || resource.ID == "" || resource.Identity == "" {
		return fail()
	}
	if err := ctx.Err(); err != nil {
		return topology.PlacementProof{}, err
	}
	select {
	case v.slots <- struct{}{}:
		defer func() { <-v.slots }()
	default:
		return fail()
	}
	var challenge [32]byte
	if _, err := rand.Read(challenge[:]); err != nil {
		return fail()
	}
	callCtx, cancel := context.WithTimeout(ctx, v.cfg.Timeout)
	defer cancel()
	signed, err := v.source.FetchPlacement(callCtx, resource, challenge)
	if callCtx.Err() != nil {
		return topology.PlacementProof{}, callCtx.Err()
	}
	if err != nil || len(signed.Payload) == 0 || len(signed.Payload) > v.cfg.MaxPayloadBytes ||
		!ed25519.Verify(v.cfg.PublicKey, PlacementSigningMessage(signed.Payload), signed.Signature) {
		return fail()
	}
	var statement PlacementStatement
	decoder := json.NewDecoder(bytes.NewReader(signed.Payload))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&statement) != nil || decoder.Decode(new(any)) != io.EOF ||
		statement.Format != PlacementStatementFormat || !bytes.Equal(statement.Challenge, challenge[:]) {
		return fail()
	}
	p := statement.Proof
	now := v.cfg.Now()
	if now.IsZero() || p.Resource != resource || p.Generation == 0 || !p.WriteFenced ||
		!p.ValidUntil.After(now) || p.ValidUntil.After(now.Add(v.cfg.MaxValidity)) {
		return fail()
	}
	fingerprint := placementFingerprint(p)
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := callCtx.Err(); err != nil {
		return topology.PlacementProof{}, err
	}
	// Recheck expiry after waiting for another verification.
	checked := v.cfg.Now()
	if checked.IsZero() || checked.Before(now) || !p.ValidUntil.After(checked) || p.ValidUntil.After(checked.Add(v.cfg.MaxValidity)) {
		return fail()
	}
	old, exists := v.seen[resource]
	if exists && (p.Generation < old.generation ||
		p.Generation == old.generation && (fingerprint != old.fingerprint || p.ValidUntil.Before(old.until))) ||
		!exists && len(v.seen) >= v.cfg.MaxResources {
		return fail()
	}
	v.seen[resource] = signedState{p.Generation, fingerprint, p.ValidUntil}
	return p, nil
}

var _ topology.PlacementVerifier = (*SignedVerifier)(nil)
