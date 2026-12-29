//go:build core_test_sources

package resilience

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/domain/topology"
)

type signedSource func(context.Context, topology.Resource, [32]byte) (SignedPlacement, error)

func (f signedSource) FetchPlacement(ctx context.Context, r topology.Resource, challenge [32]byte) (SignedPlacement, error) {
	return f(ctx, r, challenge)
}

func signStatement(t *testing.T, key ed25519.PrivateKey, p PlacementStatement) SignedPlacement {
	t.Helper()
	payload, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	return SignedPlacement{Payload: payload, Signature: ed25519.Sign(key, PlacementSigningMessage(payload))}
}

func TestSignedPlacementVerification(t *testing.T) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	resource := topology.Resource{Kind: "database", ID: "system", Identity: "db-config"}
	proof := topology.PlacementProof{Resource: resource, Generation: 2, WriteFenced: true, ValidUntil: now.Add(time.Minute),
		Copies: []topology.Copy{{Disk: "a", Node: "n1", Zone: "z1", Durable: true, Synchronous: true}, {Disk: "b", Node: "n2", Zone: "z2", Durable: true, Synchronous: true}}}
	var saved SignedPlacement
	mode := "valid"
	source := signedSource(func(_ context.Context, r topology.Resource, nonce [32]byte) (SignedPlacement, error) {
		if mode == "replay" {
			return saved, nil
		}
		p := proof
		switch mode {
		case "rollback":
			p.Generation--
		case "changed":
			p.Copies = append([]topology.Copy(nil), p.Copies...)
			p.Copies[0].Zone = "other"
		case "expired":
			p.ValidUntil = now
		case "long":
			p.ValidUntil = now.Add(2 * time.Hour)
		case "resource":
			p.Resource.ID = "other"
		}
		signed := signStatement(t, key, PlacementStatement{PlacementStatementFormat, nonce[:], p})
		if mode == "forged" {
			signed.Signature[0] ^= 1
		}
		if mode == "oversized" {
			signed.Payload = make([]byte, 4097)
		}
		if mode == "valid" {
			saved = signed
		}
		return signed, nil
	})
	v, err := NewSignedVerifier(source, SignedVerifierConfig{PublicKey: pub, MaxPayloadBytes: 4096, MaxResources: 2, MaxConcurrent: 2, MaxValidity: time.Hour, Timeout: time.Second, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = v.VerifyPlacement(t.Context(), resource); err != nil {
		t.Fatal(err)
	}
	for _, m := range []string{"replay", "rollback", "changed", "expired", "long", "resource", "forged", "oversized"} {
		t.Run(m, func(t *testing.T) {
			mode = m
			if _, err := v.VerifyPlacement(t.Context(), resource); !errors.Is(err, topology.ErrPlacementProof) {
				t.Fatalf("accepted %s: %v", m, err)
			}
		})
	}
	mode = "valid"
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = v.VerifyPlacement(ctx, resource); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestSignedPlacementConcurrentAndBounded(t *testing.T) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	source := signedSource(func(_ context.Context, r topology.Resource, nonce [32]byte) (SignedPlacement, error) {
		return signStatement(t, key, PlacementStatement{PlacementStatementFormat, nonce[:], topology.PlacementProof{
			Resource: r, Generation: 1, WriteFenced: true, ValidUntil: now.Add(time.Minute),
			Copies: []topology.Copy{{Disk: "a", Node: "n", Durable: true, Synchronous: true}},
		}}), nil
	})
	v, err := NewSignedVerifier(source, SignedVerifierConfig{PublicKey: pub, MaxPayloadBytes: 4096, MaxResources: 1, MaxConcurrent: 32, MaxValidity: time.Hour, Timeout: time.Second, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	r := topology.Resource{Kind: "database", ID: "one", Identity: "config"}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := v.VerifyPlacement(t.Context(), r); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	r.ID = "two"
	if _, err = v.VerifyPlacement(t.Context(), r); !errors.Is(err, topology.ErrPlacementProof) {
		t.Fatal("resource limit not enforced")
	}
}

func TestSignedPlacementLimitsConcurrentRequests(t *testing.T) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	entered, release := make(chan struct{}), make(chan struct{})
	source := signedSource(func(ctx context.Context, r topology.Resource, nonce [32]byte) (SignedPlacement, error) {
		close(entered)
		select {
		case <-ctx.Done():
			return SignedPlacement{}, ctx.Err()
		case <-release:
		}
		return signStatement(t, key, PlacementStatement{PlacementStatementFormat, nonce[:], topology.PlacementProof{
			Resource: r, Generation: 1, WriteFenced: true, ValidUntil: now.Add(time.Minute),
		}}), nil
	})
	v, err := NewSignedVerifier(source, SignedVerifierConfig{PublicKey: pub, MaxPayloadBytes: 4096, MaxResources: 2, MaxConcurrent: 1, MaxValidity: time.Hour, Timeout: time.Second, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	r := topology.Resource{Kind: "database", ID: "system", Identity: "config"}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, e := v.VerifyPlacement(ctx, r); done <- e }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err = v.VerifyPlacement(ctx, r); !errors.Is(err, topology.ErrPlacementProof) {
		t.Fatalf("concurrent request accepted: %v", err)
	}
	close(release)
	if err = <-done; err != nil {
		t.Fatal(err)
	}
}

func TestSignedPlacementTimeout(t *testing.T) {
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	source := signedSource(func(ctx context.Context, _ topology.Resource, _ [32]byte) (SignedPlacement, error) {
		<-ctx.Done()
		return SignedPlacement{}, ctx.Err()
	})
	v, err := NewSignedVerifier(source, SignedVerifierConfig{PublicKey: pub, MaxPayloadBytes: 4096, MaxResources: 1,
		MaxConcurrent: 1, MaxValidity: time.Hour, Timeout: 10 * time.Millisecond, Now: time.Now})
	if err != nil {
		t.Fatal(err)
	}
	_, err = v.VerifyPlacement(t.Context(), topology.Resource{Kind: "database", ID: "system", Identity: "config"})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timeout: %v", err)
	}
}
