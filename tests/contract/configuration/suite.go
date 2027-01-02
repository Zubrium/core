// Package configuration provides reusable acceptance checks for Core
// configuration products. Fixtures must be isolated and disposable.
package configuration

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"strconv"
	"testing"
	"time"

	d "github.com/Zubrium/core/v3/domain/configuration"
)

// Client can be the local service or an adapter to the protected RPC.
type Client interface {
	Describe(context.Context, string) (d.Description, error)
	Read(context.Context, string, d.ReadRequest) (d.ReadResult, error)
	Plan(context.Context, string, []d.Resource) ([]d.Planned, error)
	Apply(context.Context, string, d.ApplyRequest) (d.Receipt, error)
}

// Fixture owns a fresh product, credential and storage for a single test.
// VerifySnapshot must check the actual managed file and its FileSet membership.
// RevokeWrite must revoke the credential's current write permission.
type Fixture struct {
	Client                       Client
	Credential, DeniedCredential string
	Resource                     d.Resource
	VerifySnapshot               func(context.Context, d.Snapshot) error
	RevokeWrite                  func(context.Context) error
}

type Factory func(*testing.T) Fixture

// Run exercises a product's registered resource without requiring a second
// runtime. The factory must allocate fresh state for each subtest.
func Run(t *testing.T, factory Factory) {
	t.Helper()
	fixture := func(t *testing.T) Fixture {
		t.Helper()
		f := factory(t)
		if f.Client == nil || f.Credential == "" || f.DeniedCredential == "" || f.Resource.Address == "" || f.VerifySnapshot == nil || f.RevokeWrite == nil {
			t.Fatal("incomplete configuration contract fixture")
		}
		return f
	}
	plan := func(t *testing.T, f Fixture) (d.Resource, d.Planned) {
		t.Helper()
		r := f.Resource
		var err error
		var nonce [16]byte
		_, err = rand.Read(nonce[:])
		r.OperationID = strconv.FormatInt(time.Now().UnixNano(), 10) + "-" + hex.EncodeToString(nonce[:])
		if err != nil {
			t.Fatal(err)
		}
		plans, err := f.Client.Plan(context.Background(), f.Credential, []d.Resource{r})
		if err != nil || len(plans) != 1 || len(plans[0].Diagnostics) != 0 || plans[0].Permission == "" {
			t.Fatalf("plan failed: %v", err)
		}
		return r, plans[0]
	}
	t.Run("registration-and-storage", func(t *testing.T) {
		f := fixture(t)
		desc, err := f.Client.Describe(context.Background(), f.Credential)
		if err != nil || desc.SystemID == "" || len(desc.Resources) == 0 {
			t.Fatal("missing description", err)
		}
		r, p := plan(t, f)
		got, err := f.Client.Apply(context.Background(), f.Credential, d.ApplyRequest{Resource: r, Permission: p.Permission})
		if err != nil || got.Status != "succeeded" || got.Snapshot == nil {
			t.Fatal("apply failed", err)
		}
		if got.Snapshot.FileID == "" || got.Snapshot.FileSetID == "" {
			t.Fatal("missing managed file set")
		}
		if err := f.VerifySnapshot(context.Background(), *got.Snapshot); err != nil {
			t.Fatal(err)
		}
		again, err := f.Client.Apply(context.Background(), f.Credential, d.ApplyRequest{Resource: r, Permission: p.Permission})
		if err != nil || again.Status != "succeeded" {
			t.Fatal("receipt replay failed", err)
		}
	})
	t.Run("permission-revocation", func(t *testing.T) {
		f := fixture(t)
		r, p := plan(t, f)
		if _, err := f.Client.Apply(context.Background(), f.DeniedCredential, d.ApplyRequest{Resource: r, Permission: p.Permission}); !errors.Is(err, d.ErrDenied) {
			t.Fatalf("denied apply: %v", err)
		}
		if err := f.RevokeWrite(context.Background()); err != nil {
			t.Fatal(err)
		}
		if _, err := f.Client.Apply(context.Background(), f.Credential, d.ApplyRequest{Resource: r, Permission: p.Permission}); !errors.Is(err, d.ErrDenied) {
			t.Fatalf("revoked apply: %v", err)
		}
	})
	t.Run("revision-conflict", func(t *testing.T) {
		f := fixture(t)
		a, pa := plan(t, f)
		b, pb := plan(t, f)
		if _, err := f.Client.Apply(context.Background(), f.Credential, d.ApplyRequest{Resource: a, Permission: pa.Permission}); err != nil {
			t.Fatal(err)
		}
		if _, err := f.Client.Apply(context.Background(), f.Credential, d.ApplyRequest{Resource: b, Permission: pb.Permission}); !errors.Is(err, d.ErrConflict) {
			t.Fatalf("stale apply: %v", err)
		}
	})
}
