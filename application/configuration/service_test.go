package configuration

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	d "github.com/Zubrium/core/v3/domain/configuration"
	data "github.com/Zubrium/core/v3/domain/data"
	contract "github.com/Zubrium/core/v3/tests/contract/configuration"
)

type memoryStore struct {
	mu   sync.Mutex
	rows map[data.Key]data.Record
	seq  int64
}

func (m *memoryStore) Get(_ context.Context, k data.Key) (data.Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.rows[k]
	if !ok {
		return r, data.ErrNotFound
	}
	if r.ExpiresAt != nil && !time.Now().Before(*r.ExpiresAt) {
		delete(m.rows, k)
		return data.Record{}, data.ErrNotFound
	}
	r.Payload = append([]byte(nil), r.Payload...)
	return r, nil
}
func (m *memoryStore) Put(_ context.Context, k data.Key, v data.Value, rev data.Revision) (data.Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	old, ok := m.rows[k]
	if ok && old.ExpiresAt != nil && !time.Now().Before(*old.ExpiresAt) {
		delete(m.rows, k)
		ok = false
	}
	if ok && old.Revision != rev || !ok && rev != "" {
		return data.Record{}, data.ErrConflict
	}
	m.seq++
	n, _ := data.PersistentRevision(m.seq)
	r := data.Record{Payload: append([]byte(nil), v.Payload...), Revision: n}
	if v.TTL > 0 {
		t := time.Now().Add(v.TTL)
		r.ExpiresAt = &t
	}
	m.rows[k] = r
	return r, nil
}

type product struct {
	mu          sync.Mutex
	values      map[string]map[string]any
	calls       atomic.Int32
	uncertain   bool
	outcome     string
	outputName  bool
	lastActual  d.Actual
	diagnostics []d.Diagnostic
}

func (p *product) Read(_ context.Context, _ string, address string) (d.Actual, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	v, ok := p.values[address]
	id := address
	if p.outputName && ok {
		id, _ = v["name"].(string)
	}
	return d.Actual{Exists: ok, Value: v, Outputs: map[string]any{"id": id}}, nil
}
func (p *product) Validate(_ context.Context, _, _ string, _ map[string]any) []d.Diagnostic {
	return p.diagnostics
}
func (p *product) Apply(_ context.Context, c d.Change) (map[string]any, error) {
	p.calls.Add(1)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.lastActual = c.Actual
	if c.Action == "delete" {
		delete(p.values, c.Address)
	} else {
		p.values[c.Address] = c.Desired
	}
	if p.uncertain {
		return nil, errors.New("lost response")
	}
	id := c.Address
	if p.outputName && c.Action != "delete" {
		id, _ = c.Desired["name"].(string)
	}
	return map[string]any{"id": id}, nil
}
func (p *product) Reconcile(_ context.Context, _, _, _ string) (d.Reconciliation, error) {
	return d.Reconciliation{Status: p.outcome, Outputs: map[string]any{"id": "thing.one"}}, nil
}
func setup(t *testing.T) (*Service, *product, *memoryStore, *atomic.Bool) {
	t.Helper()
	m := &memoryStore{rows: map[data.Key]data.Record{}}
	p := &product{values: map[string]map[string]any{}}
	var allowed atomic.Bool
	allowed.Store(true)
	s, err := New(m, func(_ context.Context, token, group string, _ bool) (string, error) {
		if token != "token" || !allowed.Load() {
			return "", d.ErrDenied
		}
		return "actor", nil
	},
		func(_ context.Context, _, _, key string, b []byte) (string, string, error) {
			return "file-" + key, "set-" + key, nil
		},
		Limits{SystemID: "system", SigningKey: []byte(strings.Repeat("x", 32)), PlanTTL: time.Minute, ReceiptTTL: time.Hour, MaxResources: 100})
	if err != nil {
		t.Fatal(err)
	}
	fields := map[string]d.Field{"name": {Type: "string", Required: true}, "secret": {Type: "string", Sensitive: true}}
	schema, err := SchemaFor(fields)
	if err != nil {
		t.Fatal(err)
	}
	err = s.Register(d.Descriptor{JSONSchema: schema, Type: "thing", Fields: map[string]d.Field{
		"name": {Type: "string", Required: true}, "secret": {Type: "string", Sensitive: true},
	}, Outputs: map[string]d.Field{"id": {Type: "string", Required: true}}, Operations: []string{"create", "update", "delete", "adopt"},
		Access: d.Access{ReadGroup: "reader", WriteGroup: "writer"}}, p)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Freeze(); err != nil {
		t.Fatal(err)
	}
	return s, p, m, &allowed
}
func req(t *testing.T, address, name string) d.Resource {
	t.Helper()
	id, err := NewOperationID()
	if err != nil {
		t.Fatal(err)
	}
	return d.Resource{Address: address, OperationID: id, Intent: "manage", Desired: map[string]any{"name": name}, Dependencies: []string{}}
}
func plan(t *testing.T, s *Service, rs ...d.Resource) []d.Planned {
	t.Helper()
	p, e := s.Plan(context.Background(), "token", rs)
	if e != nil {
		t.Fatal(e)
	}
	return p
}
func apply(t *testing.T, s *Service, r d.Resource, p d.Planned) d.Receipt {
	t.Helper()
	v, e := s.Apply(context.Background(), "token", d.ApplyRequest{Resource: r, Permission: p.Permission})
	if e != nil {
		t.Fatal(e)
	}
	return v
}
func TestLifecycleRedactionAndIdempotency(t *testing.T) {
	s, p, m, allowed := setup(t)
	r := req(t, "thing.one", "first")
	r.Desired["secret"] = "very-secret"
	pl := plan(t, s, r)[0]
	if pl.Action != "create" || pl.Permission == "" {
		t.Fatalf("%+v", pl)
	}
	b, _ := json.Marshal(pl)
	if strings.Contains(string(b), "very-secret") {
		t.Fatal("plan exposed secret")
	}
	got := apply(t, s, r, pl)
	if got.Status != "succeeded" {
		t.Fatal(got.Status)
	}
	if again := apply(t, s, r, pl); again.Status != "succeeded" || p.calls.Load() != 1 {
		t.Fatal("duplicate effect")
	}
	m.mu.Lock()
	for _, row := range m.rows {
		if strings.Contains(string(row.Payload), "very-secret") {
			t.Fatal("stored secret")
		}
	}
	m.mu.Unlock()
	next := req(t, "thing.one", "first")
	next.Desired["secret"] = "very-secret"
	// Product may expose a redacted secret; it is never returned to the caller.
	pl = plan(t, s, next)[0]
	if pl.Action != "noop" {
		t.Fatalf("expected noop, got %s", pl.Action)
	}
	allowed.Store(false)
	if _, err := s.Apply(context.Background(), "token", d.ApplyRequest{Resource: next, Permission: pl.Permission}); !errors.Is(err, d.ErrDenied) {
		t.Fatalf("revocation: %v", err)
	}
}
func TestCASAndUnknownRecovery(t *testing.T) {
	s, p, _, _ := setup(t)
	a := req(t, "thing.one", "a")
	b := req(t, "thing.one", "b")
	pa := plan(t, s, a)[0]
	pb := plan(t, s, b)[0]
	p.uncertain = true
	if _, e := s.Apply(context.Background(), "token", d.ApplyRequest{Resource: a, Permission: pa.Permission}); !errors.Is(e, d.ErrUnknown) {
		t.Fatalf("unknown: %v", e)
	}
	if _, e := s.Apply(context.Background(), "token", d.ApplyRequest{Resource: b, Permission: pb.Permission}); !errors.Is(e, d.ErrConflict) {
		t.Fatalf("CAS: %v", e)
	}
	if p.calls.Load() != 1 {
		t.Fatal("repeated effect")
	}
	read, e := s.Read(context.Background(), "token", d.ReadRequest{Source: "operation", OperationID: a.OperationID})
	if e != nil || read.Operation.Status != "unknown" {
		t.Fatal(read, e)
	}
	p.outcome = "succeeded"
	if _, e = s.Reconcile(context.Background(), "token", a.Address, a.OperationID); e != nil {
		t.Fatal(e)
	}
	read, e = s.Read(context.Background(), "token", d.ReadRequest{Source: "operation", OperationID: a.OperationID})
	if e != nil || read.Operation.Status != "succeeded" {
		t.Fatal(read, e)
	}
	if p.calls.Load() != 1 {
		t.Fatal("reconciliation repeated effect")
	}
}
func TestGraphAndTypedOutputs(t *testing.T) {
	s, _, _, _ := setup(t)
	a := req(t, "thing.one", "a")
	b := req(t, "thing.two", "b")
	b.Dependencies = []string{a.Address}
	b.Desired["name"] = map[string]any{"$ref": "thing.one.id"}
	plans := plan(t, s, a, b)
	if _, e := s.Apply(context.Background(), "token", d.ApplyRequest{Resource: b, Permission: plans[1].Permission}); !errors.Is(e, d.ErrConflict) {
		t.Fatalf("unconfirmed dependency: %v", e)
	}
	apply(t, s, a, plans[0])
	apply(t, s, b, plans[1])
	a.Dependencies = []string{b.Address}
	if _, e := s.Plan(context.Background(), "token", []d.Resource{a, b}); !errors.Is(e, d.ErrInvalid) {
		t.Fatalf("cycle: %v", e)
	}
	a.Dependencies = nil
	b.Desired["name"] = map[string]any{"$ref": "thing.one.missing"}
	if v := plan(t, s, a, b)[1]; len(v.Diagnostics) == 0 || v.Permission != "" {
		t.Fatal("invalid output accepted")
	}
}
func TestConcurrentApplyAndChangedRequest(t *testing.T) {
	s, p, _, _ := setup(t)
	r := req(t, "thing.one", "a")
	pl := plan(t, s, r)[0]
	altered := r
	altered.Desired = map[string]any{"name": "changed"}
	if _, e := s.Apply(context.Background(), "token", d.ApplyRequest{Resource: altered, Permission: pl.Permission}); !errors.Is(e, d.ErrConflict) {
		t.Fatal(e)
	}
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = s.Apply(context.Background(), "token", d.ApplyRequest{Resource: r, Permission: pl.Permission})
		}()
	}
	wg.Wait()
	if p.calls.Load() != 1 {
		t.Fatalf("effects: %d", p.calls.Load())
	}
}
func TestAdoptionDeletionAndExpiredPermission(t *testing.T) {
	s, p, _, _ := setup(t)
	ctx := context.Background()
	r := req(t, "thing.one", "existing")
	p.values[r.Address] = r.Desired
	if pl := plan(t, s, r)[0]; len(pl.Diagnostics) == 0 {
		t.Fatal("implicit adoption")
	}
	r.Intent = "adopt"
	pl := plan(t, s, r)[0]
	apply(t, s, r, pl)
	del := req(t, r.Address, "")
	del.Intent = "delete"
	del.Desired = map[string]any{}
	dp := plan(t, s, del)[0]
	apply(t, s, del, dp)
	fresh := req(t, r.Address, "new")
	if v := plan(t, s, fresh)[0]; v.Action != "create" {
		t.Fatal(v.Action)
	}
	s.limits.PlanTTL = time.Nanosecond
	expired := plan(t, s, fresh)[0]
	time.Sleep(time.Millisecond)
	if _, e := s.Apply(ctx, "token", d.ApplyRequest{Resource: fresh, Permission: expired.Permission}); !errors.Is(e, d.ErrConflict) {
		t.Fatal(e)
	}
}

func TestNoopRejectsChangedDependencyAndExternalDrift(t *testing.T) {
	s, p, _, _ := setup(t)
	p.outputName = true
	a := req(t, "thing.one", "first")
	b := req(t, "thing.two", "unused")
	b.Dependencies = []string{a.Address}
	b.Desired["name"] = map[string]any{"$ref": "thing.one.id"}
	plans := plan(t, s, a, b)
	apply(t, s, a, plans[0])
	apply(t, s, b, plans[1])

	a2 := req(t, a.Address, "second")
	b2 := req(t, b.Address, "unused")
	b2.Dependencies = []string{a.Address}
	b2.Desired["name"] = map[string]any{"$ref": "thing.one.id"}
	plans = plan(t, s, a2, b2)
	if plans[1].Action != "update" {
		t.Fatalf("expected dependent update: %+v", plans[1])
	}
	apply(t, s, a2, plans[0])
	apply(t, s, b2, plans[1])

	a3 := req(t, a.Address, "second")
	b3 := req(t, b.Address, "unused")
	b3.Dependencies = []string{a.Address}
	b3.Desired["name"] = map[string]any{"$ref": "thing.one.id"}
	plans = plan(t, s, a3, b3)
	if plans[1].Action != "noop" {
		t.Fatalf("unchanged dependency should be noop: %+v", plans[1])
	}
	apply(t, s, a3, plans[0])
	apply(t, s, b3, plans[1])

	a4 := req(t, a.Address, "second")
	pl := plan(t, s, a4)[0]
	if pl.Action != "noop" {
		t.Fatalf("expected noop, got %s", pl.Action)
	}
	p.mu.Lock()
	p.values[a.Address] = map[string]any{"name": "external"}
	p.mu.Unlock()
	if _, err := s.Apply(context.Background(), "token", d.ApplyRequest{Resource: a4, Permission: pl.Permission}); !errors.Is(err, d.ErrConflict) {
		t.Fatalf("external drift accepted as noop: %v", err)
	}
}

func TestReusableProductContract(t *testing.T) {
	contract.Run(t, func(t *testing.T) contract.Fixture {
		s, _, _, allowed := setup(t)
		return contract.Fixture{Client: s, Credential: "token", DeniedCredential: "denied",
			Resource: req(t, "thing.one", "first"),
			VerifySnapshot: func(_ context.Context, v d.Snapshot) error {
				if v.FileID == "" || v.FileSetID == "" {
					return errors.New("missing file or set")
				}
				return nil
			},
			RevokeWrite: func(context.Context) error { allowed.Store(false); return nil },
		}
	})
}

func TestProductDiagnosticsAreSafe(t *testing.T) {
	s, p, _, _ := setup(t)
	r := req(t, "thing.one", "first")
	p.diagnostics = []d.Diagnostic{{Code: "INVALID_NAME", Level: "error", Path: "name"}}
	pl := plan(t, s, r)[0]
	if pl.Permission != "" || len(pl.Diagnostics) != 1 || pl.Diagnostics[0] != p.diagnostics[0] {
		t.Fatalf("valid diagnostic not preserved: %+v", pl.Diagnostics)
	}
	p.diagnostics = []d.Diagnostic{{Code: "INVALID_NAME", Level: "error", Path: "secretvalue"}}
	pl = plan(t, s, r)[0]
	b, err := json.Marshal(pl.Diagnostics)
	if err != nil || pl.Permission != "" || len(pl.Diagnostics) != 1 || pl.Diagnostics[0].Code != "INVALID_PRODUCT_DIAGNOSTIC" || strings.Contains(string(b), "secretvalue") {
		t.Fatalf("unsafe diagnostic was exposed: %s %v", b, err)
	}
}

func TestApplyRejectsExternalDrift(t *testing.T) {
	s, p, _, _ := setup(t)
	first := req(t, "thing.one", "first")
	apply(t, s, first, plan(t, s, first)[0])
	update := req(t, "thing.one", "second")
	planned := plan(t, s, update)[0]
	p.mu.Lock()
	p.values["thing.one"] = map[string]any{"name": "external"}
	p.mu.Unlock()
	_, err := s.Apply(context.Background(), "token", d.ApplyRequest{Resource: update, Permission: planned.Permission})
	if !errors.Is(err, d.ErrConflict) || p.calls.Load() != 1 {
		t.Fatalf("external drift was not rejected: %v, calls %d", err, p.calls.Load())
	}
}

func TestApplyPassesVerifiedActualForNativeCAS(t *testing.T) {
	s, p, _, _ := setup(t)
	first := req(t, "thing.one", "first")
	firstPlan := plan(t, s, first)[0]
	if _, err := s.Apply(context.Background(), "token", d.ApplyRequest{Resource: first, Permission: firstPlan.Permission}); err != nil {
		t.Fatal(err)
	}
	update := req(t, "thing.one", "second")
	planResult := plan(t, s, update)[0]
	if _, err := s.Apply(context.Background(), "token", d.ApplyRequest{Resource: update, Permission: planResult.Permission}); err != nil {
		t.Fatal(err)
	}
	if !p.lastActual.Exists || p.lastActual.Value["name"] != "first" || p.lastActual.Outputs["id"] != "thing.one" {
		t.Fatalf("verified product state missing: %+v", p.lastActual)
	}
}
