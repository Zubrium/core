package configuration

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	d "github.com/Zubrium/core/v3/domain/configuration"
	data "github.com/Zubrium/core/v3/domain/data"
)

type Store interface {
	Get(context.Context, data.Key) (data.Record, error)
	Put(context.Context, data.Key, data.Value, data.Revision) (data.Record, error)
}
type Authorize func(context.Context, string, string, bool) (string, error)
type SaveFile func(context.Context, string, string, string, []byte) (string, string, error)
type Limits struct {
	SystemID     string
	SigningKey   []byte
	PlanTTL      time.Duration
	ReceiptTTL   time.Duration
	MaxResources int
}
type registration struct {
	descriptor d.Descriptor
	handler    d.Handler
}
type Service struct {
	mu        sync.RWMutex
	frozen    bool
	resources map[string]registration
	store     Store
	authorize Authorize
	save      SaveFile
	limits    Limits
}

func New(store Store, auth Authorize, save SaveFile, l Limits) (*Service, error) {
	if store == nil || auth == nil || save == nil || !d.ValidName(l.SystemID) || len(l.SigningKey) < 32 || l.PlanTTL <= 0 || l.ReceiptTTL <= l.PlanTTL || l.MaxResources < 1 || l.MaxResources > 10000 {
		return nil, d.ErrInvalid
	}
	l.SigningKey = append([]byte(nil), l.SigningKey...)
	return &Service{resources: map[string]registration{}, store: store, authorize: auth, save: save, limits: l}, nil
}
func (s *Service) Register(desc d.Descriptor, h d.Handler) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.frozen || h == nil {
		return d.ErrInvalid
	}
	if _, ok := s.resources[desc.Type]; ok {
		return d.ErrConflict
	}
	b, err := json.Marshal(desc)
	if err != nil {
		return d.ErrInvalid
	}
	var copy d.Descriptor
	if json.Unmarshal(b, &copy) != nil {
		return d.ErrInvalid
	}
	copy, err = PrepareDescriptor(copy)
	if err != nil {
		return err
	}
	s.resources[copy.Type] = registration{copy, h}
	return nil
}
func (s *Service) Freeze() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.frozen || len(s.resources) == 0 {
		return d.ErrInvalid
	}
	s.frozen = true
	return nil
}
func (s *Service) SystemID() string { return s.limits.SystemID }
func (s *Service) identity(ctx context.Context, credential string) (string, error) {
	p, err := s.authorize(ctx, credential, "", false)
	if err != nil || p == "" {
		return "", d.ErrDenied
	}
	return p, nil
}
func (s *Service) reg(ctx context.Context, credential, address string, write bool) (registration, string, error) {
	p := strings.Split(address, ".")
	if len(p) != 2 || !d.ValidName(p[0]) || !d.ValidName(p[1]) {
		return registration{}, "", d.ErrInvalid
	}
	r, ok := s.resources[p[0]]
	if !ok {
		return r, "", d.ErrInvalid
	}
	group := r.descriptor.Access.ReadGroup
	if write {
		group = r.descriptor.Access.WriteGroup
	}
	actor, err := s.authorize(ctx, credential, group, write)
	if err != nil || actor == "" {
		return r, "", d.ErrDenied
	}
	return r, actor, nil
}
func (s *Service) Describe(ctx context.Context, credential string) (d.Description, error) {
	if _, err := s.identity(ctx, credential); err != nil {
		return d.Description{}, err
	}
	out := d.Description{SystemID: s.SystemID(), Resources: map[string]d.Descriptor{}}
	for name, r := range s.resources {
		if _, err := s.authorize(ctx, credential, r.descriptor.Access.ReadGroup, false); err == nil {
			b, _ := json.Marshal(r.descriptor)
			var copy d.Descriptor
			_ = json.Unmarshal(b, &copy)
			out.Resources[name] = copy
		}
	}
	return out, nil
}
func hash(s string) string { v := sha256.Sum256([]byte(s)); return hex.EncodeToString(v[:]) }
func (s *Service) digest(v any) string {
	b, _ := json.Marshal(v)
	m := hmac.New(sha256.New, s.limits.SigningKey)
	m.Write(b)
	return hex.EncodeToString(m.Sum(nil))
}
func stateKey(address string) data.Key {
	return data.Key{Namespace: "state", ScopeType: "resource", ScopeID: address, RecordKey: "state"}
}
func opKey(id string) data.Key {
	return data.Key{Namespace: "operations", ScopeType: "operation", ScopeID: "system", RecordKey: hash(id)}
}
func (s *Service) get(ctx context.Context, k data.Key, dst any) (data.Revision, error) {
	row, err := s.store.Get(ctx, k)
	if errors.Is(err, data.ErrNotFound) {
		return "", nil
	}
	if err != nil {
		return "", d.ErrUnavailable
	}
	if json.Unmarshal(row.Payload, dst) != nil {
		return "", d.ErrUnavailable
	}
	return row.Revision, nil
}
func (s *Service) put(ctx context.Context, k data.Key, v any, rev data.Revision, ttl time.Duration) (data.Revision, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return "", d.ErrInvalid
	}
	row, err := s.store.Put(ctx, k, data.Value{Payload: b, PayloadVersion: 1, IndexData: json.RawMessage("{}"), TTL: ttl}, rev)
	if errors.Is(err, data.ErrConflict) {
		return "", d.ErrConflict
	}
	if err != nil {
		return "", d.ErrUnknown
	}
	return row.Revision, nil
}

type operation struct {
	Receipt     d.Receipt `json:"receipt"`
	Fingerprint string    `json:"fingerprint"`
}

func (s *Service) Read(ctx context.Context, credential string, q d.ReadRequest) (d.ReadResult, error) {
	switch q.Source {
	case "actual", "configuration":
		if q.OperationID != "" {
			return d.ReadResult{}, d.ErrInvalid
		}
		r, actor, err := s.reg(ctx, credential, q.Address, false)
		if err != nil {
			return d.ReadResult{}, err
		}
		if q.Source == "actual" {
			v, err := r.handler.Read(ctx, actor, q.Address)
			if err != nil {
				return d.ReadResult{}, d.ErrUnavailable
			}
			if v.Value != nil {
				v.Value = redact(root(r.descriptor.Fields), v.Value).(map[string]any)
			}
			if v.Outputs != nil && len(validate(root(r.descriptor.Outputs), v.Outputs, "", false, nil)) > 0 {
				return d.ReadResult{}, d.ErrUnavailable
			}
			return d.ReadResult{Actual: &v}, nil
		}
		var v d.Snapshot
		rev, err := s.get(ctx, stateKey(q.Address), &v)
		if err != nil {
			return d.ReadResult{}, err
		}
		if rev == "" {
			return d.ReadResult{Configuration: &d.Snapshot{Address: q.Address}}, nil
		}
		v.Revision = string(rev)
		return d.ReadResult{Configuration: &v}, nil
	case "operation":
		if q.Address != "" || !validOperationID(q.OperationID) {
			return d.ReadResult{}, d.ErrInvalid
		}
		var op operation
		rev, err := s.get(ctx, opKey(q.OperationID), &op)
		if err != nil {
			return d.ReadResult{}, err
		}
		if rev == "" {
			if _, err = s.identity(ctx, credential); err != nil {
				return d.ReadResult{}, err
			}
			return d.ReadResult{Operation: &d.Receipt{OperationID: q.OperationID, Status: "unknown"}}, nil
		}
		if _, _, err = s.reg(ctx, credential, op.Receipt.Address, false); err != nil {
			return d.ReadResult{}, err
		}
		return d.ReadResult{Operation: &op.Receipt}, nil
	default:
		return d.ReadResult{}, d.ErrInvalid
	}
}

var diagnosticCode = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,62}$`)
var diagnosticPath = regexp.MustCompile(`^([a-z][a-z0-9_]*(\[[0-9]+\])?(\.[a-z][a-z0-9_]*(\[[0-9]+\])?)*)?$`)

// diagnosticField accepts only paths that identify fields in the registered schema.
func diagnosticField(fields map[string]d.Field, path string) bool {
	if path == "" {
		return true
	}
	if len(path) > 256 || !diagnosticPath.MatchString(path) {
		return false
	}
	current := d.Field{Type: "object", Fields: fields}
	for _, part := range strings.Split(path, ".") {
		name, indices, _ := strings.Cut(part, "[")
		if current.Type != "object" {
			return false
		}
		next, ok := current.Fields[name]
		if !ok {
			return false
		}
		current = next
		if indices != "" {
			if current.Type != "list" || current.Element == nil {
				return false
			}
			current = *current.Element
		}
	}
	return true
}

var opPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,128}$`)

func validOperationID(s string) bool {
	p := strings.Split(s, "-")
	if len(p) != 2 || len(p[0]) != 19 || len(p[1]) != 32 || !opPattern.MatchString(s) {
		return false
	}
	n, err := strconv.ParseInt(p[0], 10, 64)
	_, e := hex.DecodeString(p[1])
	return err == nil && e == nil && n > 0
}
func (s *Service) operationExpiry(id string) (time.Time, bool) {
	if !validOperationID(id) {
		return time.Time{}, false
	}
	n, _ := strconv.ParseInt(strings.Split(id, "-")[0], 10, 64)
	created := time.Unix(0, n)
	now := time.Now()
	end := created.Add(s.limits.ReceiptTTL)
	return end, !created.After(now) && now.Before(end)
}

type claims struct {
	System       string            `json:"system"`
	Actor        string            `json:"actor"`
	Resource     string            `json:"resource"`
	Schema       string            `json:"schema"`
	Revision     string            `json:"revision"`
	Actual       string            `json:"actual"`
	Action       string            `json:"action"`
	Dependencies map[string]string `json:"dependencies"`
	Expires      int64             `json:"expires"`
}

func (s *Service) sign(c claims) string {
	b, _ := json.Marshal(c)
	m := hmac.New(sha256.New, s.limits.SigningKey)
	m.Write(b)
	return base64.RawURLEncoding.EncodeToString(b) + "." + base64.RawURLEncoding.EncodeToString(m.Sum(nil))
}
func (s *Service) verify(token string) (claims, error) {
	var c claims
	p := strings.Split(token, ".")
	if len(p) != 2 {
		return c, d.ErrInvalid
	}
	b, e := base64.RawURLEncoding.DecodeString(p[0])
	sig, f := base64.RawURLEncoding.DecodeString(p[1])
	if e != nil || f != nil {
		return c, d.ErrInvalid
	}
	m := hmac.New(sha256.New, s.limits.SigningKey)
	m.Write(b)
	if !hmac.Equal(sig, m.Sum(nil)) || json.Unmarshal(b, &c) != nil || c.System != s.SystemID() || time.Now().UnixNano() >= c.Expires {
		return c, d.ErrConflict
	}
	return c, nil
}
func contains(a []string, v string) bool {
	for _, x := range a {
		if x == v {
			return true
		}
	}
	return false
}
func (s *Service) Plan(ctx context.Context, credential string, resources []d.Resource) ([]d.Planned, error) {
	if _, err := s.identity(ctx, credential); err != nil {
		return nil, err
	}
	if len(resources) == 0 || len(resources) > s.limits.MaxResources {
		return nil, d.ErrInvalid
	}
	by := map[string]d.Resource{}
	ids := map[string]bool{}
	for _, q := range resources {
		_, fresh := s.operationExpiry(q.OperationID)
		if _, ok := by[q.Address]; ok || !fresh || ids[q.OperationID] {
			return nil, d.ErrInvalid
		}
		by[q.Address] = q
		ids[q.OperationID] = true
	}
	visiting := map[string]int{}
	var order []string
	var visit func(string) bool
	visit = func(a string) bool {
		if visiting[a] == 1 {
			return false
		}
		if visiting[a] == 2 {
			return true
		}
		q, ok := by[a]
		if !ok {
			return false
		}
		visiting[a] = 1
		seen := map[string]bool{}
		for _, dep := range q.Dependencies {
			if seen[dep] || !visit(dep) {
				return false
			}
			seen[dep] = true
		}
		visiting[a] = 2
		order = append(order, a)
		return true
	}
	for a := range by {
		if !visit(a) {
			return nil, d.ErrInvalid
		}
	}
	planned := make(map[string]d.Planned, len(resources))
	for _, address := range order {
		q := by[address]
		r, actor, err := s.reg(ctx, credential, q.Address, true)
		if err != nil {
			return nil, err
		}
		var state d.Snapshot
		rev, err := s.get(ctx, stateKey(q.Address), &state)
		if err != nil {
			return nil, err
		}
		p := d.Planned{Address: q.Address, OperationID: q.OperationID, SchemaDigest: r.descriptor.SchemaDigest, ExpectedRevision: string(rev)}
		add := func(code string) { p.Diagnostics = append(p.Diagnostics, d.Diagnostic{Code: code, Level: "error"}) }
		if state.Pending != "" {
			add("RESOURCE_PENDING")
		}
		actual, err := r.handler.Read(ctx, actor, q.Address)
		if err != nil {
			return nil, d.ErrUnavailable
		}
		managed := rev != "" && !state.Deleted
		switch q.Intent {
		case "manage":
			if !managed && actual.Exists {
				add("ADOPTION_REQUIRED")
				p.Action = "adopt"
			} else if !managed {
				p.Action = "create"
			} else {
				p.Action = "update"
			}
			if managed && state.Digest == s.digest(q.Desired) && actual.Exists && s.digest(state.Value) == s.digest(redact(root(r.descriptor.Fields), actual.Value)) {
				p.Action = "noop"
			}
		case "adopt":
			p.Action = "adopt"
			if managed || !actual.Exists {
				add("CANNOT_ADOPT")
			}
		case "delete":
			p.Action = "delete"
			if !managed {
				add("NOT_MANAGED")
			}
			if len(q.Desired) != 0 {
				add("DELETE_HAS_INPUT")
			}
		default:
			add("INVALID_INTENT")
		}
		hasRef := false
		changingRef := false
		check := func(ref string, f d.Field) bool {
			a, k, ok := splitRef(ref)
			if !ok || !contains(q.Dependencies, a) {
				return false
			}
			dep, ok := by[a]
			if !ok || dep.Intent == "delete" {
				return false
			}
			dr, _, err := s.reg(ctx, credential, a, false)
			if err != nil {
				return false
			}
			of, ok := dr.descriptor.Outputs[k]
			return ok && compatible(f, of)
		}
		var scan func(any)
		scan = func(v any) {
			if ref, ok := reference(v); ok {
				hasRef = true
				if address, _, valid := splitRef(ref); valid && planned[address].Action != "noop" {
					changingRef = true
				}
				return
			}
			switch x := v.(type) {
			case map[string]any:
				for _, y := range x {
					scan(y)
				}
			case []any:
				for _, y := range x {
					scan(y)
				}
			}
		}
		scan(q.Desired)
		if p.Action == "noop" {
			// A referenced output can change during this plan even if the
			// currently confirmed value still matches.
			if changingRef {
				p.Action = "update"
			} else {
				deps := make(map[string]string, len(q.Dependencies))
				for _, dep := range q.Dependencies {
					var snapshot d.Snapshot
					revision, readErr := s.get(ctx, stateKey(dep), &snapshot)
					if readErr != nil {
						return nil, readErr
					}
					if revision != "" && snapshot.Pending == "" && !snapshot.Deleted {
						deps[dep] = snapshot.OperationID
					}
				}
				resolved, resolveErr := s.resolve(ctx, credential, q.Desired, deps)
				if resolveErr != nil || state.ResolvedDigest != s.digest(resolved) {
					p.Action = "update"
				}
			}
		}
		if p.Action != "noop" && !contains(r.descriptor.Operations, p.Action) {
			add("OPERATION_NOT_ALLOWED")
		}
		if q.Intent != "delete" {
			p.Diagnostics = append(p.Diagnostics, validate(root(r.descriptor.Fields), q.Desired, "", true, check)...)
			if q.Intent == "adopt" && (hasRef || sensitiveValue(root(r.descriptor.Fields), q.Desired) || s.digest(q.Desired) != s.digest(actual.Value)) {
				add("ADOPTION_MISMATCH")
			}
			if len(p.Diagnostics) == 0 && !hasRef {
				for _, diagnostic := range r.handler.Validate(ctx, actor, q.Address, q.Desired) {
					if diagnostic.Level != "error" || !diagnosticCode.MatchString(diagnostic.Code) || !diagnosticField(r.descriptor.Fields, diagnostic.Path) {
						add("INVALID_PRODUCT_DIAGNOSTIC")
						continue
					}
					p.Diagnostics = append(p.Diagnostics, diagnostic)
				}
			}
		}
		if len(p.Diagnostics) == 0 {
			deps := map[string]string{}
			for _, dep := range q.Dependencies {
				deps[dep] = by[dep].OperationID
			}
			exp := time.Now().Add(s.limits.PlanTTL)
			end, _ := s.operationExpiry(q.OperationID)
			if end.Before(exp) {
				exp = end
			}
			c := claims{System: s.SystemID(), Actor: actor, Resource: s.digest(q), Schema: p.SchemaDigest, Revision: string(rev), Actual: s.digest(actual), Action: p.Action, Dependencies: deps, Expires: exp.UnixNano()}
			p.Permission = s.sign(c)
		}
		planned[q.Address] = p
	}
	out := make([]d.Planned, 0, len(resources))
	for _, q := range resources {
		out = append(out, planned[q.Address])
	}
	return out, nil
}
func (s *Service) resolve(ctx context.Context, credential string, v any, deps map[string]string) (any, error) {
	if ref, ok := reference(v); ok {
		a, k, ok := splitRef(ref)
		if !ok || deps[a] == "" {
			return nil, d.ErrInvalid
		}
		if _, _, err := s.reg(ctx, credential, a, false); err != nil {
			return nil, err
		}
		var snap d.Snapshot
		rev, err := s.get(ctx, stateKey(a), &snap)
		if err != nil {
			return nil, err
		}
		if rev == "" || snap.Pending != "" || snap.Deleted || snap.OperationID != deps[a] {
			return nil, d.ErrConflict
		}
		value, ok := snap.Outputs[k]
		if !ok {
			return nil, d.ErrConflict
		}
		return value, nil
	}
	switch x := v.(type) {
	case map[string]any:
		out := map[string]any{}
		for k, y := range x {
			z, err := s.resolve(ctx, credential, y, deps)
			if err != nil {
				return nil, err
			}
			out[k] = z
		}
		return out, nil
	case []any:
		out := make([]any, len(x))
		for i, y := range x {
			z, err := s.resolve(ctx, credential, y, deps)
			if err != nil {
				return nil, err
			}
			out[i] = z
		}
		return out, nil
	default:
		return v, nil
	}
}
func (s *Service) Apply(ctx context.Context, credential string, q d.ApplyRequest) (d.Receipt, error) {
	c, err := s.verify(q.Permission)
	if err != nil {
		return d.Receipt{}, err
	}
	res := q.Resource
	r, actor, err := s.reg(ctx, credential, res.Address, true)
	if err != nil {
		return d.Receipt{}, err
	}
	if _, fresh := s.operationExpiry(res.OperationID); !fresh || c.Actor != actor || c.Resource != s.digest(res) || c.Schema != r.descriptor.SchemaDigest {
		return d.Receipt{}, d.ErrConflict
	}
	fingerprint := s.digest(res)
	var old operation
	orev, err := s.get(ctx, opKey(res.OperationID), &old)
	if err != nil {
		return d.Receipt{}, err
	}
	if orev != "" {
		if old.Fingerprint != fingerprint {
			return d.Receipt{}, d.ErrConflict
		}
		return old.Receipt, nil
	}
	var state d.Snapshot
	rev, err := s.get(ctx, stateKey(res.Address), &state)
	if err != nil {
		return d.Receipt{}, err
	}
	if string(rev) != c.Revision || state.Pending != "" {
		return d.Receipt{}, d.ErrConflict
	}
	resolved, err := s.resolve(ctx, credential, res.Desired, c.Dependencies)
	if err != nil {
		return d.Receipt{}, err
	}
	desired, ok := resolved.(map[string]any)
	if !ok && res.Intent != "delete" {
		return d.Receipt{}, d.ErrInvalid
	}
	if res.Intent != "delete" && (len(validate(root(r.descriptor.Fields), desired, "", false, nil)) > 0 || len(r.handler.Validate(ctx, actor, res.Address, desired)) > 0) {
		return d.Receipt{}, d.ErrInvalid
	}
	actual, readErr := r.handler.Read(ctx, actor, res.Address)
	if readErr != nil {
		return d.Receipt{}, d.ErrUnavailable
	}
	if c.Actual != s.digest(actual) {
		return d.Receipt{}, d.ErrConflict
	}
	if c.Action == "noop" {
		if !actual.Exists || state.ResolvedDigest != s.digest(desired) ||
			s.digest(state.Value) != s.digest(redact(root(r.descriptor.Fields), actual.Value)) {
			return d.Receipt{}, d.ErrConflict
		}
	}
	receipt := d.Receipt{OperationID: res.OperationID, Address: res.Address, Status: "unknown"}
	op := operation{Receipt: receipt, Fingerprint: fingerprint}
	// A receipt precedes the reservation; interruption is conservative.
	oprev, err := s.put(ctx, opKey(res.OperationID), op, "", s.limits.ReceiptTTL)
	if err != nil {
		return d.Receipt{}, err
	}
	finish := func(status string, snap *d.Snapshot) (d.Receipt, error) {
		receipt.Status = status
		receipt.Snapshot = snap
		op.Receipt = receipt
		if _, err := s.put(ctx, opKey(res.OperationID), op, oprev, s.limits.ReceiptTTL); err != nil {
			return d.Receipt{OperationID: res.OperationID, Address: res.Address, Status: "unknown"}, d.ErrUnknown
		}
		return receipt, nil
	}
	previous := state
	state.Address = res.Address
	state.Pending = res.OperationID
	pending, err := s.put(ctx, stateKey(res.Address), state, rev, 0)
	if errors.Is(err, d.ErrConflict) {
		return finish("rejected", nil)
	}
	if err != nil {
		return receipt, d.ErrUnknown
	}
	fileID, fileSetID := previous.FileID, previous.FileSetID
	safeValue := map[string]any{}
	if res.Intent != "delete" {
		safeValue = redact(root(r.descriptor.Fields), desired).(map[string]any)
		if c.Action != "noop" {
			body, _ := json.Marshal(safeValue)
			fileID, fileSetID, err = s.save(ctx, credential, r.descriptor.Access.WriteGroup, hash(res.OperationID), body)
			if err != nil {
				return receipt, d.ErrUnknown
			}
		}
	}
	candidate := d.Snapshot{Address: res.Address, OperationID: res.OperationID, FileID: fileID, FileSetID: fileSetID, Digest: s.digest(res.Desired), ResolvedDigest: s.digest(desired), Value: safeValue}
	if c.Action == "delete" {
		candidate = d.Snapshot{Address: res.Address, OperationID: res.OperationID, Deleted: true}
	}
	state.PendingCandidate = &candidate
	state.PendingAction = c.Action
	pending, err = s.put(ctx, stateKey(res.Address), state, pending, 0)
	if err != nil {
		return receipt, d.ErrUnknown
	}
	var outputs map[string]any
	if c.Action == "noop" {
		outputs = previous.Outputs
	} else if c.Action == "adopt" {
		actual, e := r.handler.Read(ctx, actor, res.Address)
		if e != nil || !actual.Exists || s.digest(actual.Value) != s.digest(desired) {
			return receipt, d.ErrUnknown
		}
		outputs = actual.Outputs
	} else {
		outputs, err = r.handler.Apply(ctx, d.Change{Address: res.Address, OperationID: res.OperationID, Principal: actor, Action: c.Action, Desired: desired, Actual: actual})
		if errors.Is(err, d.ErrRejected) {
			if _, e := s.put(ctx, stateKey(res.Address), previous, pending, 0); e != nil {
				return receipt, d.ErrUnknown
			}
			return finish("rejected", nil)
		}
		if err != nil {
			return receipt, d.ErrUnknown
		}
	}
	if outputs == nil {
		outputs = map[string]any{}
	}
	if c.Action != "delete" && len(validate(root(r.descriptor.Outputs), outputs, "", false, nil)) > 0 {
		return receipt, d.ErrUnknown
	}
	next := candidate
	next.Outputs = outputs
	if c.Action == "delete" {
		next = d.Snapshot{Address: res.Address, OperationID: res.OperationID, Deleted: true}
	}
	newrev, err := s.put(ctx, stateKey(res.Address), next, pending, 0)
	if err != nil {
		return receipt, d.ErrUnknown
	}
	next.Revision = string(newrev)
	return finish("succeeded", &next)
}

// NewOperationID returns a time-bounded, unpredictable identifier.
func NewOperationID() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return strconv.FormatInt(time.Now().UnixNano(), 10) + "-" + hex.EncodeToString(b), nil
}

// Reconcile is a product-local operation, never an RPC method. The product
// must establish the outcome from its own durable records.
func (s *Service) Reconcile(ctx context.Context, credential, address, operationID string) (d.Receipt, error) {
	r, actor, err := s.reg(ctx, credential, address, true)
	if err != nil {
		return d.Receipt{}, err
	}
	h, ok := r.handler.(d.Reconciler)
	if !ok {
		return d.Receipt{}, d.ErrInvalid
	}
	var state d.Snapshot
	rev, err := s.get(ctx, stateKey(address), &state)
	if err != nil {
		return d.Receipt{}, err
	}
	if rev == "" || state.Pending != operationID || !validOperationID(operationID) {
		return d.Receipt{}, d.ErrConflict
	}
	result, err := h.Reconcile(ctx, actor, address, operationID)
	if err != nil || result.Status == "unknown" {
		return d.Receipt{OperationID: operationID, Address: address, Status: "unknown"}, d.ErrUnknown
	}
	receipt := d.Receipt{OperationID: operationID, Address: address, Status: result.Status}
	var next d.Snapshot
	switch result.Status {
	case "rejected":
		next = state
		next.Pending = ""
		next.PendingCandidate = nil
		next.PendingAction = ""
	case "succeeded":
		if state.PendingCandidate == nil {
			return receipt, d.ErrUnknown
		}
		next = *state.PendingCandidate
		if !next.Deleted {
			if result.Outputs == nil {
				result.Outputs = map[string]any{}
			}
			if len(validate(root(r.descriptor.Outputs), result.Outputs, "", false, nil)) > 0 {
				return receipt, d.ErrUnknown
			}
			next.Outputs = result.Outputs
		}
	default:
		return receipt, d.ErrInvalid
	}
	n, err := s.put(ctx, stateKey(address), next, rev, 0)
	if err != nil {
		return receipt, d.ErrUnknown
	}
	if result.Status == "succeeded" {
		next.Revision = string(n)
		receipt.Snapshot = &next
	}
	var op operation
	or, err := s.get(ctx, opKey(operationID), &op)
	if err != nil {
		return receipt, d.ErrUnknown
	}
	if or != "" {
		if op.Receipt.Address != address || op.Receipt.Status != "unknown" {
			return receipt, d.ErrConflict
		}
		op.Receipt = receipt
		if _, err = s.put(ctx, opKey(operationID), op, or, s.limits.ReceiptTTL); err != nil {
			return receipt, d.ErrUnknown
		}
	}
	return receipt, nil
}
