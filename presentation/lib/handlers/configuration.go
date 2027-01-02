package handlers

import (
	"bytes"
	"context"
	"crypto/sha256"

	"encoding/hex"
	"encoding/json"

	"net"
	"time"

	"sync"

	app "github.com/Zubrium/core/v3/application/configuration"
	appdata "github.com/Zubrium/core/v3/application/data"
	"github.com/Zubrium/core/v3/domain/access"
	d "github.com/Zubrium/core/v3/domain/configuration"
	"github.com/Zubrium/core/v3/domain/files"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/google/uuid"

	"github.com/Zubrium/core/v3/presentation/rpc"
)

type ConfigurationDescriptor = d.Descriptor
type ConfigurationField = d.Field
type ConfigurationAccess = d.Access
type ConfigurationHandler = d.Handler
type ConfigurationActual = d.Actual
type ConfigurationChange = d.Change
type ConfigurationDiagnostic = d.Diagnostic
type ConfigurationReceipt = d.Receipt
type ConfigurationReconciler = d.Reconciler
type ConfigurationReconciliation = d.Reconciliation

var ErrConfigurationRejected = d.ErrRejected

type ConfigurationOptions struct {
	SystemID     string
	SigningKey   []byte
	PlanTTL      time.Duration
	ReceiptTTL   time.Duration
	MaxResources int
}
type ConfigurationListener = rpc.ListenerConfig
type Configuration struct {
	mu      sync.Mutex
	runtime *Runtime
	service *app.Service
	server  *rpc.Server

	started bool
	stopped bool
	invalid bool
}

func (r *Runtime) Configuration(o ConfigurationOptions) (*Configuration, error) {
	if r == nil {
		return nil, ErrUnavailable
	}
	r.closeMu.Lock()
	defer r.closeMu.Unlock()
	if err := r.valid(); err != nil || r.closed {
		return nil, ErrUnavailable
	}
	r.configurationMu.Lock()
	defer r.configurationMu.Unlock()
	if r.configuration != nil {
		return nil, ErrDuplicate
	}
	placement := topology.Placement{Strategy: topology.Single, Partitions: 1}
	desc := appdata.ModuleDataDescriptor{ModuleID: "core-configuration", Namespaces: []appdata.ModuleDataNamespace{
		{Name: "state", Mode: appdata.StoragePersistent, Placement: placement, ScopeTypes: []string{"resource"}},
		{Name: "operations", Mode: appdata.StoragePersistent, Placement: placement, ScopeTypes: []string{"operation"}},
	}}
	store, err := appdata.NewStore(r.moduleDataRepository, r.moduleDataMemory, desc, r.moduleDataLimits)
	if err != nil {
		return nil, err
	}
	auth := func(ctx context.Context, token, group string, write bool) (string, error) {
		session, actor, err := r.authenticatePrincipal(ctx, token)
		_ = session
		if err != nil {
			return "", d.ErrDenied
		}
		if group != "" {
			level := access.LevelRead
			if write {
				level = access.LevelWrite
			}
			if err = r.identities.RequireGroupLevel(ctx, actor, group, level); err != nil {
				return "", d.ErrDenied
			}
		}
		return actor.ID, nil
	}
	save := func(ctx context.Context, token, group, key string, body []byte) (string, string, error) {
		session, _, err := r.authenticatePrincipal(ctx, token)
		if err != nil {
			return "", "", d.ErrDenied
		}
		set, err := r.createManagedFileSet(ctx, session, "core-configuration", key, group)
		if err != nil {
			return "", "", err
		}
		sum := sha256.Sum256(body)
		fileID, err := r.createFileVerified(ctx, files.Critical, session, uuid.NewSHA1(uuid.NameSpaceOID, []byte("core-configuration:"+key)).String(), []string{group}, nil, "application/json", int64(len(body)), hex.EncodeToString(sum[:]), bytes.NewReader(body))
		if err != nil {
			return "", "", err
		}
		if _, err = r.addFileToManagedSet(ctx, session, set.ID, fileID, set.Revision); err != nil {
			return "", "", err
		}
		return fileID, set.ID, nil
	}
	svc, err := app.New(store, auth, save, app.Limits{SystemID: o.SystemID, SigningKey: o.SigningKey, PlanTTL: o.PlanTTL, ReceiptTTL: o.ReceiptTTL, MaxResources: o.MaxResources})
	if err != nil {
		return nil, err
	}
	c := &Configuration{runtime: r, service: svc}
	r.configuration = c
	return c, nil
}
func (c *Configuration) Register(desc d.Descriptor, h d.Handler) error {
	if c == nil {
		return d.ErrInvalid
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started || c.stopped {
		return d.ErrInvalid
	}
	if err := c.service.Register(desc, h); err != nil {
		c.invalid = true
		return err
	}
	return nil
}

// Start freezes registration and starts the dedicated mTLS RPC listener.
func (c *Configuration) Start(ctx context.Context, o ConfigurationListener) (net.Addr, <-chan error, error) {
	if c == nil {
		return nil, nil, d.ErrInvalid
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started || c.stopped || c.invalid {
		return nil, nil, d.ErrInvalid
	}
	srv, addr, done, err := rpc.Start(ctx, o, c.dispatch)
	if err != nil {
		return nil, nil, err
	}
	if err := c.service.Freeze(); err != nil {
		_ = srv.Shutdown(ctx)
		return nil, nil, err
	}
	c.server = srv
	c.started = true
	return addr, done, nil
}
func (c *Configuration) shutdown(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.server != nil {
		if err := c.server.Shutdown(ctx); err != nil {
			return err
		}
	}
	c.stopped = true
	return nil
}

type rpcParams struct {
	SystemID  string          `json:"system_id"`
	Read      *d.ReadRequest  `json:"read,omitempty"`
	Resources []d.Resource    `json:"resources,omitempty"`
	Apply     *d.ApplyRequest `json:"apply,omitempty"`
}

func (c *Configuration) dispatch(ctx context.Context, credential, method string, raw json.RawMessage) (any, error) {
	var p rpcParams
	if !rpc.Decode(raw, &p) || p.SystemID != c.service.SystemID() {
		return nil, d.ErrInvalid
	}
	switch method {
	case "describe":
		if p.Read != nil || p.Resources != nil || p.Apply != nil {
			return nil, d.ErrInvalid
		}
		return c.service.Describe(ctx, credential)
	case "read":
		if p.Read == nil || p.Resources != nil || p.Apply != nil {
			return nil, d.ErrInvalid
		}
		return c.service.Read(ctx, credential, *p.Read)
	case "plan":
		if p.Read != nil || p.Apply != nil {
			return nil, d.ErrInvalid
		}
		return c.service.Plan(ctx, credential, p.Resources)
	case "apply":
		if p.Apply == nil || p.Read != nil || p.Resources != nil {
			return nil, d.ErrInvalid
		}
		return c.service.Apply(ctx, credential, *p.Apply)
	default:
		return nil, d.ErrInvalid
	}
}

// Reconcile is called by the product after checking its durable operation
// records. No remote caller can assert an outcome.
func (c *Configuration) Reconcile(ctx context.Context, credential, address, operationID string) (d.Receipt, error) {
	if c == nil {
		return d.Receipt{}, d.ErrInvalid
	}
	return c.service.Reconcile(ctx, credential, address, operationID)
}

func ConfigurationSchema(fields map[string]d.Field) (json.RawMessage, error) {
	return app.SchemaFor(fields)
}
