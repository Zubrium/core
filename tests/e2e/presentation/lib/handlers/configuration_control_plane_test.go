//go:build core_test_sources

package handlers

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	app "github.com/Zubrium/core/v3/application/configuration"
	d "github.com/Zubrium/core/v3/domain/configuration"
	hostconfig "github.com/Zubrium/core/v3/presentation/lib/config"
)

type configurationTestProduct struct {
	mu     sync.Mutex
	values map[string]map[string]any
	calls  int
}

func (p *configurationTestProduct) Read(_ context.Context, _, a string) (d.Actual, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	v, ok := p.values[a]
	return d.Actual{Exists: ok, Value: v, Outputs: map[string]any{"id": a}}, nil
}
func (p *configurationTestProduct) Validate(_ context.Context, _, _ string, _ map[string]any) []d.Diagnostic {
	return nil
}
func (p *configurationTestProduct) Apply(_ context.Context, c d.Change) (map[string]any, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	p.values[c.Address] = c.Desired
	return map[string]any{"id": c.Address}, nil
}
func configurationTLS(t *testing.T) (*tls.Config, *tls.Config) {
	t.Helper()
	key := func() *ecdsa.PrivateKey {
		k, e := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if e != nil {
			t.Fatal(e)
		}
		return k
	}
	now := time.Now()
	caKey := key()
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	caDER, e := x509.CreateCertificate(rand.Reader, ca, ca, &caKey.PublicKey, caKey)
	if e != nil {
		t.Fatal(e)
	}
	caCert, e := x509.ParseCertificate(caDER)
	if e != nil {
		t.Fatal(e)
	}
	pool := x509.NewCertPool()
	pool.AddCert(caCert)
	leaf := func(n int64, usage x509.ExtKeyUsage) tls.Certificate {
		k := key()
		template := &x509.Certificate{SerialNumber: big.NewInt(n), NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}}
		der, e := x509.CreateCertificate(rand.Reader, template, caCert, &k.PublicKey, caKey)
		if e != nil {
			t.Fatal(e)
		}
		return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: k}
	}
	return &tls.Config{MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: pool, Certificates: []tls.Certificate{leaf(2, x509.ExtKeyUsageServerAuth)}},
		&tls.Config{MinVersion: tls.VersionTLS13, RootCAs: pool, Certificates: []tls.Certificate{leaf(3, x509.ExtKeyUsageClientAuth)}}
}
func TestConfigurationControlPlaneSQLite(t *testing.T) {
	root := t.TempDir()
	if e := os.Chmod(root, 0700); e != nil {
		t.Fatal(e)
	}
	objects := filepath.Join(root, "objects")
	if e := os.Mkdir(objects, 0700); e != nil {
		t.Fatal(e)
	}
	cfg := localStorageRuntimeConfig(filepath.Join(root, "core.db"), hostconfig.ObjectStoreConfig{Type: "fs", Directory: objects})
	ctx := context.Background()
	rt, token, e := startTestRuntime(ctx, cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer rt.Close()
	plane, e := rt.Configuration(ConfigurationOptions{SystemID: "system", SigningKey: []byte(strings.Repeat("k", 32)), PlanTTL: time.Minute, ReceiptTTL: time.Hour, MaxResources: 10})
	if e != nil {
		t.Fatal(e)
	}
	product := &configurationTestProduct{values: map[string]map[string]any{}}
	desc := d.Descriptor{Type: "thing", Fields: map[string]d.Field{"name": {Type: "string", Required: true}}, Outputs: map[string]d.Field{"id": {Type: "string", Required: true}}, Operations: []string{"create", "update"}, Access: d.Access{ReadGroup: "content", WriteGroup: "content"}}
	desc.JSONSchema, e = app.SchemaFor(desc.Fields)
	if e != nil {
		t.Fatal(e)
	}
	if e = plane.Register(desc, product); e != nil {
		t.Fatal(e)
	}
	serverTLS, clientTLS := configurationTLS(t)
	listener := ConfigurationListener{Address: "127.0.0.1:0", TLS: serverTLS, MaxRequestBytes: 1 << 20, ReadHeaderTimeout: time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second, IdleTimeout: time.Second, MaxHeaderBytes: 8192}
	addr, _, e := plane.Start(ctx, listener)
	if e != nil {
		t.Fatal(e)
	}
	if e = plane.Register(desc, product); e == nil {
		t.Fatal("registration after start")
	}
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: clientTLS}, Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	call := func(method string, params map[string]any, out any) {
		t.Helper()
		params["system_id"] = "system"
		body, e := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": "1", "method": method, "params": params})
		if e != nil {
			t.Fatal(e)
		}
		req, e := http.NewRequestWithContext(ctx, "POST", "https://"+addr.String()+"/rpc", bytes.NewReader(body))
		if e != nil {
			t.Fatal(e)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, e := client.Do(req)
		if e != nil {
			t.Fatal(e)
		}
		defer resp.Body.Close()
		var reply struct {
			Result json.RawMessage `json:"result"`
			Error  json.RawMessage `json:"error"`
		}
		if resp.StatusCode != 200 || json.NewDecoder(resp.Body).Decode(&reply) != nil || len(reply.Error) > 0 {
			t.Fatalf("%s failed, HTTP %d", method, resp.StatusCode)
		}
		if e = json.Unmarshal(reply.Result, out); e != nil {
			t.Fatal(e)
		}
	}
	var descResult d.Description
	call("describe", map[string]any{}, &descResult)
	if descResult.Resources["thing"].SchemaDigest == "" {
		t.Fatal("missing schema")
	}
	id, e := app.NewOperationID()
	if e != nil {
		t.Fatal(e)
	}
	resource := d.Resource{Address: "thing.one", OperationID: id, Intent: "manage", Desired: map[string]any{"name": "test"}, Dependencies: []string{}}
	var plans []d.Planned
	call("plan", map[string]any{"resources": []d.Resource{resource}}, &plans)
	if len(plans) != 1 || plans[0].Permission == "" {
		t.Fatal("missing plan permission")
	}
	var receipt d.Receipt
	call("apply", map[string]any{"apply": d.ApplyRequest{Resource: resource, Permission: plans[0].Permission}}, &receipt)
	if receipt.Status != "succeeded" || receipt.Snapshot.FileID == "" {
		t.Fatal("apply did not activate file")
	}
	call("apply", map[string]any{"apply": d.ApplyRequest{Resource: resource, Permission: plans[0].Permission}}, &receipt)
	if product.calls != 1 {
		t.Fatal("duplicate product effect")
	}
	var result d.ReadResult
	call("read", map[string]any{"read": d.ReadRequest{Source: "operation", OperationID: id}}, &result)
	if result.Operation.Status != "succeeded" {
		t.Fatal("missing receipt")
	}
	call("read", map[string]any{"read": d.ReadRequest{Source: "configuration", Address: resource.Address}}, &result)
	if result.Configuration.FileID != receipt.Snapshot.FileID {
		t.Fatal("active configuration mismatch")
	}
}
