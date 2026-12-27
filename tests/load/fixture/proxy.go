//go:build core_load_harness && core_test_sources

package fixture

import (
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"sync"
	"sync/atomic"
	"time"
)

type faultProxy struct {
	listener        net.Listener
	target, address string
	mu              sync.Mutex
	blocked, closed bool
	conns           map[net.Conn]struct{}
}

func newFaultProxy(raw string) (*faultProxy, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return nil, errors.New("invalid SQL proxy target")
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &faultProxy{listener: listener, target: u.Host, address: listener.Addr().String(), conns: make(map[net.Conn]struct{})}
	go p.serve()
	return p, nil
}

func (p *faultProxy) rewrite(raw string) string {
	u, _ := url.Parse(raw)
	u.Host = p.address
	return u.String()
}

func (p *faultProxy) serve() {
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}
		go p.forward(client)
	}
}

func (p *faultProxy) forward(client net.Conn) {
	defer client.Close()
	p.mu.Lock()
	blocked := p.blocked || p.closed
	p.mu.Unlock()
	if blocked {
		return
	}
	server, err := net.Dial("tcp", p.target)
	if err != nil {
		return
	}
	defer server.Close()
	p.mu.Lock()
	if p.blocked || p.closed {
		p.mu.Unlock()
		return
	}
	p.conns[client], p.conns[server] = struct{}{}, struct{}{}
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		delete(p.conns, client)
		delete(p.conns, server)
		p.mu.Unlock()
	}()
	done := make(chan struct{})
	go func() { _, _ = io.Copy(server, client); _ = server.Close(); close(done) }()
	_, _ = io.Copy(client, server)
	_ = client.Close()
	<-done
}

func (p *faultProxy) block(blocked bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.blocked = blocked
	if blocked {
		for conn := range p.conns {
			_ = conn.Close()
		}
	}
}

func (p *faultProxy) close() {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	p.block(true)
	_ = p.listener.Close()
}

const putDelay = 150 * time.Millisecond

type s3FaultProxy struct {
	slow    atomic.Bool
	delayed atomic.Uint64
	server  *httptest.Server
	blocked atomic.Bool
}

func newS3FaultProxy(raw string) (*s3FaultProxy, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, err
	}
	p := &s3FaultProxy{}
	proxy := httputil.NewSingleHostReverseProxy(u)
	p.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if p.blocked.Load() {
			http.Error(w, "disposable S3 outage", http.StatusServiceUnavailable)
			return
		}
		if r.Method == http.MethodPut && p.slow.Load() {
			select {
			case <-r.Context().Done():
				return
			case <-time.After(putDelay):
				p.delayed.Add(1)
			}
		}
		proxy.ServeHTTP(w, r)
	}))
	return p, nil
}
func (p *s3FaultProxy) url() string { return p.server.URL }
func (p *s3FaultProxy) close()      { p.server.Close() }
