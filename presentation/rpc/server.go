// Package rpc owns the dedicated, mutually authenticated configuration listener.
package rpc

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	d "github.com/Zubrium/core/v3/domain/configuration"
)

type ListenerConfig struct {
	Address           string
	TLS               *tls.Config
	MaxRequestBytes   int64
	ReadHeaderTimeout time.Duration
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
	MaxHeaderBytes    int
}
type Dispatch func(context.Context, string, string, json.RawMessage) (any, error)
type Server struct {
	mu     sync.Mutex
	server *http.Server
}

func Start(ctx context.Context, o ListenerConfig, dispatch Dispatch) (*Server, net.Addr, <-chan error, error) {
	if ctx == nil || ctx.Err() != nil || dispatch == nil || o.Address == "" || o.TLS == nil || o.TLS.ClientAuth != tls.RequireAndVerifyClientCert || o.TLS.ClientCAs == nil || o.TLS.InsecureSkipVerify || o.TLS.MinVersion < tls.VersionTLS13 || (len(o.TLS.Certificates) == 0 && o.TLS.GetCertificate == nil) ||
		o.MaxRequestBytes <= 0 || o.ReadHeaderTimeout <= 0 || o.ReadTimeout <= 0 || o.WriteTimeout <= 0 || o.IdleTimeout <= 0 || o.MaxHeaderBytes <= 0 {
		return nil, nil, nil, d.ErrInvalid
	}
	ln, err := net.Listen("tcp", o.Address)
	if err != nil {
		return nil, nil, nil, err
	}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { serve(w, r, o.MaxRequestBytes, dispatch) })
	srv := &http.Server{Handler: handler, ReadHeaderTimeout: o.ReadHeaderTimeout, ReadTimeout: o.ReadTimeout, WriteTimeout: o.WriteTimeout, IdleTimeout: o.IdleTimeout, MaxHeaderBytes: o.MaxHeaderBytes}
	done := make(chan error, 1)
	go func() {
		err := srv.Serve(tls.NewListener(ln, o.TLS.Clone()))
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			done <- err
		}
		close(done)
	}()
	return &Server{server: srv}, ln.Addr(), done, nil
}
func (s *Server) Shutdown(ctx context.Context) error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.server.Shutdown(ctx)
}

type request struct {
	Version string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

func Decode(b []byte, v any) bool {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if dec.Decode(v) != nil {
		return false
	}
	var extra any
	return dec.Decode(&extra) == io.EOF
}
func serve(w http.ResponseWriter, r *http.Request, max int64, dispatch Dispatch) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if r.URL.Path != "/rpc" || r.URL.RawQuery != "" || r.Method != http.MethodPost || r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(r.Cookies()) != 0 {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	auth := r.Header.Values("Authorization")
	if len(auth) != 1 || !strings.HasPrefix(auth[0], "Bearer ") || len(auth[0]) <= 7 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, max))
	if err != nil {
		http.Error(w, "invalid request", http.StatusRequestEntityTooLarge)
		return
	}
	var req request
	if !Decode(body, &req) || req.Version != "2.0" || len(req.ID) == 0 || string(req.ID) == "null" {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	result, err := dispatch(r.Context(), strings.TrimPrefix(auth[0], "Bearer "), req.Method, req.Params)
	reply := map[string]any{"jsonrpc": "2.0", "id": req.ID}
	if err != nil {
		code := "UNAVAILABLE"
		switch {
		case errors.Is(err, d.ErrDenied):
			code = "DENIED"
		case errors.Is(err, d.ErrInvalid):
			code = "INVALID"
		case errors.Is(err, d.ErrConflict):
			code = "CONFLICT"
		case errors.Is(err, d.ErrUnknown):
			code = "OUTCOME_UNKNOWN"
		}
		reply["error"] = map[string]any{"code": -32000, "message": code, "data": map[string]string{"code": code}}
	} else {
		reply["result"] = result
	}
	_ = json.NewEncoder(w).Encode(reply)
}
