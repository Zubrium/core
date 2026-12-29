// Package measurementhttp transports partial routing activity over mutually
// authenticated TLS. It is an internal adapter and is never registered on a
// public listener by Core.
package measurementhttp

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/Zubrium/core/v3/application/balancing"
	"github.com/Zubrium/core/v3/application/measurements"
)

var ErrTransport = errors.New("activity transport failed")

type window struct {
	From time.Time `json:"from"`
	To   time.Time `json:"to"`
}
type entry struct {
	Partition measurements.Partition `json:"partition"`
	Requests  float64                `json:"requests"`
	Latency   float64                `json:"latency"`
}
type response struct {
	Participant measurements.Participant `json:"participant"`
	Window      window                   `json:"window"`
	Entries     []entry                  `json:"entries"`
}

func decode(body io.Reader, limit int64, value any) error {
	data, err := io.ReadAll(io.LimitReader(body, limit+1))
	if err != nil || int64(len(data)) > limit {
		return ErrTransport
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if d.Decode(value) != nil || d.Decode(new(any)) != io.EOF {
		return ErrTransport
	}
	return nil
}

// Handler requires a TLS server configured to verify client certificates.
// Allowed contains SHA-256 fingerprints of authorized client leaf certificates.
func Handler(source measurements.ActivitySource, allowed [][32]byte, maxBytes int64, maxSeries, maxConcurrent int) (http.Handler, error) {
	if source == nil || len(allowed) == 0 || maxBytes < 1 || maxBytes > 16<<20 || maxSeries < 1 || maxConcurrent < 1 {
		return nil, ErrTransport
	}
	peers := make(map[[32]byte]bool, len(allowed))
	for _, fingerprint := range allowed {
		peers[fingerprint] = true
	}
	slots := make(chan struct{}, maxConcurrent)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(r.TLS.PeerCertificates) == 0 || !peers[sha256.Sum256(r.TLS.PeerCertificates[0].Raw)] {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			http.Error(w, "activity unavailable", http.StatusServiceUnavailable)
			return
		}
		var request window
		if decode(r.Body, 1024, &request) != nil || request.From.IsZero() || !request.To.After(request.From) {
			http.Error(w, "invalid window", http.StatusBadRequest)
			return
		}
		report, err := source.ReadActivity(r.Context(), request.From, request.To)
		if err != nil || !report.From.Equal(request.From) || !report.To.Equal(request.To) || len(report.Rates.Partitions) > maxSeries {
			http.Error(w, "activity unavailable", http.StatusServiceUnavailable)
			return
		}
		if _, err = measurements.MergeActivity(request.From, request.To, []measurements.Participant{report.Participant}, []measurements.ActivityReport{report}); err != nil {
			http.Error(w, "activity unavailable", http.StatusServiceUnavailable)
			return
		}
		out := response{Participant: report.Participant, Window: request, Entries: make([]entry, 0, len(report.Rates.Partitions))}
		for p, v := range report.Rates.Partitions {
			out.Entries = append(out.Entries, entry{p, v[balancing.Requests], v[balancing.Latency]})
		}
		body, err := json.Marshal(out)
		if err != nil || int64(len(body)) > maxBytes {
			http.Error(w, "activity unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(body)
	}), nil
}

type ClientConfig struct {
	Endpoint, ServerName string
	Roots                *x509.CertPool
	Certificate          tls.Certificate
	Timeout              time.Duration
	MaxBytes             int64
	MaxSeries            int // Required by NewClient for activity reports only.
	MaxConnections       int
}

type Client struct {
	endpoint  string
	client    *http.Client
	transport *http.Transport
	maxBytes  int64
	maxSeries int
}

func NewClient(cfg ClientConfig) (*Client, error) {
	if cfg.MaxSeries < 1 {
		return nil, ErrTransport
	}
	return newClient(cfg)
}

func newClient(cfg ClientConfig) (*Client, error) {
	u, err := url.Parse(cfg.Endpoint)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		cfg.ServerName == "" || cfg.Roots == nil || len(cfg.Certificate.Certificate) == 0 || cfg.Timeout <= 0 ||
		cfg.MaxBytes < 1 || cfg.MaxBytes > 16<<20 || cfg.MaxConnections < 1 {
		return nil, ErrTransport
	}
	tr := &http.Transport{
		Proxy: nil, DialContext: (&net.Dialer{Timeout: cfg.Timeout}).DialContext,
		TLSClientConfig:     &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: cfg.Roots.Clone(), ServerName: cfg.ServerName, Certificates: []tls.Certificate{cfg.Certificate}},
		TLSHandshakeTimeout: cfg.Timeout, ResponseHeaderTimeout: cfg.Timeout,
		MaxConnsPerHost: cfg.MaxConnections, MaxResponseHeaderBytes: cfg.MaxBytes,
		DisableKeepAlives: true,
	}
	client := &http.Client{Transport: tr, Timeout: cfg.Timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return &Client{endpoint: u.String(), client: client, transport: tr, maxBytes: cfg.MaxBytes, maxSeries: cfg.MaxSeries}, nil
}

func (c *Client) Close() {
	if c != nil && c.transport != nil {
		c.transport.CloseIdleConnections()
	}
}

func (c *Client) ReadActivity(ctx context.Context, from, to time.Time) (measurements.ActivityReport, error) {
	if c == nil || c.client == nil || ctx == nil || from.IsZero() || !to.After(from) {
		return measurements.ActivityReport{}, ErrTransport
	}
	body, err := json.Marshal(window{from, to})
	if err != nil {
		return measurements.ActivityReport{}, ErrTransport
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return measurements.ActivityReport{}, ErrTransport
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return measurements.ActivityReport{}, ctx.Err()
		}
		return measurements.ActivityReport{}, ErrTransport
	}
	defer res.Body.Close()
	var out response
	if res.StatusCode != http.StatusOK || decode(res.Body, c.maxBytes, &out) != nil || !out.Window.From.Equal(from) || !out.Window.To.Equal(to) ||
		out.Entries == nil || len(out.Entries) > c.maxSeries || out.Participant.ID == "" || out.Participant.Incarnation == "" {
		return measurements.ActivityReport{}, ErrTransport
	}
	rates := measurements.ActivityRates{Shards: make(map[string]balancing.Vector), Partitions: make(map[measurements.Partition]balancing.Vector)}
	for _, e := range out.Entries {
		if _, exists := rates.Partitions[e.Partition]; exists {
			return measurements.ActivityReport{}, ErrTransport
		}
		var v balancing.Vector
		v[balancing.Requests], v[balancing.Latency] = e.Requests, e.Latency
		rates.Partitions[e.Partition] = v
		shard := rates.Shards[e.Partition.Shard]
		shard[balancing.Requests] += e.Requests
		shard[balancing.Latency] += e.Latency
		rates.Shards[e.Partition.Shard] = shard
	}
	report := measurements.ActivityReport{Participant: out.Participant, From: from, To: to, Rates: rates}
	if _, err = measurements.MergeActivity(from, to, []measurements.Participant{out.Participant}, []measurements.ActivityReport{report}); err != nil {
		return measurements.ActivityReport{}, ErrTransport
	}
	return report, nil
}

var _ measurements.ActivitySource = (*Client)(nil)
