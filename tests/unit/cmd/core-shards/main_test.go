//go:build core_test_sources

package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestShardCLITransport(t *testing.T) {
	t.Setenv("CORE_SHARDS_TEST_TOKEN", "secret")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer secret" {
			t.Error("missing credential")
		}
		if r.URL.Path != "/core/sharding/migrations" || r.Method != http.MethodPost {
			t.Errorf("request %s %s", r.Method, r.URL.Path)
		}
		var v map[string]any
		if err := json.NewDecoder(r.Body).Decode(&v); err != nil || v["target"] != "two" || v["partition"] != float64(2) {
			t.Errorf("body %v %v", v, err)
		}
		_, _ = w.Write([]byte(`{"created":true}`))
	}))
	defer server.Close()
	args := []string{"--endpoint", server.URL, "--credential-env", "CORE_SHARDS_TEST_TOKEN", "--timeout", "3s"}
	var out bytes.Buffer
	if err := run(append(args, "placement", "--module", "test", "--namespace", "records"), &out); err == nil {
		t.Fatal("HTTP accepted without opt-in")
	}
	args = append(args, "--allow-insecure-loopback", "migrate", "--module", "test", "--namespace", "records", "--partition", "2", "--generation", "1", "--source", "one", "--target", "two", "--idempotency-key", "move")
	if err := run(args, &out); err != nil || strings.TrimSpace(out.String()) != `{"created":true}` {
		t.Fatalf("output %s %v", out.String(), err)
	}
}

func TestShardCLIDoesNotFollowRedirects(t *testing.T) {
	t.Setenv("CORE_SHARDS_TEST_TOKEN", "secret")
	destination := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("redirect followed") }))
	defer destination.Close()
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, destination.URL, http.StatusTemporaryRedirect)
	}))
	defer origin.Close()
	var out bytes.Buffer
	err := run([]string{"--endpoint", origin.URL, "--credential-env", "CORE_SHARDS_TEST_TOKEN", "--timeout", "3s", "--allow-insecure-loopback", "status", "--id", "move"}, &out)
	if err == nil {
		t.Fatal("redirect accepted")
	}
}

func TestShardCLIPools(t *testing.T) {
	t.Setenv("CORE_SHARDS_TEST_TOKEN", "secret")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/core/sharding/coordinator-pools" || r.Header.Get("Authorization") != "Bearer secret" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		_, _ = w.Write([]byte(`[{"class_id":"core.partition","healthy":true}]`))
	}))
	defer server.Close()
	var out bytes.Buffer
	err := run([]string{"--endpoint", server.URL, "--credential-env", "CORE_SHARDS_TEST_TOKEN", "--timeout", "3s", "--allow-insecure-loopback", "pools"}, &out)
	if err != nil || !json.Valid(out.Bytes()) {
		t.Fatalf("output %s err %v", out.String(), err)
	}
}

func TestBalancingCommands(t *testing.T) {
	t.Setenv("CORE_SHARDS_TEST_TOKEN", "local-fixture")
	for _, tc := range []struct{ command, path, body string }{
		{"resources", "resources", ""}, {"balancing", "balancing", ""},
		{"pause", "balancing", `{"enabled":false}`}, {"resume", "balancing", `{"enabled":true}`},
	} {
		t.Run(tc.command, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				method := http.MethodGet
				if tc.body != "" {
					method = http.MethodPost
				}
				var body bytes.Buffer
				_, err := body.ReadFrom(r.Body)
				if err != nil || r.Method != method || r.URL.Path != "/core/sharding/"+tc.path || body.String() != tc.body {
					t.Errorf("%s %s %s %v", r.Method, r.URL.Path, body.String(), err)
				}
				_, _ = w.Write([]byte("{}"))
			}))
			defer server.Close()
			args := []string{"--endpoint", server.URL, "--credential-env", "CORE_SHARDS_TEST_TOKEN", "--timeout", "3s", "--allow-insecure-loopback", tc.command}
			var out bytes.Buffer
			if err := run(args, &out); err != nil {
				t.Fatal(err)
			}
			if err := run(append(args, "extra"), &out); err == nil {
				t.Fatal("extra argument accepted")
			}
		})
	}
}
