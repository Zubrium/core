// Command core-shards operates an explicitly configured Core sharding endpoint.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"

	"github.com/Zubrium/core/v3/presentation/lib/handlers"
)

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("core-shards", flag.ContinueOnError)
	endpoint := flags.String("endpoint", "", "Core operator HTTPS origin")
	credential := flags.String("credential-env", "", "environment variable containing a Core credential")
	timeout := flags.Duration("timeout", 0, "request timeout")
	loopback := flags.Bool("allow-insecure-loopback", false, "allow HTTP to a literal loopback address")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() < 1 || *endpoint == "" || *credential == "" || *timeout <= 0 {
		return errors.New("endpoint, credential-env, timeout and command are required")
	}
	base, err := url.Parse(*endpoint)
	if err != nil || base.Host == "" || base.User != nil || base.RawQuery != "" || base.Fragment != "" || base.Path != "" && base.Path != "/" {
		return errors.New("invalid endpoint")
	}
	ip := net.ParseIP(base.Hostname())
	if base.Scheme != "https" && !(base.Scheme == "http" && *loopback && ip != nil && ip.IsLoopback()) {
		return errors.New("HTTPS required")
	}
	secret := os.Getenv(*credential)
	if secret == "" || strings.ContainsAny(secret, " \t\r\n") {
		return errors.New("credential environment variable is missing or invalid")
	}
	command := flags.Arg(0)
	sub := flag.NewFlagSet(command, flag.ContinueOnError)
	var path, method string
	var body []byte
	query := url.Values{}
	switch command {
	case "audit":
		limit := sub.Int("limit", 0, "page size (1-100)")
		at := sub.Int64("at-us", 0, "previous page final timestamp")
		id := sub.String("id", "", "previous page final event ID")
		if err = sub.Parse(flags.Args()[1:]); err != nil {
			return err
		}
		if sub.NArg() != 0 || *limit < 1 || *limit > 100 || (*at == 0) != (*id == "") {
			return errors.New("invalid audit page")
		}
		query.Set("limit", fmt.Sprint(*limit))
		if *at != 0 {
			query.Set("at_us", fmt.Sprint(*at))
			query.Set("id", *id)
		}
		path, method = "/core/sharding/audit", http.MethodGet
	case "shards", "resources", "balancing", "pools", "pause", "resume":
		if flags.NArg() != 1 {
			return fmt.Errorf("%s takes no arguments", command)
		}
		method, path = http.MethodGet, "/core/sharding/"+command
		switch command {
		case "pools":
			path = "/core/sharding/coordinator-pools"
		case "pause", "resume":
			path, method = "/core/sharding/balancing", http.MethodPost
			body, err = json.Marshal(map[string]bool{"enabled": command == "resume"})
			if err != nil {
				return err
			}
		}
	case "register", "drain", "detach":
		id := sub.String("id", "", "prepared shard ID")
		if err = sub.Parse(flags.Args()[1:]); err != nil {
			return err
		}
		if sub.NArg() != 0 || *id == "" {
			return errors.New("id required")
		}
		body, err = json.Marshal(map[string]string{"id": *id, "action": command})
		if err != nil {
			return err
		}
		path, method = "/core/sharding/shards", http.MethodPost
	case "placement":
		module := sub.String("module", "", "module ID")
		ns := sub.String("namespace", "", "namespace")
		if err = sub.Parse(flags.Args()[1:]); err != nil {
			return err
		}
		if sub.NArg() != 0 || *module == "" || *ns == "" {
			return errors.New("module and namespace required")
		}
		path = "/core/sharding/placement"
		method = http.MethodGet
		query.Set("module", *module)
		query.Set("namespace", *ns)
	case "status":
		id := sub.String("id", "", "migration ID")
		if err = sub.Parse(flags.Args()[1:]); err != nil {
			return err
		}
		if sub.NArg() != 0 || *id == "" {
			return errors.New("id required")
		}
		path = "/core/sharding/migration"
		method = http.MethodGet
		query.Set("id", *id)
	case "migrate":
		module := sub.String("module", "", "module ID")
		ns := sub.String("namespace", "", "namespace")
		part := sub.Uint("partition", ^uint(0), "partition ID")
		gen := sub.Int64("generation", 0, "expected map generation")
		source := sub.String("source", "", "source shard")
		target := sub.String("target", "", "target shard")
		key := sub.String("idempotency-key", "", "stable request key")
		if err = sub.Parse(flags.Args()[1:]); err != nil {
			return err
		}
		if sub.NArg() != 0 || *module == "" || *ns == "" || *part > 65535 || *gen <= 0 || *source == "" || *target == "" || *source == *target || *key == "" {
			return errors.New("all migration fields are required")
		}
		body, err = json.Marshal(handlers.MigrationRequest{Module: *module, Namespace: *ns, Partition: uint32(*part), Generation: *gen, Source: *source, Target: *target, IdempotencyKey: *key})
		if err != nil {
			return err
		}
		path = "/core/sharding/migrations"
		method = http.MethodPost
	default:
		return errors.New("command must be audit, shards, register, drain, detach, placement, status, migrate, resources, balancing, pause, resume or pools")
	}
	base.Path = path
	base.RawQuery = query.Encode()
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, base.String(), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+secret)
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
	}
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, err := client.Do(req)
	if err != nil {
		return errors.New("Core request failed")
	}
	defer res.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(res.Body, 1<<20+1))
	if err != nil || len(payload) > 1<<20 {
		return errors.New("invalid Core response size")
	}
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("Core returned HTTP %d", res.StatusCode)
	}
	if !json.Valid(payload) {
		return errors.New("invalid Core JSON response")
	}
	_, err = out.Write(append(bytes.TrimSpace(payload), '\n'))
	return err
}
