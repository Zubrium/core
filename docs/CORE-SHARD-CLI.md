# Core shard operations

The host may mount `Runtime.ShardingHTTP()` on an operator-only TLS listener.
Core does not open a listener. Requests require a Core credential in the
Authorization header. Cookie authentication is rejected. Configure separate
monitoring and balancing groups in the Core runtime before enabling sharding.

The CLI reads the credential from the named environment variable. Supply it
through your secret manager. The endpoint must be an HTTPS origin. Literal
loopback HTTP requires the explicit `--allow-insecure-loopback` flag.

```sh
core-shards --endpoint https://core-ops.example.org --credential-env CORE_OPS_TOKEN --timeout 15s placement --module engine.website --namespace records
core-shards --endpoint https://core-ops.example.org --credential-env CORE_OPS_TOKEN --timeout 15s migrate --module engine.website --namespace records --partition 0 --generation 1 --source shard_a --target shard_b --idempotency-key move-001
core-shards --endpoint https://core-ops.example.org --credential-env CORE_OPS_TOKEN --timeout 15s status --id MIGRATION_ID
```

The migration ID is derived from the request and its idempotency key. Read the
workflow receipt or the authenticated Core migration API for progress. A
repeated request must keep the original fields and idempotency key. An accepted
request is scheduled through Coordinator. It does not imply that the move has
completed.

Use `core-shards ... pools` to inspect local Coordinator pool health. The
operator credential needs read access to the configured Coordinator group.
Failure messages are sanitized by Core. Pool health is local to the runtime
serving the operator endpoint.
