# Zubrium Core

Independent Go library for persistence, identity and access, file storage,
module records, cache and durable coordination.

The public lifecycle and capabilities are in `presentation`. Domain models and
ports live in `domain`, use cases in `application`, and storage adapters in
`infrastructure`. Product modules communicate with Core through the host's
typed operation bus. The host owns composition and HTTP transport.

## Integration

Import `github.com/Zubrium/core/presentation` and start the runtime with
`presentation.Start(ctx, config)`. The host supplies an explicit
`RuntimeConfig` and closes the returned runtime on shutdown.

Core supports PostgreSQL or SQLite and S3 or filesystem object storage.
PostgreSQL schema migrations use the embedded Atlas migration set in
`migrations/postgres/migrations`. PostgreSQL deployments require separate
runtime and migration credentials and the `zubrium_core_runtime` role.
SQLite and filesystem deployments require dedicated local storage paths.

The module requires the Go version declared in `go.mod`.

## Documentation

- [Repository layout](spec/SPEC-repository-layout.md)
- [Core architecture](spec/SPEC-core-architecture.md)
- [Module data](spec/SPEC-module-data.md)
- [Local storage](spec/SPEC-local-storage-target.md)
- [Database operations](docs/CORE-OPERATIONS.md)
- [Load testing](tests/load/README.md)

Run the suites from the module root.

```sh
python3 tests/run.py unit
python3 tests/run.py lint
python3 tests/run.py e2e
go build ./...
```

The runner compiles mirrored test sources in their owning packages using a Go
build overlay. PostgreSQL and real S3 tests require explicit disposable resources
and the environment variables documented by the tests.
The PostgreSQL Atlas migrations are embedded from `migrations/postgres/migrations`.
The SQLite schema is embedded from `migrations/sqlite/schema.sql`.
