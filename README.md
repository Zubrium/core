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
`infrastructure/postgres/migrations`. PostgreSQL deployments require separate
runtime and migration credentials and the `zubrium_core_runtime` role.
SQLite and filesystem deployments require dedicated local storage paths.

The module requires the Go version declared in `go.mod`.

## Documentation

- [Core architecture](spec/SPEC-core-architecture.md)
- [Module data](spec/SPEC-module-data.md)
- [Local storage](spec/SPEC-local-storage-target.md)
- [Database operations](docs/CORE-OPERATIONS.md)

Run unit tests with `go test ./...`. PostgreSQL and S3 integration tests require
explicit disposable resources and the environment variables documented by the tests.
The PostgreSQL Atlas migrations are embedded from `infrastructure/postgres/migrations`.
The SQLite schema is embedded from `infrastructure/sqlite/schema.sql`.
