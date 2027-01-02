# Zubrium Core

Independent Go library for persistence, identity and access, file storage,
module records, cache and durable coordination.

The public lifecycle and capabilities are in `presentation/lib`. Domain models and
ports live in `domain`, use cases in `application`, and storage adapters in
`infrastructure`. Product modules communicate with Core through the host's
typed operation bus. The host owns composition and product HTTP transport. Core owns the dedicated mTLS configuration RPC listener.

## Integration

This checkout tracks [Core v3 development](openspec/specs/core-v3/spec.md). Use only disposable data until the new storage format and offline transfer are verified.

Import `github.com/Zubrium/core/v3/presentation/lib` and start the runtime with
`presentation.Start(ctx, config)`. The host supplies an explicit
`RuntimeConfig` and closes the returned runtime on shutdown.

Core supports PostgreSQL or SQLite and S3 or filesystem object storage.
PostgreSQL and SQLite use embedded Atlas migration histories in
`migrations/history/`. MariaDB has a schema baseline only. PostgreSQL deployments require separate
runtime and migration credentials and the `zubrium_core_runtime` role.
SQLite and filesystem deployments require dedicated local storage paths.

The module requires the Go version declared in `go.mod`.

## Documentation

[Zubrium Core documentation](https://zubrium.github.io/core/) · [Build the site locally](docs/DOCUMENTATION.md)

- [Repository layout](openspec/specs/repository-layout/spec.md)
- [Core architecture](openspec/specs/core-architecture/spec.md)
- [Module data](openspec/specs/module-data/spec.md)
- [Local storage](openspec/specs/local-storage-target/spec.md)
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
See [Atlas migrations](docs/ATLAS-MIGRATIONS.md) for generation, verification
and the clean-baseline deployment boundary.
