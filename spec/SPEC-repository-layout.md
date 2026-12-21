# Core repository layout

## Ownership

The Go module remains `github.com/Zubrium/core`. Domain models and ports live
in `domain/`, use cases in `application/`, adapters in `infrastructure/`, and
the host-facing lifecycle and capabilities in `presentation/`. Consumers
continue to import `github.com/Zubrium/core/presentation`.

All persisted schema assets live in `migrations/`. Native Atlas HCL files
are organized by table group in `schema/<group>/` and by dialect using
`.pg.hcl`, `.lt.hcl` and `.ma.hcl` suffixes. The project configuration
`atlas.hcl` combines these files. SQL histories and checksums live in
`history/<dialect>/`. No Go or Python source belongs in `migrations/`.
Core embeds the Atlas configuration and histories from the module root.
MariaDB is a schema baseline only. See `docs/ATLAS-MIGRATIONS.md` for
verification and deployment.

## Tests

Unit and end-to-end Go test sources live in `tests/unit/` or `tests/e2e/`,
mirroring the production package paths. Load fixtures, benchmarks and their
test harness live in `tests/load/` behind explicit build tags. Tests requiring private package members retain their
original package declarations. The test runner uses a Go build overlay to
compile them in their owning packages without exporting implementation details.
Test sources carry a build constraint so ordinary consumer builds do not
compile them. Shared test support lives in `tests/testsupport/`.

Run `python3 tests/run.py unit`, `python3 tests/run.py lint` and
`python3 tests/run.py e2e`. Unit runs the unit test entries, lint checks
formatting and vets the overlaid packages, and e2e runs the end-to-end entries.
Both test modes include shared test fixtures for compilation. External database
and object-store tests require explicitly provisioned disposable resources;
without them their existing skip conditions remain in effect. CI provisions
PostgreSQL and runs both suites. Real S3 is an explicit manual CI job.

## Release

The next release is `v0.1.0` as requested for the new layout. Existing tags
remain immutable. The CDN pins the new published module and checks its
composition and full build. The earlier tags remain available to existing
consumers.
