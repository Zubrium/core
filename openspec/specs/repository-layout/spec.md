## Purpose

Определяет действующие требования и границы контракта «Core repository layout».

## Детальные требования

### Core repository layout

#### Ownership

The Go module remains `github.com/Zubrium/core/v2`. Domain models and ports live
in `domain/`, use cases in `application/`, adapters in `infrastructure/`, and
the host-facing lifecycle and capabilities in `presentation/`. Consumers
continue to import `github.com/Zubrium/core/v2/presentation`.

#### Package boundaries

- `infrastructure/db` defines the SQL execution interfaces and admission.
  `db/adapters` shares statement and row helpers. Its `postgres`, `sqlite`
  and `mariadb` packages own driver behavior and dialect-specific SQL.
  `db/repositories` implements shared durable operations through the SQL
  interfaces. `db/transfer` owns offline initialization and cross-dialect copy.
  `db/ephemeral` remains process-local.
- `infrastructure/storage` shares stream checks between `fs` and `s3`.
  Exclusive local resource ownership stays in `storage/lock`.
  Cache and identity adapters remain separate.
- `presentation/config` owns host settings, `presentation/bootstrap` opens
  dependencies and `presentation/handlers` serves capability calls.
  The root presentation package is the host entry point. Product code must
  never import a driver or a repository.
- Acceptance requires a build of the public consumer, mirrored tests in the
  packages they exercise and checks for forbidden adapter dependencies.

All persisted schema assets live in `migrations/`. The target logical HCL
source remains grouped under `schema/<group>.hcl`, including `schema/data.hcl`.
The generator outside `migrations/` supplies dialect projections to Atlas.
Only SQL histories and checksums are persisted in `history/<dialect>/`.
Any native HCL needed by Atlas is temporary and run-owned. See
[SPEC-database.md](../database/spec.md) and [SPEC-object-storage.md](../object-storage/spec.md)
for the target contracts. These are implementation targets until acceptance
passes. No Go or Python programs belong in `migrations/`.

#### Source tree

```text
core/
├── domain/
├── application/
├── infrastructure/
│   ├── db/
│   │   ├── adapters/
│   │   │   ├── postgres/
│   │   │   ├── sqlite/
│   │   │   └── mariadb/
│   │   ├── repositories/
│   │   ├── ephemeral/
│   │   └── transfer/
│   ├── cache/
│   ├── identity/
│   └── storage/
│       ├── fs/
│       ├── s3/
│       └── lock/
├── presentation/
│   ├── config/
│   ├── handlers/
│   └── bootstrap/
├── migration_assets.go
├── migrations/
│   ├── atlas.hcl
│   ├── schema/
│   └── history/
├── cmd/
├── docs/
├── tests/
├── go.mod
├── go.sum
├── README.md
└── LICENSE
```

The root `migration_assets.go` embeds Atlas inputs because Go embed patterns
cannot traverse parent directories. Migration directories contain only data.

#### Documentation and tools

The `docs/` directory owns guides, operational documentation, specifications
in `docs/spec/`, the VitePress configuration and theme in `docs/.vitepress/`,
and documentation tooling. Compilable examples live in `docs/examples/`.
The site builder lives in `docs/tools/site/`.
The Atlas schema projector lives in `docs/tools/schema-projector/`.
The documentation's npm manifest and lockfile live in `docs/`.

#### Tests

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
the selected disposable databases and runs both suites. Real S3 requires an explicit disposable environment.

#### Release

Published tags and their migration files remain immutable. Release a verified
Core module, pin it in the CDN and verify the full composition against that
published version. Preserve existing user files and unrelated changes.

## Requirements

### Requirement: Core repository layout

Система MUST обеспечивать следующее поведение: Он использует presentation и не получает доступ к внутренним адаптерам. Полный контракт и ограничения приведены в разделе «Детальные требования».

#### Scenario: Проверка контракта

- **WHEN** Потребитель подключает публичный API Core
- **THEN** Он использует presentation и не получает доступ к внутренним адаптерам
