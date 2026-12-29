## Purpose

Определяет действующие требования и границы контракта «Local SQLite and filesystem deployment».

## Детальные требования

### Local SQLite and filesystem deployment

This document defines local deployment constraints. The target shared contracts
are [SPEC-database.md](../database/spec.md) and
[SPEC-object-storage.md](../object-storage/spec.md). Runtime support for each
combination must be proved by the acceptance suite.

#### Resource ownership

Core selects the database and object store independently and requires explicit
configuration. SQLite and FS use separate exclusive process locks on their
configured resources. They require a local filesystem with reliable locking,
atomic publication and directory synchronization. Shared network filesystems
and multiple processes on the same local resource are unsupported.

SQLite requires an absolute database path, a private existing parent directory,
explicit connection limits and busy timeout. Use WAL, foreign keys and durable
writes. FS requires a pre-existing private non-symlink root. Reject conflicting
backend settings. Do not silently create or adopt an incompatible database.

#### Offline backup and restore

SQLite backup and restore require exclusive access to the configured resources
and a new private destination. Verify integrity, foreign keys, migration
history, schema fingerprint and revision allocation. Never overwrite an
existing destination. A backup contains database data only.

For FS, keep Core stopped throughout the paired database and object-directory
snapshot. Restore the directory into a new private root before restoring the
database. Verify the restored file records. For S3, use the provider's
backup and retention procedure. Do not combine snapshots from different
shutdown windows.

#### Acceptance

Test local lock contention, startup rejection, crash recovery, backup and
restore, filesystem path and permission checks, object publication and
cancellation. Use only disposable resources. The common contract suite must
also run with each supported server database and object backend.

## Requirements

### Requirement: Local SQLite and filesystem deployment

Система MUST обеспечивать следующее поведение: Эксклюзивное владение предотвращает одновременную запись. Полный контракт и ограничения приведены в разделе «Детальные требования».

#### Scenario: Проверка контракта

- **WHEN** Второй процесс пытается открыть локальный ресурс
- **THEN** Эксклюзивное владение предотвращает одновременную запись
