# Core Atlas migrations

The desired schema is native Atlas HCL in `migrations/schema/<group>/`.
Each group has separate PostgreSQL (`.pg.hcl`), SQLite (`.lt.hcl`) and
MariaDB (`.ma.hcl`) definitions where applicable. These dialects have
different types, namespaces and constraints. `migrations/atlas.hcl` collects
the files with Atlas `hcl_schema` and `fileset`. There are no Go or Python
programs in `migrations/`.

Each `history/<dialect>/` contains SQL migrations and `atlas.sum`.
PostgreSQL and SQLite are runtime backends. MariaDB is a schema baseline only.
SQLite and MariaDB use a singleton revision counter. MariaDB uses full indexes
where PostgreSQL uses partial indexes and has no PostgreSQL GIN equivalent.

## Verify

Use Atlas v1.3.0. Run from `migrations/` with explicitly provisioned,
disposable PostgreSQL and MariaDB dev databases.

```sh
for dialect in postgres sqlite mariadb; do
  atlas migrate validate --dir "file://$PWD/history/$dialect"
done
atlas schema validate --env schema_sqlite
ZUBRIUM_CORE_ATLAS_DEV_URL="$DISPOSABLE_PG_URL" atlas schema validate --env schema_postgres
ZUBRIUM_CORE_ATLAS_DEV_URL="$DISPOSABLE_MARIA_URL" atlas schema validate --env schema_mariadb
```

CI applies the histories twice and checks schema drift using Atlas.
PostgreSQL sequence and grant management remains in SQL history because
native sequence support requires Atlas Pro. The PostgreSQL HCL omits the
`records.revision` default, which references that sequence. CI expects exactly
that default removal in the Atlas diff and separately verifies the sequence,
default and privileges in `tests/migrations/postgres-sequence.sql`.

## Author changes

Edit the relevant native HCL files, then use `atlas migrate diff <name>` with
`--env schema_sqlite`, `--env schema_mariadb` or `--env schema_postgres` from
`migrations/`. Supply `ZUBRIUM_CORE_ATLAS_DEV_URL` for the server dialects.
Review generated SQL before applying it. For PostgreSQL, remove any generated
revision-default drop and explicitly include required sequence or grant changes.
Use `atlas migrate new <name> --dir file://history/postgres` for SQL-only changes,
then `atlas migrate hash --dir file://history/postgres`. Never edit an applied
migration or its checksum.

## Runtime and existing databases

PostgreSQL applies the embedded Atlas history using the pinned CLI and a
separate migration identity. SQLite runs the embedded history with the Atlas
Go executor in one transaction. Revision history and physical fingerprint
are checked on startup and during offline restore. `OpenExisting` never applies
pending migrations. Neither runtime adopts, resets or converts an old database.
Previous histories are intentionally incompatible with this clean baseline.
Keep existing databases and backups intact and provision a new database when
using the new baseline.
