# Core Atlas migrations

The target layout and transition rules are specified in
[SPEC-database.md](../openspec/specs/database/spec.md). Keep logical HCL grouped under
`migrations/schema/<group>.hcl`, including `schema/data.hcl`. The generator outside
`migrations/` supplies native dialect projections to Atlas. Atlas writes SQL
directly to `migrations/history/<dialect>/` and maintains `atlas.sum`.
There is no persistent generated-schema directory. If native HCL files are
needed, use a run-owned temporary directory outside the repository.

## Projection

Each group has one logical HCL file. Column properties are native
expressions encoded as strings, with explicit dialect overrides where needed.
Dialect blocks contain the corresponding constraints and indexes.
`docs/tools/schema-projector` validates and emits Atlas HCL into a new directory
outside `migrations/`. Remove that run-owned directory after use.

Run `go run ./docs/tools/schema-projector -dialect postgres -out "$TEMP_DIR/schema"`
from the repository root, using a new path under a private temporary directory.
Set `ZUBRIUM_CORE_ATLAS_SCHEMA_URL` to its file URL and
`ZUBRIUM_CORE_ATLAS_DEV_URL` to a disposable database URL for the server
dialects. Select `schema_postgres`, `schema_sqlite` or `schema_mariadb`
in Atlas. Never point the development URL at a live database.

## Authoring

Edit the logical schema, regenerate the native views, and review the diff.
Use the pinned Atlas version to produce a migration for each dialect.
Review SQL and add explicit data transformations where required. Check
that applying each history from empty and upgrading from the preceding
supported revision reproduce the desired schema. Validate checksums and
check for drift on disposable databases.

Atlas does not infer safe data transformations. Sequences, grants and
other features not represented by the selected Atlas edition require
reviewed SQL and separate verification. Never edit a published migration
or its checksum. The initial clean baseline is a new installation boundary.
Existing installations require an explicit transfer procedure.

## Runtime

Select only the configured dialect history. Use least-privilege runtime
credentials and a separate migration identity where applicable. Reject
unknown history or schema drift before making changes. Never reset,
adopt or migrate data between backends at startup.
