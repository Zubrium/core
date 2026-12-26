# Offline persistence operations

Core owns the database and object store. Select each backend explicitly. SQLite
and FS require private local directories and exclusive process ownership.
PostgreSQL and MariaDB require separate migration and runtime identities. For
PostgreSQL provision `zubrium_core_runtime` before initialization. Apply only
the pinned Atlas history described in [Atlas migrations](ATLAS-MIGRATIONS.md).

## Database transfer

Stop all Core instances and writers for both systems. Take a consistent backup
of the source database and object store. Provision a new, empty destination
database with no other users. Never point these commands at an active system.
The operator supplies endpoint JSON through secret environment variables.
Supported shapes are `{"type":"sqlite","path":"/absolute/private/core.db"}`,
`{"type":"postgres","url":"<migration URL>"}` and
`{"type":"mariadb","url":"<migration URL>"}`. The source must have the
current Core format and the destination must use the same format. Persistent
timestamps use microsecond precision across dialects. A source containing
sub-microsecond timestamps is rejected for server destinations without modification.

Initialize the destination without creating an administrator or application
records. The SQLite destination file must not exist and its parent must be
private. Server initialization requires the pinned Atlas executable.

```sh
go run ./cmd/core-db-init -destination-env DESTINATION \
  -atlas "$ATLAS_BINARY" -timeout 5m -confirm-new-offline
# For SQLite use this form instead.
go run ./cmd/core-db-init -destination-env DESTINATION \
  -sqlite-busy-timeout 5s -timeout 5m -confirm-new-offline

go run ./cmd/core-offline -source-env SOURCE -destination-env DESTINATION \
  -mode plan -timeout 30m -confirm-offline
go run ./cmd/core-offline -source-env SOURCE -destination-env DESTINATION \
  -mode copy -timeout 30m -confirm-offline
```

Choose timeouts for the deployment. Inspect the secret-free table counts and
checksums from the plan and copy. A failed copy leaves the destination
quarantined. Keep the source intact and investigate the destination before
provisioning a different empty target. Core startup rejects a quarantined
destination. Switching the configured database is an explicit operator action.

## Object transfer

Supply `OBJECT_DATABASE`, `OBJECT_SOURCE` and `OBJECT_DESTINATION` as
environment variables containing endpoint JSON. The database uses the shape
above. An FS endpoint has `type` set to `fs` and `directory` set to a private
absolute path. An S3 endpoint has `type` set to `s3` and an `s3` object with
`endpoint`, `region`, `bucket`, `access_key`, `secret_key`, `path_style`,
`allow_insecure_http`, `insecure_allowed_hosts`, `multipart_part_bytes`,
`multipart_abort_timeout` and `privacy_policy` as required by the deployment.
Use distinct stores and keep the database and writers offline.

```sh
go run ./cmd/core-object-copy -database-env OBJECT_DATABASE \
  -source-env OBJECT_SOURCE -destination-env OBJECT_DESTINATION \
  -mode plan -timeout 30m -confirm-offline
go run ./cmd/core-object-copy -database-env OBJECT_DATABASE \
  -source-env OBJECT_SOURCE -destination-env OBJECT_DESTINATION \
  -mode copy -timeout 30m -confirm-offline
```

The copy verifies ready objects
against Core metadata and SHA-256. The source remains intact. Inspect the
report before switching storage configuration. Never include endpoint JSON
or credentials in logs or source control.
