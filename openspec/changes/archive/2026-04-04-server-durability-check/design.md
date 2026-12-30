The database adapters inspect the primary before each new physical connection
is exposed. This also applies to migration connections and replacement
primaries in non-Standalone profiles. PostgreSQL must have fsync and
full_page_writes enabled and synchronous_commit set to on or remote_apply.
MariaDB must flush InnoDB logs on every commit and, when binary logging is
enabled, sync the binary log on every commit. Standalone retains its existing
behavior. Changes to settings after opening require infrastructure monitoring.
Neither check establishes replication, physical independence or fencing.
