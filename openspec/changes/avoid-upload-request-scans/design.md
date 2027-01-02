## Design

The deletion and recovery paths update uploads.requests by object_id, and
foreign-key deletion may also look up that column. Add a nonunique index to
the referencing column in the dialects that lack one. Use the existing
MariaDB foreign-key index rather than creating a duplicate.

Generate migrations with Atlas from the logical schema and retain all published
history. Verify query plans against a disposable SQLite database with a large
receipt history, and run Atlas history/schema checks for all three dialects.
Measure the workload again; the index alone does not establish a sustained RPS
claim.
