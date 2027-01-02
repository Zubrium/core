## Why

File deletion updates upload receipts by object ID. Without a referencing-column
index, SQLite and PostgreSQL may scan the growing receipt history on every
delete. The two-hour SQLite workload showed increasing tail latency as history
grew. Avoid this unbounded lookup cost without changing receipt retention.

## What changes

Add an Atlas-managed index on the upload receipt object ID for SQLite and
PostgreSQL. MariaDB already has the foreign-key index. Preserve existing
published migrations and idempotency records.

## Impact

Upload recovery and file deletion use the indexed lookup. Existing receipts and
their semantics remain unchanged.
