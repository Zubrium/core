## Why

SQLite lock rollback does not cover server connection pools.

## What Changes

Verify PostgreSQL pool cleanup and corrected startup against a disposable server.

## Impact

No public API or schema changes.
