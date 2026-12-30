## Why

SQLite invalidation overflow can block the publisher when a reader drains the
buffer between a length check and a receive.

## What Changes

Drain pending notifications with non-blocking receives before sending the
full-clear marker. Add a concurrent reader and publisher regression test.

## Impact

SQLite cache invalidations only. No schema or public API changes.
