## Why

A partial startup must not retain resources after a later shard fails.

## What Changes

Exercise startup rollback and a corrected restart using disposable SQLite files.

## Impact

No public API or data format changes.
