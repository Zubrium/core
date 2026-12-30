## Why

Controlled failover on one filesystem does not exercise separate host storage.

## What Changes

Add a native disposable PostgreSQL recovery test across two host filesystems.

## Impact

This smoke test does not certify production fencing or independent nodes.
