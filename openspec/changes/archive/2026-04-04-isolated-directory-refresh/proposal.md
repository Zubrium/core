## Why

A failed namespace refresh previously prevented unrelated namespaces from
refreshing during a directory-wide maintenance pass.

## What Changes

Refresh each namespace independently and return the collected failures.
Stop when the caller cancels the context. A failed namespace retains its
previous verified snapshot.

## Impact

Callers requiring all namespaces still receive an error if any refresh fails.
No ownership validation is relaxed.
