## Why

One unavailable shard currently stops the periodic shard synchronizer before
it can recover unrelated shards.

## What Changes

Reconcile each catalog record independently, collect per-shard errors and
continue until the context is canceled. Keep catalog failures and placement
verification fail-closed.

## Impact

A failed shard remains unavailable. Other verified shards can be attached or
detached in the same synchronization pass.
