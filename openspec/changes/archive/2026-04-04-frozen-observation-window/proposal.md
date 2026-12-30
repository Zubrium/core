## Why

Stopped recorders currently expire intact buckets as wall time advances.

## What Changes

Freeze retention at the stop boundary and continue rejecting clock rollback.

## Impact

Live balancing freshness checks remain unchanged.
