## Why

A replica pool opening under a mutex prevents canceled readers and shutdown
from making progress when the endpoint is unavailable.

## What Changes

Coalesce lazy pool opening without holding the registry mutex across I/O.
Honor each waiting caller's cancellation, cancel opening on shutdown, and close
partially opened pools before shutdown completes.

## Impact

Replica reads retain their existing consistency and primary admission rules.
