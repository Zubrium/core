## Context

Publication and cancellation share the bus lock, while subscribers can consume
their channels independently of that lock.

## Decision

Use a non-blocking receive loop on overflow. The lock excludes other senders
and cancellation until the full-clear marker has been queued.
