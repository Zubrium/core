## Decision

Publish one opening attempt to concurrent callers. Waiters select on their own
context and the attempt's completion. The opening function must honor its
context. Close cancels the attempt and waits for disposal of any late pool.

## Failure behavior

An unsuccessful attempt is shared with current waiters. A later request may
open a new pool. A partially returned pool is closed exactly once.
