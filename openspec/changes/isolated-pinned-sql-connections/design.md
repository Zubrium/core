## Decision

Use a separate bounded resource manager for pinned connections. Acquire normal
SQL admission for each statement, result set or transaction on a pinned
connection. The physical pool must accommodate both budgets and the PostgreSQL
listener. Release the pinned permit after the physical connection is released.

## Failure handling

A failed physical acquisition releases its permit. Queue deadlines, cancellation
and shutdown follow the existing resource manager semantics. The change does
not establish the cause of the earlier endurance errors.
