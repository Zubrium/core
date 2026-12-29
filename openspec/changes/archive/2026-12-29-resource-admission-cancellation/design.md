## Context

The resource manager schedules bounded priority lanes. A caller may be canceled while waiting for the mutex or while a permit is being handed off.

## Decisions

Store the request context and monotonic deadline with each queued waiter. Dispatch removes canceled or expired waiters before assigning permits. The caller rechecks cancellation and the deadline before accepting a grant, releasing any assigned permit when necessary. Queue capacity and timeout errors wrap the existing overload sentinel; SQL admission preserves the cause.

## Risks

A deadline racing with a grant can reject a request conservatively. No work has been submitted at this point. Existing leases remain releasable after shutdown.
