## Why

A canceled request can acquire a resource permit after waiting for the manager mutex. A queued request can likewise receive a permit after its waiting deadline. Admission needs to honor cancellation and expose the reason for overload.

## What Changes

Check cancellation under the manager lock, reject expired queued requests before granting, and distinguish queue capacity from wait timeout while retaining `errors.Is(ErrOverloaded)` semantics.

## Impact

Resource admission and SQL admission error propagation. No storage schema or configuration changes.
