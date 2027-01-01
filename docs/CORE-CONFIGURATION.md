# Configuration control plane

Import the Go library from `github.com/Zubrium/core/v3/presentation/lib`.
Start the Runtime, call `Runtime.Configuration` with an explicit system ID,
stable secret signing key, plan TTL, receipt TTL and resource limit. Register
each descriptor and handler before starting the dedicated mTLS listener.
Use `ConfigurationSchema` to construct the canonical schema for the supported
field mapping. The descriptor must include that schema and the allowed
operations and access groups. Registration errors prevent startup.

The listener requires TLS 1.3, a trusted client CA and a server certificate.
Supply all HTTP limits and timeouts explicitly. Each request also requires a
current Core Bearer credential. The host owns certificate and key rotation.
Core shuts down the listener before closing its storage.

POST `/rpc` accepts JSON-RPC 2.0 with `system_id` in params. Methods are
`describe`, `read`, `plan` and `apply`. Read uses an explicit source
`actual`, `configuration` or `operation`. Plan takes resources containing
address, operation_id, intent, desired and dependencies. Addresses have the
form type.name. References use an object containing only `$ref` with a
type.name.output value. Apply takes one resource and its plan permission.

An operation ID consists of a Unix nanosecond timestamp and 16 random bytes
in hex, separated by a hyphen. Its validity is bounded by the receipt TTL.
Clocks must be synchronized. Permissions bind the principal, system, request,
schema, revision and dependencies. An unknown outcome blocks the resource.
The product may implement ConfigurationReconciler and call the local
Reconcile method after proving the outcome in its own durable records.
The remote API cannot assert an outcome or repeat an unknown effect.

Fields support string, number, boolean, object and list. Object or list of
objects may be marked as HCL blocks. Sensitive inputs are redacted before
snapshot storage and are not included in plan responses. Outputs cannot be
sensitive. The product owns business validation, authorization beyond groups,
transactions and recovery. Configuration does not start Coordinator workers.

Files and ModuleData do not share a transaction with product effects.
Interrupted operations require reconciliation. Candidate and superseded
files remain available for operator-controlled cleanup after reference and
outcome checks. Never delete files belonging to an unresolved operation.
