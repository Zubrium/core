# Configuration RPC v1

The transport is JSON-RPC 2.0 over POST /rpc on the dedicated mTLS listener.
A single Bearer Core credential identifies the current principal. Cookies,
redirects, batch requests and unrecognized fields are rejected. Limits and
TLS settings are explicit startup configuration.

Methods are describe, read, plan and apply. Every request names system_id.
Describe returns system_id and resources keyed by type. Each resource contains
its JSON Schema, HCL mapping, typed outputs, operations and schema_digest.
Read requires source (actual, configuration or operation) and an address or
operation_id as appropriate. Actual is read through the product handler.
Configuration is the last confirmed snapshot. Operation is a bounded receipt.

Plan takes resources with address (type.name), desired, dependencies and
operation_id. References use an object containing only $ref with value
type.name.output. The graph must be acyclic. Plan returns per-resource
changes, diagnostics, schema_digest, expected_revision and an expiring
permission. A permission binds the system, principal, address, operation ID,
desired digest, dependencies, revision and schema. No product mutation occurs.

Apply takes one planned resource and its permission. Core verifies current
access, schema and revision, resolves confirmed outputs, validates the
resolved input, reserves the resource with CAS, calls the product, and
activates the new snapshot only on confirmed success. Unknown effects remain
blocked. Reusing an operation ID with different content fails. Expired
permissions cannot start work even when their receipt has expired.

Product handlers own Read, Validate and Apply and must return safe diagnostics.
Sensitive values are supplied in memory and never stored in configuration
snapshots or returned in diagnostics. A keyed digest detects changes to them.
