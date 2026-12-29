## Purpose

Определяет действующие требования и границы контракта «Unified object storage».

## Детальные требования

### Unified object storage

#### Status and ownership

Target contract for Core's S3 and filesystem refactoring. Database selection
and object storage selection are independent. Core alone owns object access.
The domain port lives in `domain/storage`; `infrastructure/storage` implements
it through the `s3` and `fs` subpackages with shared stream validation and error mapping.
The `lock` subpackage owns exclusive local resource locks. Runtime
owns initialization, privacy checks and shutdown. Application owns
authorization, upload/staging policy, checksums and durable reconciliation.
No consumer receives a storage client, filesystem path or bucket credential.

#### Port and behavior

The domain port provides Put, Read, ReadRange, Delete, RequirePrivate and
Close. Put accepts a canonical Core UUID, a stream, declared size and content
type. It creates an immutable object atomically, never overwrites it, and
returns a common conflict on an existing key. Read returns a closable stream.
ReadRange uses zero-based offset and length; reject negative values, zero
length and overflow. A start outside the object is a range error. A range
ending past EOF returns the remaining bytes. Missing objects return a common
not-found error. Delete of a missing object succeeds. All operations honor
context cancellation, including stream reads where supported.

No partial object is visible. Verify exact declared size before publication.
For streaming inputs, validate the full declared length before making the
final key visible. A multipart upload may defer completion until validation.
Temporary data must be private and bounded by explicit resource limits.
The Core upload workflow verifies SHA-256 before marking metadata ready.
Metadata in the Core database is authoritative. Replayed requests are
reconciled by the workflow using size and digest; an uncertain Put result
must be resolved before retry or deletion. A successful response is not a
substitute for durable metadata state.

#### Backend requirements

FS confines all access to a pre-existing private root, rejects symlinks and
traversal, writes private temporary files and publishes without replacement.
Sync file contents and directory entries according to the supported local
filesystem contract. Retain the exclusive process lock for the resource.
Cleanup only recognized, owned temporary entries after checking age and
active operations. Preserve unknown files.

S3 requires a private bucket and atomic conditional creation for both single
and multipart uploads. Check the actual server capabilities before enabling
writes; reject unsupported servers. Do not emulate atomic creation with
HEAD followed by PUT. Bound multipart size and concurrency explicitly, abort
failed uploads and reconcile uncertain completion. Avoid exposing provider
errors or credentials. Verify privacy at startup; never make objects public.
Read and validate the bucket policy in addition to the provider's public
status and ACL. S3-compatible servers may report a private status for an
anonymous Allow. Accept Allow statements only for explicit AWS account or IAM
identity principals. Reject wildcard, NotPrincipal, ambiguous or unreadable
policies. Grant the Core identity `s3:GetBucketPolicy` for this check.

#### Selection and transfer

Require an explicit `s3` or `fs` selection and reject conflicting settings.
There is no automatic failover or dual write. Provide a separate explicit
operator transfer command that copies into a new private destination, verifies
size and SHA-256 for each object against authoritative Core metadata, reports
results and preserves the source. Require a consistent offline snapshot or
quiesced writes; never switch configuration automatically. Reject destination
conflicts unless identical content has been independently verified by the
transfer workflow. Keep secrets out of reports.

#### Acceptance

Run the same contract suite against FS and a real disposable S3-compatible
server. Cover concurrent create, immutable reads, exact size, empty objects,
range boundaries, not-found, cancellation, lost acknowledgements, checksum
mismatch, privacy, restart, cleanup, multipart abort and injected outages.
Verify upload, staged files, authorization and cache behavior through Core
capabilities for every database/object-store combination. Record throughput,
latency, resource usage and errors on comparable workloads.

## Requirements

### Requirement: Unified object storage

Система MUST обеспечивать следующее поведение: Незавершённый объект не выдаётся как готовый файл. Полный контракт и ограничения приведены в разделе «Детальные требования».

#### Scenario: Проверка контракта

- **WHEN** Запись объекта не завершилась успешно
- **THEN** Незавершённый объект не выдаётся как готовый файл
