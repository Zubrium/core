# Persistence acceptance plan

This is a target plan, not execution evidence. Record the command, commit,
environment, result and evidence for each case when implemented. A skipped
or mocked real-backend case is not a pass.

## Naming and layout

Verify the active source, packages, logical schema, generated SQL history and
CDN specifications use the `data` group. Check that the logical table remains
scoped and the public ModuleData contract is unchanged. No persistent
generated-schema directory is present. Published releases and historical
evidence remain unchanged.

## Database suite

Run every row on PostgreSQL, SQLite and MariaDB. Denominator 12 × 3 = 36.

| ID | Input | Expected |
| --- | --- | --- |
| DB-01 | Empty database, selected history | Init succeeds and schema matches |
| DB-02 | Unknown revision or altered schema | Startup rejects without changes |
| DB-03 | Existing credential revoked | Persistent and ephemeral sessions fail closed |
| DB-04 | Two updates with the same revision | Exactly one CAS succeeds |
| DB-05 | Delete and recreate a record | Old revision cannot update the new record |
| DB-06 | Batch with one conflicting write | No batch writes commit |
| DB-07 | Cross-namespace access | Access denied |
| DB-08 | Two claimers, one task | One valid lease |
| DB-09 | Expired owner acknowledges after takeover | Stale fencing rejected |
| DB-10 | Completion fails while emitting children | No partial result or children |
| DB-11 | Restart after lost acknowledgement | Durable result reconciled without duplicate effect |
| DB-12 | Upgrade the preceding supported revision | Schema and durable data remain valid |

## Database transfer

Run all six directed pairs of distinct database types. Denominator 6 pairs.
For each pair, transfer a consistent source to an empty destination, compare
canonical data and invariants, then repeat with interruption. The source must
remain unchanged and the incomplete destination must not be activated.
Record successful and interrupted runs separately for each pair.

## Object suite

Run every row on FS and a real disposable S3-compatible service.
Denominator 10 × 2 = 20.

| ID | Input | Expected |
| --- | --- | --- |
| OBJ-01 | Two simultaneous puts of one key | One success, one conflict |
| OBJ-02 | Declared size shorter than input | No visible object |
| OBJ-03 | Declared size longer than input | No visible object |
| OBJ-04 | Range past EOF from valid offset | Remaining bytes returned |
| OBJ-05 | Negative, zero-length or overflowing range | Common range error |
| OBJ-06 | Read missing key | Common not-found error |
| OBJ-07 | Delete missing key | Success |
| OBJ-08 | Cancel upload before publication | No partial object visible |
| OBJ-09 | Lose put acknowledgement | Workflow reconciles by size and SHA-256 |
| OBJ-10 | Public bucket or unsafe directory | Startup rejected |

## Combination suite

Run every row on each of the six database/object-store combinations.
Denominator 6 × 6 = 36.

| ID | Input | Expected |
| --- | --- | --- |
| COM-01 | Authorized upload and read | Bytes and digest match |
| COM-02 | Revoke permission before read | Read denied |
| COM-03 | Staging interrupted and retried | Recovery follows durable state |
| COM-04 | Restart with pending workflow | Valid task resumes or terminates under policy |
| COM-05 | Database unavailable during file commit | No unauthorized access or premature deletion |
| COM-06 | File deletion with cache populated | Subsequent access denied and cache invalidated |

## CDN integration

Denominator 5 scenarios. Run against the published Core version pinned in
CDN, using disposable resources. Expand the backend matrix where a scenario
depends on backend behavior and record the actual expanded denominator.

| ID | Input | Expected |
| --- | --- | --- |
| CDN-01 | Full profile build and startup | All registered capabilities initialize |
| CDN-02 | Admin login and permission revocation | Session transport and access rules hold |
| CDN-03 | Loader upload and Content publication | Data and file references remain valid |
| CDN-04 | Website prerender and Router activation | Durable workflow and CAS succeed |
| CDN-05 | Forms submission and restart | Immutable submission survives recovery |

Record additional scenario denominators for migrations, concurrency, load,
browser flows and failures before running them. Preserve the existing
acceptance matrix and extend it for any uncovered public capability.

## Evidence for run 3xnrwugr

See [verification](../docs/PERSISTENCE-VERIFICATION.md) and the
[resource manifest](evidence/persistence-3xnrwugr-resources.txt).
A partial result does not count as a pass for the entire row.

| Scenarios | Confirmed | Remaining |
| --- | ---: | --- |
| DB-01, DB-02 | 6/6 | Fresh initialization and drift rejection on three databases |
| DB-03 | 3/3 | Both session modes reject revoked credentials on all three databases |
| DB-04 through DB-07 | 12/12 | CAS, ABA, batch rollback and namespace checks on three databases |
| DB-08 through DB-11 | 12/12 | Shared Coordinator contract on three databases |
| DB-12 | 0/3 released predecessors | v1.3.1 requires offline transfer; a synthetic next Atlas revision passed 3/3, including preserved data, restart, drift and transfer-history validation |
| Transfer | 6/6 | All directed pairs copied and verified |
| Interrupted transfer | 6/6 | Source retained and destination quarantined |
| OBJ-01 through OBJ-07 | 14/14 | FS and real MinIO |
| OBJ-08 | 2/2 | Mid-stream cancellation and absence of visible objects on FS and MinIO |
| OBJ-09 | 2/2 | Lost response reconciled using FS and real MinIO; upload and staging use the same helper |
| OBJ-10 | 2/2 | FS rejects unsafe permissions and symlinks; real MinIO anonymous GET succeeds before Core rejects the public policy |
| COM-01, COM-02, COM-06 | 18/18 | Six real combinations |
| COM-03, COM-04 | 12/12 | Interrupted stream and staging publication, and pending-task restart with fencing on all six combinations |
| COM-05 | 6/6 | Injected database unavailability at file commit; pending bytes remain inaccessible and retry succeeds |
| CDN-01 through CDN-05 | Pending | See the CDN report for checks against the published candidate |

## RC6 published-module evidence

The [isolated run](https://github.com/Zubrium/cdn/actions/runs/50946742839)
passed the Core runtime matrix 6/6 under the race detector and the native CDN
matrix 6/6. The earlier transfer and migration results above retain their
original scope. The [full browser run](https://github.com/Zubrium/cdn/actions/runs/50942993982)
and [provider run](https://github.com/Zubrium/cdn/actions/runs/50940533792)
cover the CDN publication and browser scenarios. AWS S3 remains unverified.
