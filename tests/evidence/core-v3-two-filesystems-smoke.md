# Two-filesystem replica smoke

Run `96783a24fbee4ec09fca345cde9827f4` used base `699aafe` and the opt-in
`TestPhysicalFilesystemReplicaSmoke` source (SHA-256
`afa7ecd94fb599656411d291a84f0e2236e903b2d01ce9c530ca0cb6a2980ffe`).
The host reported a local internal filesystem and an external USB SSD with
separate device IDs `16777233` and `16777240`.

| Input | Expected | Observed |
|---|---|---|
| Write one object with two required FS acknowledgements | Both copies verified | Pass |
| Delete the test object from the first copy | Block-verified read from the second copy | Pass |
| Repair the missing test object | Both copies match original bytes | Pass |
| Remove the run directories | Only the test object removed, directories absent | Pass |

`GOFLAGS=-race python3 tests/run.py e2e --package ./infrastructure/storage --run '^TestPhysicalFilesystemReplicaSmoke$' --verbose`
passed 1/1 with explicit run ID and paths. `python3 tests/run.py lint` passed.
Without the explicit run ID the test skipped, as intended. A preflight manifest
listed the two exclusive directories, temporary tool directory and object key.
All three directories were absent after the run. No remote resources were used.

This verifies Core FS replication, read failover and repair across two observed
filesystems. The test removes one owned object, so it does not demonstrate a
physical disk outage, synchronous database replication, external fencing,
MultiNode durability or the complete trusted measurement gate. Those gates
remain open.
