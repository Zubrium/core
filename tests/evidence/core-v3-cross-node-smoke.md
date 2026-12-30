# Cross-node FS and MinIO replica smoke

Run `2a401b8b7a0b43fab370fdcb42abb0f1` used base `f0c28c2` and test source
SHA-256 `2deb6667b97661f0deb0d22491e9a9dd86910db5b9f856bd9ee261aa33147c11`.
The local FS was on the external USB SSD. A separate Linux host ran a new
MinIO container with a private Docker network and volume. Access was through
an SSH tunnel bound to local loopback. No existing container was stopped.

| Input | Expected | Observed |
|---|---|---|
| Write a 61,440-byte object, requiring two copies | FS and S3 acknowledge verified bytes | Pass |
| Delete the test FS object | Read from S3 and repair FS | Pass |
| Delete the test S3 object | Read from FS and repair S3 | Pass |
| Remove resources belonging to this run | Named container, network, volume, directories and tunnel absent | Pass |

`GOFLAGS=-race python3 tests/run.py e2e --package ./infrastructure/storage --run '^TestCrossNodeObjectReplicaSmoke$' --verbose`
passed 1/1 in 8.61 seconds. `python3 tests/run.py lint` passed. The test skips
without an explicit run ID. [Preflight](core-v3-cross-node-preflight.txt)
records resource names and the private IP. Credentials were generated per run
and removed with the isolated directory.

The [first attempt](core-v3-cross-node-first-attempt-preflight.txt) could not
reach the published port through the tunnel. Its resources were removed. The
successful run connected directly to the private container IP through SSH.

This is a small object-level test. It does not demonstrate physical disk or
server failure, database replication and fencing, independent infrastructure
attestation, or complete physical balancing metrics. MultiDisk and MultiNode
release gates remain open.
