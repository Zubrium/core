# SQLite shards on two filesystems

Run `d07b04e84f07362c6d3964b2b76b1f36` used base `7bc20aa` with
test-source SHA-256
`ba8d373631969cbcdd34fcc70dcc883a08a689393b9457fa346b52ee4c51d316`.
The internal filesystem and external SSD reported distinct device IDs
16777233 and 16777240. The catalog and two shards were on the first device,
and two shards on the second. The [preflight](core-v3-physical-sqlite-preflight.txt)
records exact paths and the first attempt's cleanup failure.

| Input | Expected | Observed |
|---|---|---|
| Insert 100 records across four SQLite shards | First page contains seven ordered records | Passed |
| Move partition 2 while paging | Remaining pages preserve all 100 records in order | Passed |
| Close both pools on the second filesystem | Independent read succeeds, complete list fails | Passed |
| Request a partial list | Only partition 3 is missing | Passed |
| Close databases and remove enumerated test files | Both exclusive directories absent | Passed |

`GOFLAGS=-race python3 tests/run.py e2e --package ./infrastructure/db/repositories --run '^TestPhysicalSQLiteShards$' --verbose`
passed 1/1 in 2.74 s with explicit run ID and roots. The test skips without
the run ID. The first attempt's functional assertions passed but cleanup
left five lock files. They were inspected and removed individually, and the
test now removes the known lock files after closing the pools.

The outage is a simulated loss of database access by closing test pools.
It does not physically disconnect a disk, establish replicated SQLite
durability, or validate an independent node or trusted placement authority.

The current test also closes all pools, opens the existing databases without
initialization, reloads the catalog and reads all 100 records after the move.
Run `6b69f1e1b53f74a6128d5e67728451b2` passed 1/1 with the race detector
in 3.71 s. Test-source SHA-256
`a064e0a7a063410bd99e55082e05f1fe2aecbc998bcd86456c5296f13f57ee95`.
Both run directories were independently verified absent.
