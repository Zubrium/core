# Shard startup rollback

| Input | Expected | Result |
|---|---|---|
| System and first SQLite shard open, second path is a directory | Startup fails at the second shard | PASS |
| Acquire system, first-shard and object-store locks after failure | All locks available | PASS |
| Correct the second shard path and restart | Runtime starts and closes | PASS |

`GOFLAGS=-race python3 tests/run.py e2e --package ./presentation/handlers --run '^TestShardStartupFailureReleasesResources$' --verbose`
passed 1/1 using a new temporary directory. This verifies lock release and
restart for the SQLite configuration. Server-pool rollback requires separate
acceptance.
