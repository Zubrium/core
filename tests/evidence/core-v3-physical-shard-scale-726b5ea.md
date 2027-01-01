# Two-device SQLite shard comparison

Runtime `726b5eadee0c`, test-only follow-up. Mac16,12, 10 logical CPUs,
16 GiB RAM. `diskutil list physical` identified internal disk0 and external
USB disk4. The test verified distinct filesystem IDs 16777234 and 16777240.
Catalog and shard A reside on the internal device, shard B on the external
one. CPU and memory are shared. This is a MultiDisk experiment on one host.

Run `19dbd8f465a94d9b80e396dae41f26e2` used 16 workers, 80% reads and
20% CAS writes, three alternating 10-second rounds per cell and `GOMAXPROCS=2`.
Every final revision was verified. Fixed-total uses eight connections for
one shard or four per shard for two. Fixed-per-shard uses four per shard.
The catalog has four connections in all cases. Percentiles are histogram
upper bounds. Values below are medians of three rounds.

| Budget | Layout | Operations/s | p95 ms | p99 ms | CPU s | Overflow |
|---|---|---:|---:|---:|---:|---:|
| Total | A | 12932.37 | 5.8 | 7.8 | 17.00 | 0 |
| Total | B | 11009.62 | 6.9 | 8.4 | 13.99 | 0 |
| Total | A+B | 9470.92 | 11.5 | 15.7 | 16.10 | 0 |
| Per shard | A | 12575.84 | 6.0 | 8.6 | 17.14 | 0 |
| Per shard | B | 9391.70 | 7.9 | 11.4 | 13.40 | 0 |
| Per shard | A+B | 12656.34 | 9.6 | 11.6 | 16.97 | 0 |

18/18 cells passed with no operation errors. Both exclusively created roots
were removed and absence was checked. The initial attempt exposed missing
cleanup of SQLite lock files. The test now removes only known run-owned
files after closing the pools. A separate same-device test rejected the
configuration and left no directories. No general scaling factor follows
from these short, shared-CPU measurements. Four and eight independent
physical devices and multi-node SQLite were not tested.

Log SHA-256 `97c0c4c28a11e2a1ced90ea654a124e8d85710b9ecdbec72bb57b4c1fb41b08c`.

```sh
CORE_QA_SHARD_RUN_ID=<unique-32-hex> CORE_QA_SHARD_DISK_A=<new-a-path> CORE_QA_SHARD_DISK_B=<new-b-path> GOMAXPROCS=2 python3 tests/run.py e2e --package ./infrastructure/db/repositories --run '^TestSQLitePhysicalShardScale$' --verbose
```
