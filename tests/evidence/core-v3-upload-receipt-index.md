# Upload receipt lookup and endurance diagnosis

The [previous endurance run](https://github.com/Zubrium/core/actions/runs/53302612916)
on 5d2afa3 completed the SQLite/FS measurement window but missed the SLO:
457.32 successful operations/s at 480 offered, p95 425 ms, p99 1829 ms,
305 errors. Ten-minute slices rose from p95 10 ms in the first slice to
1766 ms in the last; successful rate fell as the run progressed.

The file deletion/recovery statement filters uploads.requests by object_id.
The previous SQLite and PostgreSQL histories lacked an index on that column.
SQLite EXPLAIN showed a scan before the index. The new regression seeds
10,000 retained receipts, checks an indexed SEARCH for the actual update,
and verifies the matching receipt remains marked deleted. This establishes
the lookup cost defect, not that it was the sole cause of the endurance
regression. Repeat the full workload before making a capacity claim.

Atlas v1.3.0 generated the index from the logical schema for PostgreSQL and
SQLite. The PostgreSQL community projection also proposes the already
documented sequence-default change; it is excluded from this migration.
MariaDB already has the foreign-key index. Atlas validation passed for 3/3
histories. Local Go test, vet, build, unit, lint and strict OpenSpec validation
passed; the targeted SQLite regression passed 1/1.

The [admission calibration](https://github.com/Zubrium/core/actions/runs/53318971283)
used the earlier schema and is not endurance acceptance. At 32 SQL slots,
16 pinned connections and 64 pool connections, the four 60-second
480/600 RPS rounds passed their gates. The same was true at 8 and 16 slots;
12 slots failed one of four rounds. At 24 slots all four passed with larger
tail latency. Recheck the new schema under sustained load.
