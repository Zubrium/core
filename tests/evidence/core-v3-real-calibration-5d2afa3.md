# Real storage calibration and hot keys on 5d2afa3

GitHub [real storage calibration](https://github.com/Zubrium/core/actions/runs/53309830159) used PostgreSQL/MinIO, SQLite/MinIO, MariaDB/FS and MariaDB/MinIO on separate hosted runners. Each stage was 120 seconds, Balanced, 24 resource slots, 48 SQL connections, 16 pinned connections. These are shared host measurements, not physical MultiNode results. The workflow failed at the first unsustainable stage for each backend.

| Backend | Offered RPS | Successful RPS | p95 ms | p99 ms | Error rate | Stage |
|---|---:|---:|---:|---:|---:|---|
| mariadb-fs | 100 | 99.99 | 10 | 17 | 0.0000% | PASS |
| mariadb-fs | 300 | 299.86 | 12 | 20 | 0.0000% | PASS |
| mariadb-fs | 450 | 449.42 | 14 | 23 | 0.0000% | PASS |
| mariadb-fs | 600 | 594.74 | 20 | 58 | 0.0000% | PASS |
| mariadb-fs | 900 | 755.62 | 234 | 470 | 11.7386% | FAIL |
| mariadb-minio | 100 | 99.99 | 13 | 23 | 0.0000% | PASS |
| mariadb-minio | 300 | 299.76 | 18 | 30 | 0.0000% | PASS |
| mariadb-minio | 450 | 448.99 | 27 | 53 | 0.0000% | PASS |
| mariadb-minio | 600 | 568.14 | 222 | 397 | 1.4577% | FAIL |
| postgres-minio | 100 | 99.99 | 11 | 19 | 0.0000% | PASS |
| postgres-minio | 300 | 299.92 | 12 | 21 | 0.0000% | PASS |
| postgres-minio | 450 | 449.60 | 14 | 25 | 0.0000% | PASS |
| postgres-minio | 600 | 599.12 | 16 | 29 | 0.0000% | PASS |
| postgres-minio | 900 | 854.92 | 127 | 371 | 2.3179% | FAIL |
| sqlite-minio | 100 | 100.00 | 7 | 9 | 0.0000% | PASS |
| sqlite-minio | 300 | 299.92 | 8 | 11 | 0.0000% | PASS |
| sqlite-minio | 450 | 449.61 | 10 | 19 | 0.0000% | PASS |
| sqlite-minio | 600 | 598.53 | 19 | 42 | 0.0000% | PASS |
| sqlite-minio | 900 | 773.58 | 220 | 358 | 11.3624% | FAIL |

## SQLite hot key and shard isolation

Extended `TestSQLiteShardScaling` passed 18/18 cells (1/2/4/8/16/32 logical shards, uniform/hot-group/hot-key). Each cell verified all 4096 CAS updates; eight workers, one shared SSD, GOMAXPROCS=2. Conflicts are retried and final values verified. This is not a physical scaling measurement. Temporary test directories were absent after completion.

| Shards | Shape | Updates/s | p50 µs | p95 µs | p99 µs | CAS conflicts |
|---:|---|---:|---:|---:|---:|---:|
| 1 | uniform | 4044.1 | 1869 | 2355 | 3314 | 0 |
| 1 | hot-group | 3838.2 | 1865 | 2884 | 6073 | 0 |
| 1 | hot-key | 1917.2 | 521 | 758 | 975 | 15184 |
| 2 | uniform | 6193.6 | 1232 | 1691 | 2104 | 0 |
| 2 | hot-group | 4142.6 | 1881 | 2188 | 2496 | 0 |
| 2 | hot-key | 1867.8 | 526 | 797 | 1060 | 15465 |
| 4 | uniform | 6183.4 | 1250 | 1602 | 2214 | 0 |
| 4 | hot-group | 4107.8 | 1900 | 2214 | 2569 | 0 |
| 4 | hot-key | 1907.1 | 522 | 753 | 1054 | 14556 |
| 8 | uniform | 6213.6 | 1225 | 1689 | 2221 | 0 |
| 8 | hot-group | 4047.5 | 1908 | 2282 | 3054 | 0 |
| 8 | hot-key | 1877.9 | 522 | 763 | 1109 | 15093 |
| 16 | uniform | 6085.2 | 1229 | 1709 | 2148 | 0 |
| 16 | hot-group | 4145.4 | 1896 | 2204 | 2413 | 0 |
| 16 | hot-key | 1874.8 | 523 | 778 | 1089 | 14584 |
| 32 | uniform | 6047.7 | 1273 | 1718 | 2190 | 0 |
| 32 | hot-group | 4199.7 | 1859 | 2195 | 2440 | 0 |
| 32 | hot-key | 1895.9 | 514 | 767 | 1049 | 15409 |

Hot-key log SHA-256: `2ffff9ddbb6193ce340cb157dfef46f07d75c6b027240a394d5e773c7a607dd7`.

```sh
CORE_SQLITE_SCALE_EXTENDED=1 GOMAXPROCS=2 python3 tests/run.py e2e --package ./presentation/lib/handlers --run '^TestSQLiteShardScaling$' --verbose
```

Peak and endurance on real storage are separate runs; a short passing stage does not establish sustained capacity.
