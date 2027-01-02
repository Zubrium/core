# Admission calibration 53244731866

Commit `65ffd17`, [GitHub Actions run](https://github.com/Zubrium/core/actions/runs/53244731866). Each backend ran six separate 60-second Balanced stages at 600 offered RPS on a shared GitHub runner. The order was 6/12/24 then 24/12/6 resource slots. SQL pool 32, pinned pool 4. PostgreSQL uses a disposable service. S3mock is an emulator.

The workflow completed 4/4 jobs. Job success means evidence was collected, since calibration deliberately continues after a failed gate. Successful RPS is distinct from offered RPS. Latencies are milliseconds. Error percentages use all samples.

| Backend | Round | Slots | Offered RPS | Successful RPS | p95 | p99 | Errors | Error % |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| postgres-fs | a | 12 | 595.743 | 594.917 | 21 | 46 | 49 | 0.139 |
| postgres-fs | a | 24 | 596.263 | 596.094 | 18 | 57 | 10 | 0.028 |
| postgres-fs | a | 6 | 594.120 | 592.450 | 23 | 76 | 99 | 0.281 |
| postgres-fs | b | 12 | 596.469 | 595.594 | 17 | 45 | 52 | 0.147 |
| postgres-fs | b | 24 | 595.119 | 595.119 | 19 | 49 | 0 | 0.000 |
| postgres-fs | b | 6 | 595.501 | 594.237 | 20 | 65 | 75 | 0.212 |
| postgres-s3mock | a | 12 | 597.280 | 596.961 | 16 | 66 | 19 | 0.053 |
| postgres-s3mock | a | 24 | 598.009 | 598.009 | 18 | 62 | 0 | 0.000 |
| postgres-s3mock | a | 6 | 588.847 | 575.634 | 64 | 224 | 395 | 2.244 |
| postgres-s3mock | b | 12 | 596.205 | 595.515 | 18 | 60 | 41 | 0.116 |
| postgres-s3mock | b | 24 | 597.963 | 597.543 | 14 | 36 | 25 | 0.070 |
| postgres-s3mock | b | 6 | 597.521 | 595.906 | 14 | 46 | 96 | 0.270 |
| sqlite-fs | a | 12 | 597.037 | 597.037 | 21 | 61 | 0 | 0.000 |
| sqlite-fs | a | 24 | 597.034 | 597.034 | 24 | 61 | 0 | 0.000 |
| sqlite-fs | a | 6 | 596.214 | 596.214 | 22 | 66 | 0 | 0.000 |
| sqlite-fs | b | 12 | 595.899 | 595.899 | 19 | 62 | 0 | 0.000 |
| sqlite-fs | b | 24 | 595.948 | 595.948 | 22 | 69 | 0 | 0.000 |
| sqlite-fs | b | 6 | 597.225 | 597.225 | 20 | 46 | 0 | 0.000 |
| sqlite-s3mock | a | 12 | 598.372 | 597.918 | 9 | 27 | 27 | 0.076 |
| sqlite-s3mock | a | 24 | 598.253 | 597.983 | 10 | 22 | 16 | 0.045 |
| sqlite-s3mock | a | 6 | 598.559 | 597.380 | 25 | 64 | 70 | 0.197 |
| sqlite-s3mock | b | 12 | 598.618 | 598.230 | 10 | 24 | 23 | 0.065 |
| sqlite-s3mock | b | 24 | 597.939 | 597.384 | 10 | 35 | 33 | 0.093 |
| sqlite-s3mock | b | 6 | 598.724 | 598.623 | 9 | 22 | 6 | 0.017 |

24/24 stages produced summaries. At 24 slots all eight runs stayed within the 0.1% error and latency thresholds. This does not establish 600 successful RPS or a 15-minute or two-hour guarantee. Results share hardware and the generator also consumes CPU. No production resource defaults were changed. Repeat the release gate and fault campaigns before selecting a deployment budget.

Per-stage CPU, peak RSS, per-operation latency, samples, manifests, and harness logs are in the run artifacts. The earlier [release gate](https://github.com/Zubrium/core/actions/runs/53244190530) failed all four peak configurations and skipped endurance.
