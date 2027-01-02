# PostgreSQL FS endurance and paired diagnostics

[Core capacity 53302612916](https://github.com/Zubrium/core/actions/runs/53302612916)
used runtime `5d2afa3`, 24 SQL slots, 16 pinned connections, 48 connections,
interactive queue 256. The 600/s peak passed. The PostgreSQL FS 480/s
endurance failed; it stopped after 6,741 of 7,200 steady seconds.

| Samples | Success/s | Errors | p95 / p99 ms | Gate |
|---:|---:|---:|---:|---|
| 3,159,022 | 468.55 | 445 (0.0141%) | 108 / 446 | FAIL: latency and 30 s error burst |

The last counters reported 482 interactive, 6 background and 7 pinned
interactive admission rejections; these are internal events, not HTTP error
counts. Runtime errors and critical rejections were zero. Runner load
average ranged 2.37–9.25 on four logical CPUs. These data identify admission
pressure but do not establish its sole cause. The unmodified gate was retained.

[Paired 53313084987](https://github.com/Zubrium/core/actions/runs/53313084987)
confirmed a PostgreSQL/MinIO p99 regression against RC6 at 400/s: round 1
115.875 → 125.699 ms; round 2 131.123 → 171.194 ms. Both had zero errors
or missed operations. [A/A 53316788352](https://github.com/Zubrium/core/actions/runs/53316788352)
compared identical runtime code on the same runner: p95 32.748 → 23.040 ms,
p99 174.188 → 176.138 ms. This demonstrates host variability but does not
invalidate the failed A/B gate. The general SQL admission path was restored
to the RC6 observation path; writer event translation now lives only in the
SQLite writer observer. The cause of the A/B regression remains unproven.
Repeat paired and full endurance checks on the next candidate.
