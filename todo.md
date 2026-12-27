# Core — active checks

The old standalone checklist referenced the former CDN checkout and its QA
scripts. Current contracts live in [spec](docs/spec), and executable checks live in
[tests](tests). Run the commands in [README](README.md).

- [ ] Review scenario coverage against the current Core contracts when behavior changes.
- [ ] Run the explicitly configured real-S3 CI job before a deployment that requires real-S3 evidence.
- [ ] Trace SQLite/MinIO tail latency with queue, SQL and storage timing before recommending 80 sustained RPS.
- [ ] Verify delayed storage and cross-process invalidation after reconnect independently of the recovery probes.
