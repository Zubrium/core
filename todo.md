# Core — active checks

The old standalone checklist referenced the former CDN checkout and its QA
scripts. Current contracts live in [OpenSpec](openspec/specs), and executable checks live in
[tests](tests). Run the commands in [README](README.md).

- [ ] Review scenario coverage against the current Core contracts when behavior changes.
- [ ] Run the explicitly configured real-S3 CI job before a deployment that requires real-S3 evidence.
- [ ] Reproduce the SQLite/MinIO two-hour tail on a controlled host with disk telemetry before recommending 80 sustained RPS. [Service timing](docs/CORE-V2-DIAGNOSTICS.md) separates admission, writer, commit and sync but does not identify physical disk latency.
