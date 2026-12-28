# Scheduled workflow start

SQLite acceptance `TestScheduledWorkflowWaitsAndBindsReplay` verifies no claim before the requested instant, replay without a duplicate, a conflict when the schedule changes, and one attempt after the deadline.

Executed `python3 tests/run.py e2e --run TestScheduledWorkflowWaitsAndBindsReplay --verbose`, `go test ./...`, `go vet ./...`, `go build ./...`, and `python3 tests/run.py unit`, `e2e`, `lint`. All passed locally. Server SQL scheduling and per-class admission policy remain separate acceptance work.
