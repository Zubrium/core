# Committed child lookup

CORE_TASK_ADDRESS_SCALE=1 python3 tests/run.py e2e --verbose --run '^TestSQLiteCommittedChildAddresses$'

SQLite disposable databases, 4/4 sizes (100, 1000, 10000, 100000). Query plan uses tasks_emission_idempotency_idx on workflow_id, parent_task_id, emission_key. Same suite with GOFLAGS=-race passed. PostgreSQL verification requires the integration runner.
