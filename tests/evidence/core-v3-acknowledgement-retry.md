# Unconfirmed SQLite acknowledgement

[CI run 52337799876](https://github.com/Zubrium/core/actions/runs/52337799876)
failed because the test expected exactly two completion calls and observed four.
The log does not identify the result of each extra call.

The revised test injects one deadline, permits additional attempts, and requires
exactly one successful commit, one task and the original workflow on replay.
Five separate runs of `GOFLAGS=-race python3 tests/run.py unit --verbose --run
'^TestSQLiteRecoversTaskAfterUnconfirmedCompletion$'` passed locally. Each used a
disposable SQLite database. This result does not establish why the CI runner
made the additional calls.
