# Read coalescing with a key limit

`TestCoalescingSharesOneKeyAdmission` reproduced overload for the second
compatible read when `MaxPerKey=1`. After the fix, two callers join one storage
read. `GOFLAGS=-race python3 tests/run.py unit --verbose --run
'^Test(CoalescingSharesOneKeyAdmission|ReadCoalescing|StoreKeyLimit)'` passed
4/4 selected tests, including independent cancellation and key-limit release.
The test uses an in-memory repository. Production load remains a separate gate.
