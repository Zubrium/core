# Compatible read coalescing

`ReadCoalescingConfig` is opt-in per persistent namespace with replica reads enabled.
Only ReadYourWrites requests with the same key and minimum revision join a flight.
Strong and bounded-staleness reads are deliberately excluded. Each caller still
passes namespace validation and key admission. Cancellations are independent;
last-waiter cancellation stops the storage operation. Flight and waiter limits
reject excess work. Returned JSON and expiry pointers are copied per caller.

Two unit tests cover independent cancellation, limits, result isolation and
policy rejection. `go test -race -count=5` with the test overlay passed for
application/data and Coordinator pool isolation. `go test ./...`, `go vet ./...`,
`go build ./...` and `python3 tests/run.py unit`, `e2e`, `lint` passed.
