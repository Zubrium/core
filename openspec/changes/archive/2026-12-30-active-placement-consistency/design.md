## Decision

Retain the validated zone claims with each resource's proof. Compare claims
under the guard's registry lock before installing a proof. Ignore expired
proofs because they cannot authorize writes. Keep resource refresh outside
the registry lock.

## Failure behavior

Reject the conflicting registration or renewal. Existing active proofs remain
available. Cancellation and expiry are checked again before installation.
