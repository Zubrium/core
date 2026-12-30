## Why

Dynamic registration and renewal could install node-zone claims that
contradict other active placement proofs.

## What Changes

Validate logical resource uniqueness and reconcile active node-zone claims
when installing or refreshing a proof. Serialize concurrent installations.

## Impact

Placement validation becomes stricter. Expired proofs do not prevent
independent resources from continuing or a new placement from being installed.
