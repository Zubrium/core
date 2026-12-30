## Why

Fixed capacity stages start at 100 RPS and cannot locate a passing rate on
a slower host. A bounded calibration is needed before release measurements.

## What Changes

Add a staged calibration starting at 25 RPS. Stop on the first failed
stage and retain its result. Do not treat the highest passing stage as a
physical capacity limit.

## Impact

Only the test runner and its load documentation change.
