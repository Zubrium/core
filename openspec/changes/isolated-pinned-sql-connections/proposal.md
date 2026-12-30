## Why

Object transfers retain advisory connections during external I/O. Holding
ordinary SQL admission for the entire transfer can starve unrelated queries.

## What changes

Configure a separate bounded pinned-connection budget. Require physical pool
capacity for both budgets and acquire normal admission only while executing SQL.

## Impact

Runtime resource configuration and host composition must explicitly set the
pinned limit. Existing advisory lock and stream lifetimes remain unchanged.
