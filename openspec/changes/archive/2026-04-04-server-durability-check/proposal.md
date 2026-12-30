## Why

A signed placement proof does not establish that the database itself flushes
committed data durably. Core must reject observable unsafe server settings.

## What Changes

Check PostgreSQL and MariaDB primary durability settings on opening each
runtime pool, including when a new primary is resolved, for non-Standalone
profiles. Fail closed on inspection errors.

## Impact

External fencing and independent copies still require trusted placement
proofs. This check does not attest physical independence or replica freshness.
